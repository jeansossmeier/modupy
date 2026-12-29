"""Redis Streams broker adapter.

Carries cross-module events between worker processes on more than one machine.
Redis Streams provides durable delivery and consumer groups for scaling out.
Select it with ``broker = "redis-streams"`` under ``[tool.modulith]`` in the
process-per-module topology.

Distributed via the `modupy[redis]` extra. Optional dependency:
redis>=5.0 (the official redis-py package, which has async support). The
import is lazy — applications that don't select this broker never pay the
cost, and the module imports fine without redis installed.

Configuration resolves env > [tool.modulith.broker_options] subtable > default:
  REDIS_URL / url                          connection URL (default redis://localhost:6379)
  MODULITH_STREAM_PREFIX / stream_prefix   stream namespace (default "modulith.events")
  MODULITH_STREAM_MAXLEN / max_stream_len  bounded retention per stream (default 10000)
  MODULITH_BROKER_DLQ_MAX_STREAM_LEN /
  dlq_max_stream_len                       bounded retention for the dead-letter stream
                                            (default: max_stream_len * 10);
                                            both are at most 2**63-1
  MODULITH_BROKER_MAX_PAYLOAD_BYTES /
  max_payload_bytes                        producer-side payload size cap, rejected with
                                            ConfigurationError (default 16 MiB)
  poll_block_ms                            consumer XREADGROUP block timeout, ms (default 1000);
                                            also sets the client's socket_timeout to
                                            poll_block_ms/1000 + 5 s (with socket_keepalive)
                                            unless the URL's query string sets them
  reclaim_min_idle_ms                      how long an entry stays pending before another
                                            consumer may claim it, ms (default 60000)
  max_delivery_attempts                    consumer delivery attempts before dead-lettering
                                            (default 5)
  MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS /
  retry_backoff_base_seconds               failure backoff a reclaim also waits out:
  MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS /
  retry_backoff_cap_seconds                base * 2^(n-1) after n deliveries, capped
                                            (defaults 0.05 s and 5 s)
  MODULITH_BROKER_DISPATCH_CONCURRENCY /
  dispatch_concurrency                     deliveries one worker dispatches at once
                                            (default 10)

An environment variable that is empty or whitespace-only counts as unset.
MODULITH_BROKER_URL, MODULITH_BROKER_STREAM_PREFIX and
MODULITH_BROKER_MAX_STREAM_LEN are the fallbacks for REDIS_URL,
MODULITH_STREAM_PREFIX and MODULITH_STREAM_MAXLEN, the way the supervisor copies
them onto workers: each applies when its specific variable is not set at all (a
whitespace-only specific variable is set, so it falls through to the
[tool.modulith.broker_options] option instead). MODULITH_BROKER_MAX_STREAM_LEN is
validated even when MODULITH_STREAM_MAXLEN wins, so a bad value stops the parent.

Selected with::

    [tool.modulith]
    broker = "redis-streams"

    [tool.modulith.broker_options]
    url = "redis://cache:6379"

Why Redis Streams over pub/sub: streams persist until ACK'd (pub/sub drops
messages with no live consumer) and support consumer groups for load-sharing
across multiple workers of the same module.

Production hardening over the bare example (examples/redis_streams_broker.py):
  - Consumer group registration (XGROUP CREATE … MKSTREAM), idempotent.
  - Bounded retention via XADD MAXLEN ~ (approximate trim) so a stalled
    stream can't grow without limit. CAVEAT: trimming is by stream length
    alone — it is blind to consumer-group PEL state, so an undersized
    ``max_stream_len`` lets a publish burst push out entries that are still
    pending (delivered but never ACK'd) or not yet delivered at all. Both
    are PERMANENTLY LOST (at-least-once is violated for them) and logged at
    ERROR: a trimmed pending entry by id, when the consumer claims it, and
    entries trimmed before a group read them by their number, when it reads
    past them (``read``). Redis 6.2 keeps no count of the entries a group
    read, so there the second kind is not reported. Size ``max_stream_len``
    well above the worst-case backlog: publish rate x (consumer downtime +
    processing latency + reclaim_min_idle_ms).
  - Pending-entry recovery from the consumer poll loop (messages a crashed or
    stalled worker never ACK'd, and failed deliveries) — subject to the
    retention caveat above. The consumer claims one entry at a time, just
    before dispatching it, and only after the failure backoff for its delivery
    count (``pending_entries`` / ``claim_pending``).
  - Explicit dead-letter routing to a ``<stream>.dead`` stream for poison
    messages (itself MAXLEN-bounded — see ``dead_letter``).
  - Structured logging on every operation.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import os
import re
import socket
import sys
import threading
import time
import weakref
from collections import Counter
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit

from modulith import (
    BrokerRegistry,
    ConfigurationError,
    Consumer,
    ConsumerRegistry,
    ConsumerSpec,
    hookimpl,
)

from .._error_text import error_text, exception_text
from ..config import (
    DEFAULT_MAX_PAYLOAD_BYTES,
    DEFAULT_RETRY_BACKOFF_BASE_SECONDS,
    DEFAULT_RETRY_BACKOFF_CAP_SECONDS,
    MAX_PAYLOAD_BYTES,
    MAX_REDIS_STREAM_LEN,
    _redact_broker_url,
    _refuse_misread_url,
    _validate_retry_backoff,
)
from ._dead_letter import DeadLetter, DeadLetterRetryRefused

logger = logging.getLogger("modulith.adapters.redis")

# One event loop's client for calls, and its client for blocking reads.
_Clients = tuple[Any, Any]

_REDIS_SCHEME = "redis-streams"
_DEFAULT_URL = "redis://localhost:6379"
_DEFAULT_PREFIX = "modulith.events"
_DEFAULT_GROUP = "modulith"
_DEFAULT_MAXLEN = 10000
_DEFAULT_DISPATCH_CONCURRENCY = 10
_DLQ_DEDUP_TTL_SECONDS = 7 * 24 * 60 * 60
_DEAD_SUFFIX = ".dead"
_DEAD_PREFIX_FIELD = b"h:stream_prefix"
_DEAD_ONLY_FIELDS = frozenset(
    {b"h:source_message_id", b"h:source_group", b"h:attempts", _DEAD_PREFIX_FIELD}
)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SOCKET_TIMEOUT_MARGIN_S = 5.0
# Connections one client opens before a call waits for a free one. redis-py 8's
# own default pool raises MaxConnectionsError there instead; redis-py 7 and
# earlier have no limit.
_MAX_CONNECTIONS = 100
_CONNECTION_WAIT_S = 20
# How long close() waits for another running event loop to close its connections.
_CLOSE_TIMEOUT_S = 3.0
# Most of one consumer's pending entries examined per purge_trimmed_pending call.
_PURGE_SCAN_LIMIT = 1000
# Most backlog entries a dead-letter retry leaves.
_RETRY_MAX_BACKLOG = 1000
# Most bytes of entries one dead-letter retry script copies, plus one entry: it
# copies an entry to count it or to re-add it, so this bounds how long the script
# blocks Redis however large the payloads and however long the backlog.
_RETRY_SCRIPT_BYTES = 4 * 1024 * 1024

# Owns the pending entries consumers handed back (see ``release``). No worker
# reads under this name, so an entry another consumer owns past its idle time
# means that consumer died or wedged while its listener ran.
_RELEASED_CONSUMER = "modulith:released"
# Least time between two reports of entries trimmed from one stream unread.
_UNREAD_LOSS_LOG_INTERVAL_S = 10.0

# Counts from the first entry the stream still holds, so what was trimmed before
# the group existed is not a loss. Only a group that has read nothing is
# touched: SETID on one a peer already reads would rewind it.
_COUNT_READS_SCRIPT = """
for _, reply in ipairs(redis.call('XINFO', 'GROUPS', KEYS[1])) do
    local group = {}
    for i = 1, #reply, 2 do group[reply[i]] = reply[i + 1] end
    if group['name'] == ARGV[1] and group['last-delivered-id'] == '0-0' then
        local stream = {}
        reply = redis.call('XINFO', 'STREAM', KEYS[1])
        for i = 1, #reply, 2 do stream[reply[i]] = reply[i + 1] end
        if stream['entries-added'] then
            redis.call('XGROUP', 'SETID', KEYS[1], ARGV[1], '0', 'ENTRIESREAD',
                       stream['entries-added'] - stream['length'])
        end
    end
end
return 0
"""

# Returns how many entries were trimmed before the group read them. Redis 7
# counts the entries ever added to a stream and those a group read, so entries
# gone from the front beyond the group's count are lost to it. That needs a lag
# as long as the whole stream, which spares the busy case XINFO STREAM's copy of
# two entries. The count is then corrected, so each loss is returned once.
_UNREAD_LOSS_SCRIPT = """
for _, reply in ipairs(redis.pcall('XINFO', 'GROUPS', KEYS[1])) do
    local group = {}
    for i = 1, #reply, 2 do group[reply[i]] = reply[i + 1] end
    if group['name'] == ARGV[1] then
        local lag = group['entries-read'] and group['lag'] or 0
        if lag == 0 or lag < redis.call('XLEN', KEYS[1]) then return 0 end
        local stream = {}
        reply = redis.call('XINFO', 'STREAM', KEYS[1])
        for i = 1, #reply, 2 do stream[reply[i]] = reply[i + 1] end
        local gone = stream['entries-added'] - stream['length']
        if gone <= group['entries-read'] then return 0 end
        redis.call('XGROUP', 'SETID', KEYS[1], ARGV[1], group['last-delivered-id'],
                   'ENTRIESREAD', gone)
        return gone - group['entries-read']
    end
end
return 0
"""

_KEEP_CLAIMS_SCRIPT = """
local kept = 0
for i = 3, #ARGV do
    if #redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[i], ARGV[i], 1, ARGV[2]) > 0 then
        redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[i], 'JUSTID')
        kept = kept + 1
    end
end
return kept
"""

# ARGV: group, consumer, released name, idle ms, deliveries taken back, first
# id, last id, ids to keep. Returns the ids Redis 7 dropped because their entry
# was trimmed from the stream.
_RELEASE_SCRIPT = """
local keep = {}
for i = 8, #ARGV do keep[ARGV[i]] = true end
local first, dropped = ARGV[6], {}
repeat
    local page = redis.call('XPENDING', KEYS[1], ARGV[1], first, ARGV[7], 100, ARGV[2])
    for _, entry in ipairs(page) do
        if not keep[entry[1]] then
            local claimed = redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[3], 0, entry[1],
                                       'IDLE', ARGV[4], 'RETRYCOUNT',
                                       math.max(entry[4] - ARGV[5], 0), 'JUSTID')
            if #claimed == 0 then table.insert(dropped, entry[1]) end
        end
        first = '(' .. entry[1]
    end
until #page < 100
return dropped
"""


def _env(name: str) -> str | None:
    """The variable's value, or None when it is unset, empty or whitespace-only.

    Same contract as ``config._env_str``: a templated deployment renders
    ``MODULITH_X=" "`` when its source variable is missing.
    """
    value = os.environ.get(name)
    return value if value and value.strip() else None


def _positive_int(value: object, name: str, default: int) -> int:
    """Accept a positive int, or a numeric string as env vars deliver it.

    A blank string counts as unset and yields ``default``. Zero is rejected,
    not read as "no cap": ``XADD MAXLEN ~ 0`` trims every entry away in the
    same command that adds it. Above ``MAX_REDIS_STREAM_LEN`` is rejected too:
    Redis answers ``XADD MAXLEN`` with "value is not an integer or out of
    range" past a signed 64-bit integer.
    """
    if isinstance(value, str) and not value.strip():
        return default
    number: object = value
    if isinstance(value, str):
        try:
            number = int(value)
        except ValueError:
            pass
    if type(number) is not int or number <= 0:
        raise ConfigurationError(f"{name} must be a positive integer, got {value!r}")
    if number > MAX_REDIS_STREAM_LEN:
        raise ConfigurationError(f"{name} must be at most {MAX_REDIS_STREAM_LEN}, got {value!r}")
    return number


def _cursor_str(raw: Any) -> str:
    """Normalize an XAUTOCLAIM cursor (bytes from redis-py, str from fakes)."""
    return raw.decode() if isinstance(raw, bytes) else str(raw)


def _retry_backoff(opts: dict[str, Any]) -> tuple[float, float]:
    """The consumer's failure backoff (base, cap) in seconds: env > broker_options > default.

    The same variables and options as the SHM and database brokers' backoff.
    """
    return _validate_retry_backoff(
        _env("MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS")
        or opts.get("retry_backoff_base_seconds", DEFAULT_RETRY_BACKOFF_BASE_SECONDS),
        _env("MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS")
        or opts.get("retry_backoff_cap_seconds", DEFAULT_RETRY_BACKOFF_CAP_SECONDS),
    )


def _dispatch_concurrency(opts: dict[str, Any]) -> int:
    """Deliveries one consumer dispatches at once: env > broker_options > default."""
    return _positive_int(
        _env("MODULITH_BROKER_DISPATCH_CONCURRENCY")
        or opts.get("dispatch_concurrency", _DEFAULT_DISPATCH_CONCURRENCY),
        "dispatch_concurrency (MODULITH_BROKER_DISPATCH_CONCURRENCY)",
        _DEFAULT_DISPATCH_CONCURRENCY,
    )


def _waiting_pool() -> Any:
    """redis-py's pool whose callers wait for a free connection."""
    from redis.asyncio import BlockingConnectionPool, ConnectionPool

    plain_pool: Any = ConnectionPool
    if hasattr(plain_pool, "get_available_connection"):
        return BlockingConnectionPool

    # redis-py 5.0.1 connects while it holds the lock that returning a
    # connection needs, so a refused connect hangs the pool until its timeout.
    from redis.exceptions import ConnectionError as RedisConnectionError

    class WaitingPool(BlockingConnectionPool):
        async def get_connection(self, *args: Any, **options: Any) -> Any:
            try:
                async with asyncio.timeout(self.timeout), self._condition:
                    await self._condition.wait_for(self.can_get_connection)
            except TimeoutError:
                raise RedisConnectionError("No connection available.") from None
            # Takes its connection before the first await, so nobody gets in between.
            return await plain_pool.get_connection(self, *args, **options)

    return WaitingPool


def _connect(
    url: str,
    poll_block_ms: int,
    *,
    setting: str = "url",
    max_connections: int = _MAX_CONNECTIONS,
) -> Any:
    """A client for ``url``, which came from ``setting``. Connects on first use.

    A call that finds ``max_connections`` busy waits for one. XREADGROUP BLOCK is
    a server-side timeout: without a socket timeout, a hung server or half-open
    connection stalls a read forever. Options in the URL's query string win
    over all of these.
    """
    # Lazy import keeps redis a soft dependency.
    try:
        from redis.asyncio import Redis
    except ImportError as exc:
        # A bare ModuleNotFoundError('No module named redis') surfaces
        # from whichever call first touched the broker and names neither
        # the broker that needs it nor the extra that installs it.
        raise ConfigurationError(
            "The 'redis-streams' broker requires redis-py (async). "
            "Install the extra: pip install 'modupy[redis]'"
        ) from exc
    options: dict[str, Any] = {
        "socket_timeout": max(poll_block_ms, 1) / 1000 + _SOCKET_TIMEOUT_MARGIN_S
    }
    try:
        if urlsplit(url).scheme != "unix":  # which redis-py refuses keepalive for
            options["socket_keepalive"] = True
        pool = _waiting_pool().from_url(
            url, max_connections=max_connections, timeout=_CONNECTION_WAIT_S, **options
        )
        # Opens nothing; an unknown option in the query string fails only here.
        pool.connection_class(**pool.connection_kwargs)
    except Exception:
        # redis-py's text can quote a piece of the password (an unescaped "#" or
        # "/" in it ends the host part early), so it is neither shown nor chained.
        raise ConfigurationError(
            f"{setting} is not a valid Redis URL: {_redact_broker_url(url)}. Expected "
            "redis://[user:password@]host[:port][/db] (rediss:// for TLS, unix:///path for a "
            "socket), with special characters in the password percent-encoded and only "
            "options redis-py knows after the '?'"
        ) from None
    return Redis.from_pool(pool)


def _drop_connections(client: Any) -> None:
    """Close the connections of ``client``, whose event loop runs no more.

    redis-py and asyncio close a connection through its loop, and one left to the
    garbage collector costs a ResourceWarning. So the sockets are closed here,
    through attributes that redis-py and asyncio keep private.
    """
    pool = client.connection_pool
    for connection in (*pool._available_connections, *pool._in_use_connections):
        writer = getattr(connection, "_writer", None)
        if writer is None:
            continue
        connection._reader = connection._writer = None
        transport = writer.transport
        sock = transport.get_extra_info("socket")
        ready: Any = getattr(writer._loop, "_ready", ())
        waiting = len(ready)
        with contextlib.suppress(Exception):  # a closed loop refuses the last step
            transport.abort()
        while len(ready) > waiting:  # a stopped loop took it, and may never run it
            ready.pop()._run()
        if sock is not None:
            with contextlib.suppress(OSError):  # such as one the server already closed
                sock.shutdown(socket.SHUT_RDWR)
        raw = getattr(getattr(transport, "_ssl_protocol", None), "_transport", None) or transport
        if writer._loop.is_closed() and getattr(raw, "_sock", None) is not None:
            raw._sock.close()
            raw._sock = None


async def _close_clients(loop: asyncio.AbstractEventLoop | None, clients: _Clients) -> None:
    """Close the clients of ``loop``, on it while it runs."""

    async def close() -> None:
        for client in clients:
            await client.aclose()

    if loop is asyncio.get_running_loop():
        await close()
    elif loop is not None and loop.is_running():
        coro = close()
        try:
            closing = asyncio.run_coroutine_threadsafe(coro, loop)
        except RuntimeError:
            coro.close()
            for client in clients:
                _drop_connections(client)
            return
        done, _ = await asyncio.wait({asyncio.wrap_future(closing)}, timeout=_CLOSE_TIMEOUT_S)
        if done:
            closing.result()
        else:
            logger.warning(
                "an event loop did not close its Redis connections within %gs; they end with "
                "the process",
                _CLOSE_TIMEOUT_S,
            )
    elif loop is not None:
        for client in clients:
            _drop_connections(client)


# What a forked child copied of its parent's clients, kept unused while it runs:
# closing or freeing one of their connections there would reach into the parent's
# event loop and take the connection off it.
_parents_clients: list[Any] = []
_live_brokers: weakref.WeakSet[RedisStreamsBroker] = weakref.WeakSet()


def _forget_clients_in_child() -> None:
    """Give each live broker in a forked child a new lock and no clients, as in a
    new process: a copied lock stays locked for good when another parent thread
    held it at fork time."""
    for broker in _live_brokers:
        _parents_clients.append(broker._clients)
        broker._clients = {}
        broker._clients_lock = threading.Lock()


if hasattr(os, "register_at_fork"):  # absent on Windows
    os.register_at_fork(after_in_child=_forget_clients_in_child)


def _glob_escape(text: str) -> str:
    """Escape SCAN MATCH glob metacharacters so ``text`` matches literally."""
    return re.sub(r"([\\*?\[\]])", r"\\\1", text)


# ---------------------------------------------------------------------------
# Broker implementation
# ---------------------------------------------------------------------------


class RedisStreamsBroker:
    """Broker using Redis Streams (XADD / XREADGROUP / XAUTOCLAIM).

    Conforms structurally to ``modulith.Broker`` (publish + close); the extra
    consumer-side methods (``ensure_group``, ``read``, ``ack``,
    ``pending_entries``, ``claim_pending``, ``release``, ``dead_letter``) are
    what the process-per-module worker drives. Duck-typed — no inheritance.

    A pre-built ``client`` may be injected (tests, or callers that manage their
    own connection pool); otherwise each event loop that calls the broker gets
    its own from ``url``, because a Redis connection works only on the loop that
    opened it and publish_sync() runs on a loop of its own. redis stays a soft
    dependency.
    """

    def __init__(
        self,
        url: str | None = None,
        *,
        stream_prefix: str = _DEFAULT_PREFIX,
        consumer_group: str | None = None,
        max_stream_len: int | str = _DEFAULT_MAXLEN,
        dlq_max_stream_len: int | str | None = None,
        max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
        client: Any | None = None,
        poll_block_ms: int = 1000,
    ) -> None:
        self._injected_client = client
        self._url = None if client is not None else url or _DEFAULT_URL
        self._poll_block_ms = poll_block_ms
        # Those of None wait for the first loop that calls.
        self._clients: dict[asyncio.AbstractEventLoop | None, _Clients] = {}
        self._clients_lock = threading.Lock()
        if self._url is not None:
            # Configuration refuses such a URL at load; a broker built in code must too.
            _refuse_misread_url("RedisStreamsBroker url", url, redis=True)
            self._clients[None] = self._connect_clients(self._url)
            _live_brokers.add(self)
        # Set when no setting named a URL, for the error of a failed connection.
        self._url_is_default = False
        # (stream, group) -> entries trimmed unread and not yet logged / last log.
        self._unread_lost: Counter[tuple[str, str]] = Counter()
        self._unread_lost_logged_at: dict[tuple[str, str], float] = {}
        self._stream_prefix = stream_prefix
        self._consumer_group = consumer_group or _DEFAULT_GROUP
        self._max_stream_len = _positive_int(
            max_stream_len, "max_stream_len (MODULITH_STREAM_MAXLEN)", _DEFAULT_MAXLEN
        )
        # DLQ gets its own (by default larger) cap: poison messages are the
        # stream most likely to accumulate, but they're also the ones worth
        # retaining longest for inspection/replay. Still bounded so a poison
        # burst can't grow Redis memory without limit.
        default_dlq_cap = min(self._max_stream_len * 10, MAX_REDIS_STREAM_LEN)
        self._dlq_max_stream_len = (
            default_dlq_cap
            if dlq_max_stream_len is None
            else _positive_int(
                dlq_max_stream_len,
                "dlq_max_stream_len (MODULITH_BROKER_DLQ_MAX_STREAM_LEN)",
                default_dlq_cap,
            )
        )
        if type(max_payload_bytes) is not int or not 1 <= max_payload_bytes <= MAX_PAYLOAD_BYTES:
            raise ConfigurationError(
                f"max_payload_bytes must be an integer between 1 and "
                f"{MAX_PAYLOAD_BYTES}, got {max_payload_bytes!r}"
            )
        self._max_payload_bytes = max_payload_bytes

    @property
    def store_location(self) -> str | None:
        """The Redis URL this broker uses, with any secret masked; None for an
        injected client."""
        return None if self._url is None else _redact_broker_url(self._url)

    # ----- connections -------------------------------------------------------

    def _connect_clients(self, url: str) -> _Clients:
        # A blocking read holds its connection for the whole block, so reads
        # have their own, one per stream, and never starve publishes and acks.
        return (
            _connect(url, self._poll_block_ms),
            _connect(url, self._poll_block_ms, max_connections=sys.maxsize),
        )

    def _clients_of_this_loop(self) -> _Clients:
        """The running loop's clients: one for calls and one for blocking reads.

        A loop's first call also closes what loops that ended meanwhile left open,
        so a program that calls asyncio.run() again and again keeps one loop's.
        """
        if self._url is None:
            return self._injected_client, self._injected_client
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        clients = self._clients.get(loop)
        if clients is not None:
            return clients
        with self._clients_lock:
            ended = [
                self._clients.pop(other)
                for other in list(self._clients)
                if other is not None and other.is_closed()
            ]
            clients = self._clients.pop(None, None) or self._connect_clients(self._url)
            self._clients[loop] = clients
        for client in (client for left in ended for client in left):
            _drop_connections(client)
        return clients

    @property
    def _client(self) -> Any:
        return self._clients_of_this_loop()[0]

    @property
    def _read_client(self) -> Any:
        return self._clients_of_this_loop()[1]

    # ----- stream naming ----------------------------------------------------

    def _stream_name(self, target: str) -> str:
        """Full stream key for a target (registry strips the scheme, but be
        defensive about a leftover ``redis-streams:`` prefix)."""
        stream = target.removeprefix(f"{_REDIS_SCHEME}:")
        return f"{self._stream_prefix}.{stream}"

    # ----- producer side ----------------------------------------------------

    async def publish(
        self,
        target: str,
        payload: bytes,
        headers: dict[str, str] | None = None,
    ) -> None:
        """XADD the payload to the target stream with bounded retention.

        Body goes under ``data``; each header is lifted to its own ``h:<key>``
        field so consumers read them without unpacking the payload. ``MAXLEN ~``
        caps the stream approximately (cheap radix-tree-aligned trim); the trim
        ignores consumer-group pending state — see the module docstring's
        retention caveat on sizing ``max_stream_len``.
        """
        if len(payload) > self._max_payload_bytes:
            raise ConfigurationError(
                f"redis-streams payload is {len(payload)} bytes, exceeding "
                f"max_payload_bytes={self._max_payload_bytes}. Reduce the payload "
                "or increase the limit."
            )
        stream = self._stream_name(target)
        fields: dict[bytes, bytes] = {b"data": payload}
        if headers:
            for key, value in headers.items():
                fields[f"h:{key}".encode()] = value.encode()
        await self._client.xadd(stream, fields, maxlen=self._max_stream_len, approximate=True)
        logger.debug("xadd stream=%s bytes=%d headers=%d", stream, len(payload), len(headers or {}))

    # ----- consumer side ----------------------------------------------------

    async def ensure_group(self, target: str, group: str | None = None) -> None:
        """Create the consumer group (and stream) if absent — idempotent.

        XGROUP CREATE raises ``BUSYGROUP`` when the group already exists; that
        is the success-on-restart case, so it's swallowed. A new group starts at
        the oldest entry the stream holds, so events published before the
        module's first start still reach it. To start a module at the stream's
        end instead, create its group with id ``$`` before that first start.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        try:
            await self._client.xgroup_create(stream, group_name, id="0", mkstream=True)
            logger.info("created consumer group %r on stream %s", group_name, stream)
        except Exception as exc:  # redis.exceptions.ResponseError on BUSYGROUP
            if self._url_is_default and type(exc).__name__ == "ConnectionError":
                raise ConfigurationError(
                    f"no Redis answers at {_DEFAULT_URL}, the default used because no URL is "
                    "set. Set REDIS_URL or [tool.modulith.broker_options] url to your Redis, or "
                    f"start one there ({exception_text(exc)})"
                ) from None
            if "BUSYGROUP" not in exception_text(exc):
                raise
            logger.debug("consumer group %r already exists on %s", group_name, stream)
            return
        try:
            await self._client.eval(_COUNT_READS_SCRIPT, 1, stream, group_name)
        except Exception as exc:
            logger.warning(
                "could not start counting the entries group %r reads from %s; entries trimmed "
                "before its first read will not be reported: %s",
                group_name,
                stream,
                error_text(exc),
            )

    async def read(
        self,
        target: str,
        *,
        consumer: str,
        group: str | None = None,
        count: int = 10,
        block_ms: int = 1000,
    ) -> Any:
        """XREADGROUP new (never-delivered) messages for this consumer.

        XREADGROUP counts a delivery for every entry it returns, but an entry
        may wait for a dispatch slot, so every entry has its delivery count set
        back to 0 until ``renew_claim`` marks it started. A worker killed by one
        entry then leaves the entries it never reached uncharged: the reclaim
        that hands one over is its first delivery. A crash between the two
        calls, or a reset that fails (logged), leaves them charged one delivery
        each.

        Entries trimmed from the stream before the group could read them are
        looked for first (Redis 7) and logged at ERROR.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        try:
            lost = await self._client.eval(_UNREAD_LOSS_SCRIPT, 1, stream, group_name)
            self._unread_lost[(stream, group_name)] += int(lost)
        except Exception as exc:
            # A broker that is down fails the read below as well, which reports it.
            logger.debug(
                "could not look for entries trimmed unread on %s: %s", stream, error_text(exc)
            )
        self._log_unread_lost(stream, group_name)
        messages = await self._read_client.xreadgroup(
            group_name, consumer, {stream: ">"}, count=count, block=block_ms
        )
        if isinstance(messages, dict):
            # RESP3 (``protocol=3`` in the URL) answers with a map, which
            # redis-py's default parser gives each stream's entries wrapped in
            # a one-item list (bare with ``legacy_responses=false``).
            messages = [
                (key, entries[0] if entries and isinstance(entries[0], list) else entries)
                for key, entries in messages.items()
            ]
        for _stream, entries in messages or ():
            if not entries:
                continue
            try:
                # The ownership check keeps a peer's claim, as in renew_claim.
                await self._client.eval(
                    """
                    for i = 3, #ARGV do
                        if #redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[i], ARGV[i], 1,
                                       ARGV[2]) > 0 then
                            redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[i],
                                       'RETRYCOUNT', 0, 'JUSTID')
                        end
                    end
                    return 1
                    """,
                    1,
                    stream,
                    group_name,
                    consumer,
                    *(message_id for message_id, _fields in entries),
                )
            except Exception as exc:
                logger.warning(
                    "could not mark %d entries read from %s as not started; a crash "
                    "before they run charges each one delivery: %s",
                    len(entries),
                    stream,
                    error_text(exc),
                )
        return messages

    def _log_unread_lost(self, stream: str, group: str) -> None:
        """Report entries trimmed unread, summed up while they keep being lost."""
        key = (stream, group)
        now = time.monotonic()
        due_at = self._unread_lost_logged_at.get(key, -math.inf) + _UNREAD_LOSS_LOG_INTERVAL_S
        if self._unread_lost[key] <= 0 or now < due_at:
            return
        self._unread_lost_logged_at[key] = now
        logger.error(
            "at least %d event(s) on %s were trimmed from the stream before group %r read them "
            "and are permanently lost (more than max_stream_len=%d were published while its "
            "workers were down or behind; raise max_stream_len or MODULITH_STREAM_MAXLEN above "
            "the longest backlog, or run more workers)",
            self._unread_lost.pop(key),
            stream,
            group,
            self._max_stream_len,
        )

    async def ack(self, target: str, message_id: str, group: str | None = None) -> None:
        """XACK a successfully-processed message so it stops being redelivered."""
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        await self._client.xack(stream, group_name, message_id)

    async def reclaim(
        self,
        target: str,
        *,
        consumer: str,
        min_idle_ms: int,
        group: str | None = None,
        count: int = 100,
    ) -> Any:
        """XAUTOCLAIM pending entries idle longer than ``min_idle_ms``.

        Claims the whole idle backlog at once, raising the delivery count of
        every entry in it. The consumer loop does not use it: it lists idle
        entries with ``pending_entries`` and claims each with
        ``claim_pending`` just before dispatching it, so a crash charges only
        the entry that was running. XAUTOCLAIM is purely idle-time based (it has no
        crash/liveness detection), so a message a live, healthy peer is still
        processing WILL be claimed away once it has been pending longer than
        ``min_idle_ms``.

        XAUTOCLAIM caps each call at ``count`` and returns a continuation
        cursor; a single call therefore drains at most ``count`` entries.
        This method follows the cursor until it returns ``0-0`` — exactly one
        full PEL scan per reclaim, bounded (it never rescans, so it cannot
        spin) — and returns the aggregated
        ``(b"0-0", claimed, deleted)`` triple, so a >``count`` idle-pending
        backlog is recovered in one reclaim cycle instead of leaking across
        many poll intervals.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        cursor = "0-0"
        claimed: list[Any] = []
        deleted: list[Any] = []
        while True:
            result = await self._client.xautoclaim(
                stream, group_name, consumer, min_idle_ms, start_id=cursor, count=count
            )
            if result and len(result) > 1:
                claimed.extend(result[1])
            if result and len(result) > 2:
                deleted.extend(result[2])
            next_cursor = _cursor_str(result[0]) if result else "0-0"
            if next_cursor == "0-0":
                break  # full PEL scan completed
            if next_cursor == cursor:  # defensive: no progress → never spin
                logger.warning(
                    "xautoclaim cursor did not advance past %s on stream %s — "
                    "stopping this reclaim cycle",
                    next_cursor,
                    stream,
                )
                break
            cursor = next_cursor
        return (b"0-0", claimed, deleted)

    async def pending_entries(
        self,
        target: str,
        *,
        min_idle_ms: int,
        group: str | None = None,
        count: int = 100,
    ) -> list[tuple[str, int, int, bool]]:
        """``(id, idle ms, delivery count, released)`` of each entry pending at
        least ``min_idle_ms``. ``released`` is False for an entry its consumer
        still owns, True for one it handed back (see ``release``).

        Oldest first, across every consumer of the group, claiming nothing.
        XPENDING ... IDLE returns at most ``count`` entries a call; this
        follows them to the end of the pending list, so one call lists the
        whole idle backlog.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        listed: list[tuple[str, int, int, bool]] = []
        start = "-"
        while True:
            page = await self._client.xpending_range(
                stream, group_name, min=start, max="+", count=count, idle=min_idle_ms
            )
            listed.extend(
                (
                    _cursor_str(entry["message_id"]),
                    int(entry["time_since_delivered"]),
                    int(entry["times_delivered"]),
                    _cursor_str(entry["consumer"]) == _RELEASED_CONSUMER,
                )
                for entry in page
            )
            if len(page) < count:
                return listed
            start = f"({listed[-1][0]}"

    async def claim_pending(
        self,
        target: str,
        message_id: str,
        *,
        consumer: str,
        min_idle_ms: int,
        group: str | None = None,
    ) -> Any:
        """Claim the one pending entry ``message_id`` for ``consumer`` if it has
        been idle at least ``min_idle_ms``, raising its delivery count.

        Returns XAUTOCLAIM's ``(cursor, claimed, deleted)`` reply for that entry
        alone, as ``reclaim`` does for a backlog: a stream the entry was
        trimmed from answers with its id in ``deleted`` on Redis 7, and with a
        nil row in ``claimed`` on Redis 6.2. Both lists are empty when the
        entry is no longer pending, or a peer claimed it first and so restarted
        its idle time. One Lua script checks the idle time of exactly this
        entry and claims it, so the claim can never move on to the entries
        after it.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        cursor, rows, *deleted = await self._client.eval(
            """
            local idle = redis.call('XPENDING', KEYS[1], ARGV[1], 'IDLE', ARGV[3],
                                    ARGV[4], ARGV[4], 1)
            if #idle == 0 then return {'0-0', {}, {}} end
            return redis.call('XAUTOCLAIM', KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4],
                              'COUNT', 1)
            """,
            1,
            stream,
            group_name,
            consumer,
            min_idle_ms,
            message_id,
        )
        # A script's reply is not parsed like XAUTOCLAIM's: each row's fields
        # come back as a flat [field, value, ...] list.
        claimed = [
            None if row is None else (row[0], dict(zip(row[1][::2], row[1][1::2], strict=True)))
            for row in rows
        ]
        return (cursor, claimed, deleted[0] if deleted else [])

    async def keep_claims(
        self, target: str, message_ids: list[str], *, consumer: str, group: str | None = None
    ) -> int:
        """Restart the idle time of the entries ``consumer`` still owns; return how many.

        The consumer calls it while listeners run or entries wait for a slot, so
        a peer does not reclaim them. Delivery counts stay as they are.
        """
        return int(
            await self._client.eval(
                _KEEP_CLAIMS_SCRIPT,
                1,
                self._stream_name(target),
                group or self._consumer_group,
                consumer,
                *message_ids,
            )
        )

    async def release(
        self,
        target: str,
        message_id: str | None = None,
        *,
        consumer: str,
        group: str | None = None,
        idle_ms: int = 0,
        uncharge: bool = False,
        keep: Collection[str] = (),
    ) -> list[str]:
        """Hand back pending entries ``consumer`` owns: ``message_id``, or all but ``keep``.

        They stay pending with ``idle_ms`` of idle time, under a name no worker
        reads with. An entry still owned by a worker past its idle time then
        means that the worker died or wedged running it, and ``pending_entries``
        tells the two apart. ``uncharge`` takes back the delivery that did not
        complete. One Lua script checks the ownership, so an entry a peer took
        stays the peer's. Returns the ids of entries that were trimmed from the
        stream and so are lost (Redis 7; 6.2 reports them at the next claim).
        """
        dropped = await self._client.eval(
            _RELEASE_SCRIPT,
            1,
            self._stream_name(target),
            group or self._consumer_group,
            consumer,
            _RELEASED_CONSUMER,
            idle_ms,
            int(uncharge),
            message_id or "-",
            message_id or "+",
            *keep,
        )
        return [_cursor_str(entry_id) for entry_id in dropped]

    async def renew_claim(
        self, target: str, message_id: str, *, consumer: str, group: str | None = None
    ) -> bool:
        """Reset the idle clock of a pending entry, only while ``consumer`` still owns it.

        The consumer calls this just before dispatching each entry it read,
        so a message that waited behind slower siblings is as
        fresh as a just-delivered one and a peer's XAUTOCLAIM cannot take it
        mid-dispatch. Returns False, changing nothing, when the entry is
        pending for another consumer (a peer reclaimed it while it waited) or
        no longer pending (acknowledged or dead-lettered by the peer).

        One Lua script makes the ownership check and the XCLAIM atomic; a plain
        XCLAIM would steal the entry from the peer that holds it. The renewal
        also marks the entry started: one ``read`` left at a delivery count of
        0 gets 1, its first delivery. Any other count stays as it is, so
        renewing never spends the ``max_delivery_attempts`` budget.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        renewed = await self._client.eval(
            """
            local owned = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1, ARGV[3])
            if #owned == 0 then return 0 end
            redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[3], 0, ARGV[2],
                       'RETRYCOUNT', math.max(owned[1][4], 1), 'JUSTID')
            return 1
            """,
            1,
            stream,
            group_name,
            message_id,
            consumer,
        )
        return bool(renewed)

    async def remove_consumer(
        self, target: str, *, consumer: str, group: str | None = None
    ) -> bool:
        """XGROUP DELCONSUMER ``consumer``, unless it still owns a pending entry.

        Redis lists a consumer in ``XINFO CONSUMERS`` from its first read until
        it is deleted, and each worker start uses a new name, so stopped
        workers would pile up. XGROUP DELCONSUMER also drops the consumer's
        pending entries from the group, so an entry it still owns would be
        lost to XAUTOCLAIM, so a consumer holding one stays listed. Returns
        True when the consumer was deleted.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        owned = await self._client.xpending_range(
            stream, group_name, min="-", max="+", count=1, consumername=consumer
        )
        if owned:
            return False
        await self._client.xgroup_delconsumer(stream, group_name, consumer)
        return True

    async def purge_trimmed_pending(
        self, target: str, *, consumer: str, group: str | None = None
    ) -> list[str]:
        """XACK this consumer's pending entries that no longer exist in the stream.

        Redis < 7.0 answers XAUTOCLAIM with a nil row, no id, for a pending entry
        the stream trimmed, and keeps it in the pending list forever; 7.0+ drops
        it and reports its id. An entry is acknowledged only after XRANGE confirms
        it is gone, so a live entry this consumer is still working on is never
        touched. Returns the acknowledged ids.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        pending = await self._client.xpending_range(
            stream, group_name, min="-", max="+", count=_PURGE_SCAN_LIMIT, consumername=consumer
        )
        purged: list[str] = []
        for entry in pending:
            raw_id = entry["message_id"] if isinstance(entry, dict) else entry[0]
            entry_id = _cursor_str(raw_id)
            if await self._client.xrange(stream, min=entry_id, max=entry_id, count=1):
                continue
            await self._client.xack(stream, group_name, entry_id)
            purged.append(entry_id)
        return purged

    async def delivery_attempts(
        self, target: str, message_id: str, group: str | None = None
    ) -> int | None:
        """Read Redis's durable delivery count from the consumer-group PEL."""
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        entries = await self._client.xpending_range(
            stream, group_name, min=message_id, max=message_id, count=1
        )
        if not entries:
            return None
        entry = entries[0]
        if isinstance(entry, dict):
            entry_id = _cursor_str(entry["message_id"])
            attempts = entry["times_delivered"]
        else:
            entry_id, _consumer, _idle, attempts = entry
            entry_id = _cursor_str(entry_id)
        return int(attempts) if entry_id == message_id else None

    async def dead_letter(
        self,
        target: str,
        message_id: str,
        fields: dict[bytes, bytes],
        group: str | None = None,
    ) -> None:
        """Route a poison message to ``<stream>.dead`` and ACK the original.

        Called by the worker once a message has exhausted its processing
        retries. ACKing the source stops the redelivery loop. The DLQ stream
        retains the payload for inspection/replay on a bounded, best-effort
        basis ONLY: it is itself capped (``dlq_max_stream_len``, MAXLEN ~
        approximate trim), so once enough dead-lettered volume accumulates the
        OLDEST entries are silently discarded. It is not a durable audit log —
        size ``dlq_max_stream_len`` to the forensic retention window you need.
        """
        stream = self._stream_name(target)
        group_name = group or self._consumer_group
        # The append and ACK must be atomic: a client timeout between XADD and
        # XACK would make the retry write a duplicate DLQ record. The dedup key
        # uses the original stream/group/message identity and expires with the
        # bounded forensic retention window. It is written only AFTER the XADD
        # it guards succeeds — Lua's redis.call() aborts the script without
        # rolling back prior writes, so setting it any earlier would let a
        # failed XADD leave a dedup key with nothing behind it: the retry
        # would then see "already deduped", skip the XADD, and fall through to
        # the unconditional XACK below, silently dropping the payload.
        # The delivery count copied into h:attempts comes from XPENDING, read
        # with redis.pcall(): XPENDING raises NOGROUP once the consumer group is
        # gone, and redis.call() would abort the script before the dead letter
        # was written. A missing group or entry counts as one delivery.
        dedup_key = f"{stream}.dead.dedup.{group_name}.{message_id}"
        arguments: list[str | bytes | int] = [
            group_name,
            message_id,
            self._dlq_max_stream_len,
            "h:source_message_id",
            message_id,
            "h:source_group",
            group_name,
            _DEAD_PREFIX_FIELD,
            self._stream_prefix,
        ]
        for key, value in fields.items():
            arguments.extend((key, value))
        await self._client.eval(
            f"""
            local entry = redis.pcall('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)[1]
            local attempts = entry and entry[4] or 1
            local exists = redis.call('EXISTS', KEYS[3])
            if exists == 0 then
              local command = {{KEYS[2], 'MAXLEN', '~', ARGV[3], '*'}}
              for index = 4, #ARGV do table.insert(command, ARGV[index]) end
              table.insert(command, 'h:attempts')
              table.insert(command, attempts)
              redis.call('XADD', unpack(command))
              redis.call('SET', KEYS[3], ARGV[2], 'EX', {_DLQ_DEDUP_TTL_SECONDS})
            end
            return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
            """,
            3,
            stream,
            f"{stream}.dead",
            dedup_key,
            *arguments,
        )
        logger.warning("dead-lettered message %s from stream %s", message_id, stream)

    # ----- dead-letter inspection and retry ---------------------------------

    async def _dead_streams(self) -> list[str]:
        """Every ``<prefix>.<target>.dead`` stream, found with SCAN (never KEYS).

        The pattern also matches the dead streams of a prefix that extends this
        one with a dot (``modulith.events.staging`` for ``modulith.events``), so
        a stream whose newest dead letter is not ours (``_ours``) is skipped,
        and in the others listing and retry skip each entry that is not.
        """
        pattern = f"{_glob_escape(self._stream_prefix)}.*{_DEAD_SUFFIX}"
        streams: list[str] = []
        async for key in self._client.scan_iter(match=pattern, _type="stream"):
            stream = _cursor_str(key)
            newest = await self._client.xrevrange(stream, count=1)
            if not newest or self._ours(newest[0][1]):
                streams.append(stream)
        return sorted(streams)

    def _ours(self, fields: dict[bytes, bytes]) -> bool:
        """Whether a dead letter records this deployment's stream prefix. One
        written before the prefix was recorded records none, and counts as ours."""
        prefix = fields.get(_DEAD_PREFIX_FIELD)
        return prefix is None or _cursor_str(prefix) == self._stream_prefix

    def _dead_target(self, dead_stream: str) -> str:
        return dead_stream.removeprefix(f"{self._stream_prefix}.").removesuffix(_DEAD_SUFFIX)

    def _dead_letter_of(self, target: str, entry_id: Any, fields: dict[bytes, bytes]) -> DeadLetter:
        ms, seq = _cursor_str(entry_id).split("-")
        event_type = fields.get(b"h:event_type")
        group = fields.get(b"h:source_group")
        attempts = fields.get(b"h:attempts")
        return DeadLetter(
            # Zero-padded so that sorting ids as strings follows stream order, and
            # suffixed with the target because entry ids repeat across streams.
            id=f"{ms}-{int(seq):06d}@{target}",
            target=target,
            consumer_group=group.decode() if group is not None else self._consumer_group,
            event_type=event_type.decode() if event_type is not None else None,
            # dead_letter copies the PEL delivery count into h:attempts. A dead
            # letter without that field has no recorded count; 1 is a lower bound.
            attempts=int(attempts) if attempts is not None else 1,
            last_error=None,
            created_at=_EPOCH + timedelta(milliseconds=int(ms)),
        )

    async def list_dead_letters(
        self, *, after: tuple[datetime, str] | None = None, limit: int = 100
    ) -> list[DeadLetter]:
        """One page of dead letters across every target, oldest first by ``(created_at, id)``.

        ``after`` is the ``cursor`` of the last entry of the previous page.
        ``created_at`` is the millisecond timestamp of the entry's id in the
        dead stream, i.e. when it was dead-lettered; ``last_error`` is always
        ``None`` because the dead stream stores no error text. ``attempts`` is
        how many times the consumer group delivered the message: see
        ``_dead_letter_of``.
        """
        after_ms = None if after is None else (after[0] - _EPOCH) // timedelta(milliseconds=1)
        found: list[DeadLetter] = []
        for stream in await self._dead_streams():
            target = self._dead_target(stream)
            start = "-" if after_ms is None else str(after_ms)
            taken = 0
            while taken < limit:
                entries = await self._client.xrange(stream, min=start, max="+", count=limit)
                for entry_id, fields in entries:
                    if not self._ours(fields):
                        continue
                    dead = self._dead_letter_of(target, entry_id, fields)
                    if after is None or dead.cursor > after:
                        found.append(dead)
                        taken += 1
                if len(entries) < limit:
                    break
                ms, seq = _cursor_str(entries[-1][0]).split("-")
                start = f"{ms}-{int(seq) + 1}"
        found.sort(key=lambda dead: dead.cursor)
        return found[:limit]

    async def subscriber_groups(self, targets: list[str]) -> dict[str, set[str]]:
        """The consumer groups on the stream of each of ``targets`` that has any."""
        found = {t: set(await self._consumer_groups(self._stream_name(t))) for t in targets}
        return {target: groups for target, groups in found.items() if groups}

    async def _consumer_groups(self, stream: str) -> list[str]:
        try:
            groups = await self._client.xinfo_groups(stream)
        except Exception as exc:  # redis.exceptions.ResponseError on a missing stream
            if "no such key" not in exception_text(exc).lower():
                raise
            return []
        return sorted(_cursor_str(group["name"]) for group in groups)

    async def _resubmit(self, dead_stream: str, stream: str, limit: int) -> tuple[int, bool]:
        """Move our entries (``_ours``) present now from ``dead_stream`` back to
        ``stream``, oldest first; return how many moved and whether some were
        left for want of room.

        A re-add trims nothing, since the run's ``max_stream_len`` may be
        smaller than the workers' and a trim to it would remove history they
        keep (Redis stores no cap to check it against). The events published
        after the run trim the stream back to the workers' cap, oldest first,
        so a trim reaches an entry some consumer group has not yet read and
        acknowledged only after every entry older than it: the group's backlog
        is that entry and every later one. A run re-adds only while the largest
        group's backlog, its re-adds included, stays at most ``limit``, at most
        half of ``max_stream_len``, so the other half stays free for the events
        published after it. With no group every entry
        counts, since a group created later starts from the beginning of the
        stream. Each batch runs as one script, so the room it measures still
        holds when it re-adds, and a dead letter is deleted only after its
        re-add succeeded.

        A script copies every entry it reads, to count it or to re-add it. So
        it reads one at a time and stops at ``_RETRY_SCRIPT_BYTES``: a count
        that would copy more counts the backlog as full, and a batch of up to
        100 dead letters ends early and the next script carries on. Redis 7
        reports the entries a group has not read as its lag, so only the count
        from its oldest pending entry copies, unless the lag is null (after an
        XDEL in the stream, say); on Redis 6.2 every count copies.
        """
        newest = await self._client.xrevrange(dead_stream, count=1)
        if not newest:
            return 0, False
        start, moved = "-", 0
        while True:
            count, stopped, last = await self._client.eval(
                """
                local limit, budget = tonumber(ARGV[3]), tonumber(ARGV[5])
                local copied = 0
                -- The first entry from id to last, or nil; XRANGE copies all of it.
                local function first(key, id, last)
                  local entry = redis.call('XRANGE', key, id, last, 'COUNT', 1)[1]
                  if entry then
                    for _, value in ipairs(entry[2]) do copied = copied + #value end
                  end
                  return entry
                end
                -- The entries from id on, counted up to the limit only, or the
                -- limit once counting them copies more than the budget.
                local function from(id)
                  local n = 0
                  while n < limit do
                    local entry = first(KEYS[2], id, '+')
                    if not entry then return n end
                    if copied > budget then return limit end
                    n, id = n + 1, '(' .. entry[1]
                  end
                  return n
                end
                -- A backlog starts at the oldest unread or pending entry, whichever comes
                -- first: the larger of the two counts. Redis 7 reports the unread ones as
                -- the group's lag (false when it cannot tell, absent on 6.2).
                local backlog = 0
                local groups = redis.pcall('XINFO', 'GROUPS', KEYS[2])
                if groups.err or #groups == 0 then
                  backlog = redis.call('XLEN', KEYS[2])
                else
                  for _, reply in ipairs(groups) do
                    local group = {}
                    for i = 1, #reply, 2 do group[reply[i]] = reply[i + 1] end
                    backlog = math.max(
                      backlog, group['lag'] or from('(' .. group['last-delivered-id']))
                    local pending = redis.call('XPENDING', KEYS[2], group['name'])[2]
                    if pending then backlog = math.max(backlog, from(pending)) end
                  end
                end
                local room = limit - backlog
                local dead_only = {}
                for i = 6, #ARGV do dead_only[ARGV[i]] = true end
                local moved, id, last = 0, ARGV[1], ''
                for _ = 1, 100 do
                  if last ~= '' and copied > budget then return {moved, 0, last} end
                  local entry = first(KEYS[1], id, ARGV[2])
                  if not entry then return {moved, 0, ''} end
                  local fields, prefix = entry[2], nil
                  for i = 1, #fields, 2 do
                    if fields[i] == 'h:stream_prefix' then prefix = fields[i + 1] end
                  end
                  if prefix == nil or prefix == ARGV[4] then
                    if moved >= room then return {moved, 1, ''} end
                    local command = {KEYS[2], '*'}
                    for i = 1, #fields, 2 do
                      if not dead_only[fields[i]] then
                        table.insert(command, fields[i])
                        table.insert(command, fields[i + 1])
                      end
                    end
                    redis.call('XADD', unpack(command))
                    redis.call('XDEL', KEYS[1], entry[1])
                    moved = moved + 1
                  end
                  last, id = entry[1], '(' .. entry[1]
                end
                return {moved, 0, last}
                """,
                2,
                dead_stream,
                stream,
                start,
                newest[0][0],
                limit,
                self._stream_prefix,
                _RETRY_SCRIPT_BYTES,
                *_DEAD_ONLY_FIELDS,
            )
            moved += int(count)
            if stopped or not last:
                return moved, bool(stopped)
            # Entries of another prefix stay behind, so the next batch starts after this one.
            start = f"({_cursor_str(last)}"

    async def retry_dead_letters(self) -> int:
        """Re-add every dead letter to its stream and remove it from the dead stream.

        XADD to a stream reaches every consumer group on it and Redis cannot
        address one, so a target is resubmitted only when its stream has at
        most one consumer group. Targets with several groups are left
        untouched; once every other target has been resubmitted, a
        ``DeadLetterRetryRefused`` names them and their groups. Entries are
        re-added oldest first, and only while the entries the stream's group
        has not read and acknowledged, re-adds included, stay at most half of
        ``max_stream_len``, at most 1000 and, where Redis must copy them to
        count them, at most 4 MiB (see ``_resubmit``); the same error names a
        target whose entries it left for want of room. The run trims nothing;
        events published after it trim re-added entries the group has not read
        yet once they fill the rest, as for any backlog. The re-added entry gets a new
        id, so a later dead-lettering of it is not suppressed by the dedup key
        of the first one.
        """
        resubmitted = 0
        refused: list[str] = []
        partial: list[str] = []
        limit = min(self._max_stream_len // 2, _RETRY_MAX_BACKLOG)
        for dead_stream in await self._dead_streams():
            stream = dead_stream.removesuffix(_DEAD_SUFFIX)
            groups = await self._consumer_groups(stream)
            if len(groups) > 1:
                refused.append(f"{self._dead_target(dead_stream)} (groups: {', '.join(groups)})")
                continue
            moved, stopped = await self._resubmit(dead_stream, stream, limit)
            resubmitted += moved
            if stopped:
                partial.append(self._dead_target(dead_stream))
        if refused or partial:
            message = f"{resubmitted} dead-lettered message(s) were resubmitted."
            if refused:
                message += (
                    f" Left in their dead streams: {'; '.join(refused)}. Redis cannot resubmit "
                    "to one consumer group, and re-adding to a stream with several groups would "
                    "deliver the message to all of them."
                )
            if partial:
                message += f" Stopped early for want of room: {'; '.join(partial)}." + (
                    " A run re-adds only while the entries the consumer group has not read and "
                    f"acknowledged stay at most {limit} (half of max_stream_len="
                    f"{self._max_stream_len}, at most {_RETRY_MAX_BACKLOG}) and, where Redis must "
                    f"copy them to count them, at most {_RETRY_SCRIPT_BYTES // 2**20} MiB, so new "
                    "events fill the rest before a trim reaches them; run it again once the "
                    "consumers have caught up."
                    if limit
                    else " max_stream_len=1 leaves no room: a run keeps the entries the consumer "
                    "group has not read and acknowledged at most half of it. Set max_stream_len "
                    "(MODULITH_STREAM_MAXLEN) to at least 2 to resubmit any."
                )
            raise DeadLetterRetryRefused(message)
        return resubmitted

    async def close(self) -> None:
        """Disconnect from Redis, on every event loop that called this broker.
        Idempotent-friendly (close-after-close ok)."""
        if self._injected_client is not None:
            await self._injected_client.aclose()
            return
        with self._clients_lock:
            clients, self._clients = self._clients, {}
        outcomes = await asyncio.gather(
            *(_close_clients(loop, pair) for loop, pair in clients.items()), return_exceptions=True
        )
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome


# ---------------------------------------------------------------------------
# Plugin registration hook
# ---------------------------------------------------------------------------


@hookimpl
def modulith_register_brokers(registry: BrokerRegistry) -> None:
    """Register the redis-streams scheme when the app selects it.

    Connection settings resolve env > ``[tool.modulith.broker_options]`` subtable >
    default — env vars stay the deploy-time override (12-factor), while the
    TOML subtable (``broker_options``) is the in-repo configuration the SPEC
    documents. No-op unless ``broker == "redis-streams"``.
    """
    from ..runtime import _runtime
    from ..serializers import _resolve_max_payload_bytes

    cfg = _runtime.config
    if cfg is None or cfg.broker != _REDIS_SCHEME:
        return

    opts = cfg.broker_options or {}

    def as_worker_sees(specific: str, generic: str) -> str | None:
        # The supervisor copies each generic MODULITH_BROKER_* name onto a
        # worker's specific variable (_REDIS_BROKER_ENV_ALIASES in supervisor.py)
        # only when that variable is not set at all, even to whitespace; read
        # it the same way so the parent and its workers share one Redis setup.
        return _env(specific) if specific in os.environ else _env(generic)

    # A bad value is rejected under its own name before the alias hides it.
    forwarded_maxlen = _env("MODULITH_BROKER_MAX_STREAM_LEN")
    if forwarded_maxlen is not None:
        _positive_int(forwarded_maxlen, "MODULITH_BROKER_MAX_STREAM_LEN", _DEFAULT_MAXLEN)
    maxlen_env = as_worker_sees("MODULITH_STREAM_MAXLEN", "MODULITH_BROKER_MAX_STREAM_LEN")
    dlq_maxlen = _env("MODULITH_BROKER_DLQ_MAX_STREAM_LEN") or opts.get("dlq_max_stream_len")
    # Only the workers' consumers use these; checked here so a bad value stops the parent.
    _retry_backoff(opts)
    _dispatch_concurrency(opts)
    poll_block_ms = opts.get("poll_block_ms", 1000)
    env_url = as_worker_sees("REDIS_URL", "MODULITH_BROKER_URL")
    url = env_url or opts.get("url") or _DEFAULT_URL
    env_name = "REDIS_URL" if "REDIS_URL" in os.environ else "MODULITH_BROKER_URL"
    # Raises under the name of the setting the URL came from.
    in_file = "[tool.modulith.broker_options] url"
    _connect(url, poll_block_ms, setting=env_name if env_url else in_file)
    broker = RedisStreamsBroker(
        url=url,
        stream_prefix=as_worker_sees("MODULITH_STREAM_PREFIX", "MODULITH_BROKER_STREAM_PREFIX")
        or opts.get("stream_prefix")
        or _DEFAULT_PREFIX,
        max_stream_len=maxlen_env or opts.get("max_stream_len", _DEFAULT_MAXLEN),
        dlq_max_stream_len=dlq_maxlen,
        max_payload_bytes=_resolve_max_payload_bytes(opts),
        poll_block_ms=poll_block_ms,
    )
    broker._url_is_default = not (env_url or opts.get("url"))
    registry.register(_REDIS_SCHEME, broker)
    logger.debug("registered redis-streams broker (prefix=%s)", broker._stream_prefix)


# ---------------------------------------------------------------------------
# Consumer registration hook
# ---------------------------------------------------------------------------


def _make_redis_consumer(spec: ConsumerSpec) -> Consumer:
    """Build a Redis-Streams consumer for one worker module from ``spec``.

    Wraps the generic ``BrokerConsumer`` poll/claim/ack loop around the
    ``RedisStreamsBroker`` already registered on the producer side (pulled from
    ``spec.broker_registry`` by scheme), whose consumer-side methods
    (ensure_group / read / ack / pending_entries / claim_pending / release /
    dead_letter) the loop drives. No Redis client is opened here.
    """
    from .._consumer import BrokerConsumer
    from ..runtime import _runtime

    broker = spec.broker_registry.get(spec.scheme)
    options = _runtime.config.broker_options if _runtime.config is not None else {}
    retry_backoff_base_s, retry_backoff_cap_s = _retry_backoff(options)
    return BrokerConsumer(
        broker=broker,
        bus=spec.bus,
        serializer=spec.serializer,
        consumer_name=spec.consumer_name,
        group=spec.group,
        targets=list(spec.targets),
        poll_block_ms=options.get("poll_block_ms", 1000),
        reclaim_min_idle_ms=options.get("reclaim_min_idle_ms", 60_000),
        max_delivery_attempts=options.get("max_delivery_attempts", 5),
        retry_backoff_base_seconds=retry_backoff_base_s,
        retry_backoff_cap_seconds=retry_backoff_cap_s,
        dispatch_concurrency=_dispatch_concurrency(options),
    )


@hookimpl
def modulith_register_consumers(registry: ConsumerRegistry) -> None:
    """Register the redis-streams consumer factory when the app selects it.

    The consumer-side mirror of ``modulith_register_brokers``: no-op unless
    ``broker == "redis-streams"``. The factory reuses the broker object that
    hook registered (fetched from the broker registry at build time), so no
    second Redis client is created.
    """
    from ..runtime import _runtime

    cfg = _runtime.config
    if cfg is None or cfg.broker != _REDIS_SCHEME:
        return
    registry.register(_REDIS_SCHEME, _make_redis_consumer)


__all__ = [
    "RedisStreamsBroker",
    "modulith_register_brokers",
    "modulith_register_consumers",
]
