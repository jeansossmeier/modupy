"""Tests for the production Redis Streams broker adapter.

Two layers:

  * **Unit** (default) — drive the broker against a hand-rolled async fake
    Redis client that records calls. ``fakeredis`` isn't a dependency, and a
    recording double is enough to pin the exact Redis commands the adapter
    issues (XADD with bounded MAXLEN, idempotent XGROUP CREATE, XREADGROUP,
    XACK, XAUTOCLAIM for crash recovery, dead-letter XADD) without a server.

  * **Integration** (``@pytest.mark.integration``) — a real publish→consume
    round-trip against a live Redis provisioned by the ``redis_url``/
    ``redis_client`` fixtures (a throwaway testcontainers Redis when Docker is
    available, or ``MODULITH_TEST_REDIS_URL`` when set), else skipped.

The fake matches redis-py's async surface for the methods the adapter uses.
"""

from __future__ import annotations

import asyncio
import re
import socket
import sys
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import pytest

from modulith import ConfigurationError, event, externalized
from modulith._consumer import BrokerConsumer, consumer_targets
from modulith.adapters.redis_broker import (
    _COUNT_READS_SCRIPT,
    _KEEP_CLAIMS_SCRIPT,
    _RELEASE_SCRIPT,
    _UNREAD_LOSS_SCRIPT,
    RedisStreamsBroker,
    modulith_register_brokers,
)
from modulith.brokers import BrokerRegistry
from modulith.event_bus import InMemoryEventBus
from modulith.serializers import JsonEventSerializer


class FakeRedis:
    """Records the Redis commands the broker issues; async-shaped."""

    def __init__(self) -> None:
        self.xadds: list[tuple[str, dict, int | None]] = []
        self.groups: list[tuple[str, str]] = []
        # (name, groupname, id) — the start id matters: '0' consumes from the
        # beginning of the stream, '$' only new messages. Recorded so a flip
        # that silently drops backlog is caught.
        self.group_creates: list[tuple[str, str, str]] = []
        self.xreadgroup_calls: list[dict] = []
        self.xacks: list[tuple[str, str, tuple]] = []
        self.xautoclaim_calls: list[dict] = []
        self.xpending_range_calls: list[dict] = []
        self.eval_calls: list[tuple[str, int, tuple[Any, ...]]] = []
        # Canned XAUTOCLAIM reply — (cursor, claimed, deleted). Overridable so
        # a test can stage a non-empty deleted list: that is how real Redis
        # reports entries trimmed while still pending, the adapter's only
        # signal that at-least-once was violated.
        self.xautoclaim_result: Any = (b"0-0", [(b"1-0", {b"data": b"{}"})], [])
        self.xpending_range_result: Any = [
            {
                "message_id": b"1-0",
                "consumer": b"c1",
                "time_since_delivered": 0,
                "times_delivered": 1,
            }
        ]
        self.closed = False
        self._existing_groups: set[tuple[str, str]] = set()

    async def xadd(
        self, name: str, fields: dict, *, maxlen: int | None = None, approximate: bool = True
    ) -> bytes:
        self.xadds.append((name, fields, maxlen))
        return b"1-0"

    async def xgroup_create(
        self, name: str, groupname: str, id: str = "$", mkstream: bool = False
    ) -> bool:
        self.group_creates.append((name, groupname, id))
        key = (name, groupname)
        if key in self._existing_groups:
            # redis-py raises ResponseError("BUSYGROUP ...") for re-creation.
            raise RuntimeError("BUSYGROUP Consumer Group name already exists")
        self._existing_groups.add(key)
        self.groups.append(key)
        return True

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: dict,
        count: int | None = None,
        block: int | None = None,
    ) -> list:
        self.xreadgroup_calls.append(
            {
                "group": groupname,
                "consumer": consumername,
                "streams": streams,
                "count": count,
                "block": block,
            }
        )
        return [("stream", [(b"1-0", {b"data": b"{}"})])]

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        self.xacks.append((name, groupname, ids))
        return len(ids)

    async def xautoclaim(
        self,
        name: str,
        groupname: str,
        consumername: str,
        min_idle_time: int,
        start_id: str = "0-0",
        count: int | None = None,
    ) -> Any:
        self.xautoclaim_calls.append(
            {
                "name": name,
                "group": groupname,
                "consumer": consumername,
                "min_idle_time": min_idle_time,
                "start_id": start_id,
                "count": count,
            }
        )
        return self.xautoclaim_result

    async def xpending_range(
        self,
        name: str,
        groupname: str,
        min: str,
        max: str,
        count: int,
    ) -> Any:
        self.xpending_range_calls.append(
            {"name": name, "group": groupname, "min": min, "max": max, "count": count}
        )
        return self.xpending_range_result

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> int:
        self.eval_calls.append((script, numkeys, keys_and_args))
        return 0 if script == _UNREAD_LOSS_SCRIPT else 1

    async def aclose(self) -> None:
        self.closed = True


@pytest.fixture
def fake() -> FakeRedis:
    return FakeRedis()


@pytest.fixture
def broker(fake: FakeRedis) -> RedisStreamsBroker:
    return RedisStreamsBroker(
        client=fake, stream_prefix="modulith.events", consumer_group="g", max_stream_len=500
    )


# ---------------------------------------------------------------------------
# publish
# ---------------------------------------------------------------------------


async def test_publish_xadds_with_prefix_and_bounded_maxlen(broker, fake) -> None:
    await broker.publish("orders", b'{"id": 1}')

    assert len(fake.xadds) == 1
    name, fields, maxlen = fake.xadds[0]
    assert name == "modulith.events.orders"
    assert fields[b"data"] == b'{"id": 1}'
    assert maxlen == 500  # bounded retention (MAXLEN ~)


async def test_publish_strips_scheme_prefix_if_present(broker, fake) -> None:
    # The registry normally strips the scheme, but be defensive.
    await broker.publish("redis-streams:orders", b"{}")
    assert fake.xadds[0][0] == "modulith.events.orders"


async def test_publish_packs_headers_as_fields(broker, fake) -> None:
    await broker.publish("orders", b"{}", headers={"trace": "abc"})
    _name, fields, _maxlen = fake.xadds[0]
    assert fields[b"h:trace"] == b"abc"


async def test_publish_rejects_oversize_payload_and_accepts_at_limit(fake: FakeRedis) -> None:
    capped = RedisStreamsBroker(
        client=fake, stream_prefix="modulith.events", consumer_group="g", max_payload_bytes=4
    )

    await capped.publish("orders", b"1234")
    assert len(fake.xadds) == 1

    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        await capped.publish("orders", b"12345")

    assert len(fake.xadds) == 1  # rejected publish issued no XADD


def test_missing_redis_dependency_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    """A soft dependency that isn't installed must say how to install it.

    ``redis`` is optional, so constructing the broker without it is an ordinary
    misconfiguration, not a bug. A bare ModuleNotFoundError('No module named
    redis') names neither the broker that wanted it nor the extra that supplies
    it, and surfaces from whatever call happened to build the broker first.
    """
    # A None entry in sys.modules is the documented way to make an import fail:
    # the import system halts rather than searching the real path.
    monkeypatch.setitem(sys.modules, "redis", None)
    monkeypatch.setitem(sys.modules, "redis.asyncio", None)

    with pytest.raises(ConfigurationError, match=r"modupy\[redis\]"):
        RedisStreamsBroker(url="redis://localhost:6379")


@pytest.mark.parametrize(
    "url",
    [
        # redis-py ends the userinfo at the first "/", "?" or "#".
        "redis://:54321/SECb@127.0.0.1:1/0",
        "redis://:54321?SECb@127.0.0.1:1/0",
        # A password written without "@host" after it is read as the port.
        "redis://cache:SECa/0",
    ],
)
def test_a_broker_built_in_code_refuses_a_url_redis_py_would_misread(url: str) -> None:
    """Configuration refuses these at load; a plugin may build the broker itself."""
    with pytest.raises(
        ConfigurationError, match="RedisStreamsBroker url cannot be read"
    ) as excinfo:
        RedisStreamsBroker(url=url)

    assert [part for part in ("SECa", "SECb", "54321") if part in str(excinfo.value)] == []


# ---------------------------------------------------------------------------
# consumer group lifecycle + crash recovery
# ---------------------------------------------------------------------------


async def test_ensure_group_creates_with_mkstream(broker, fake) -> None:
    await broker.ensure_group("orders")
    assert ("modulith.events.orders", "g") in fake.groups
    # id='0' is load-bearing: the group must consume from the START of the
    # stream so messages published before a consumer subscribes are still
    # delivered. A regression to '$' (only-new) silently drops that backlog.
    assert ("modulith.events.orders", "g", "0") in fake.group_creates


async def test_ensure_group_is_idempotent(broker, fake) -> None:
    await broker.ensure_group("orders")
    # Second call hits BUSYGROUP — must be swallowed, not raised.
    await broker.ensure_group("orders")
    assert fake.groups.count(("modulith.events.orders", "g")) == 1


async def test_read_uses_xreadgroup_new_messages(broker, fake) -> None:
    await broker.read("orders", consumer="c1", count=5, block_ms=200)
    call = fake.xreadgroup_calls[0]
    assert call["group"] == "g"
    assert call["consumer"] == "c1"
    assert call["streams"] == {"modulith.events.orders": ">"}
    assert call["count"] == 5
    assert call["block"] == 200


async def test_ack_acknowledges_message(broker, fake) -> None:
    await broker.ack("orders", "1-0")
    name, group, ids = fake.xacks[0]
    assert name == "modulith.events.orders"
    assert group == "g"
    assert ids == ("1-0",)


async def test_reclaim_uses_xautoclaim_for_pending_recovery(broker, fake) -> None:
    await broker.reclaim("orders", consumer="c1", min_idle_ms=30000)
    call = fake.xautoclaim_calls[0]
    assert call["name"] == "modulith.events.orders"
    assert call["group"] == "g"
    assert call["consumer"] == "c1"
    assert call["min_idle_time"] == 30000


async def test_delivery_attempts_reads_redis_pending_metadata(broker, fake) -> None:
    fake.xpending_range_result[0]["times_delivered"] = 4

    attempts = await broker.delivery_attempts("orders", "1-0")

    assert attempts == 4
    assert fake.xpending_range_calls == [
        {
            "name": "modulith.events.orders",
            "group": "g",
            "min": "1-0",
            "max": "1-0",
            "count": 1,
        }
    ]


# ---------------------------------------------------------------------------
# dead-letter + close
# ---------------------------------------------------------------------------


async def test_dead_letter_xadds_to_dead_stream_and_acks(broker, fake) -> None:
    await broker.dead_letter("orders", "1-0", {b"data": b"{}"})
    # The atomic Lua transfer receives both source and DLQ stream names.
    _script, _key_count, keys_and_args = fake.eval_calls[0]
    assert keys_and_args[:2] == ("modulith.events.orders", "modulith.events.orders.dead")


async def test_dead_letter_is_atomic_and_uses_original_message_identity(broker, fake) -> None:
    """A retry after an interrupted transfer must not create another DLQ record."""
    await broker.dead_letter("orders", "1-0", {b"data": b"{}"})

    assert len(fake.eval_calls) == 1
    script, key_count, keys_and_args = fake.eval_calls[0]
    # Dedup is guarded by an EXISTS check (not a SET...NX race) so the dedup
    # key can only be written AFTER the XADD it guards succeeds — see
    # test_dead_letter_xadd_failure_leaves_no_dangling_dedup_key below.
    assert "SET" in script and "EXISTS" in script and "XACK" in script
    assert key_count == 3
    assert keys_and_args[0] == "modulith.events.orders"
    assert keys_and_args[1] == "modulith.events.orders.dead"
    assert "1-0" in keys_and_args


async def test_dead_letter_stream_is_bounded(broker, fake) -> None:
    """The DLQ XADD is capped too (#48) — a poison burst can't grow unbounded.

    Default DLQ cap is 10x the main stream cap (max_stream_len=500 here).
    """
    await broker.dead_letter("orders", "1-0", {b"data": b"{}"})
    _script, _key_count, keys_and_args = fake.eval_calls[0]
    assert 5000 in keys_and_args


async def test_dead_letter_cap_is_configurable() -> None:
    fake = FakeRedis()
    broker = RedisStreamsBroker(
        client=fake, stream_prefix="modulith.events", consumer_group="g", dlq_max_stream_len=42
    )
    await broker.dead_letter("orders", "1-0", {b"data": b"{}"})
    _script, _key_count, keys_and_args = fake.eval_calls[0]
    assert 42 in keys_and_args


@pytest.mark.parametrize("option", ["max_stream_len", "dlq_max_stream_len"])
@pytest.mark.parametrize("value", [0, -5, "abc", "0", True, 1.5])
def test_stream_caps_reject_non_positive_or_non_integer(option: str, value: object) -> None:
    """A zero cap makes XADD MAXLEN ~ trim every event away in the same command."""
    with pytest.raises(ConfigurationError, match=rf"{option}.*positive integer"):
        RedisStreamsBroker(client=FakeRedis(), **{option: value})


@pytest.mark.parametrize("blank", ["", "   ", "\t\n"])
def test_blank_stream_caps_count_as_unset(fake: FakeRedis, blank: str) -> None:
    """A blank string is what a templated env var delivers when its source is
    missing: it takes the default, as ``None`` does, instead of raising."""
    both = RedisStreamsBroker(client=fake, max_stream_len=blank, dlq_max_stream_len=blank)
    only_dlq = RedisStreamsBroker(client=fake, max_stream_len=500, dlq_max_stream_len=blank)

    assert (both._max_stream_len, both._dlq_max_stream_len) == (10000, 100000)
    assert (only_dlq._max_stream_len, only_dlq._dlq_max_stream_len) == (500, 5000)


async def test_stream_caps_accept_numeric_strings() -> None:
    fake = FakeRedis()
    broker = RedisStreamsBroker(
        client=fake, stream_prefix="p", max_stream_len="250", dlq_max_stream_len="7"
    )
    await broker.publish("orders", b"{}")
    await broker.dead_letter("orders", "1-0", {b"data": b"{}"})
    assert fake.xadds[0][2] == 250
    assert 7 in fake.eval_calls[0][2]


_REDIS_MAX_INTEGER = 2**63 - 1


@pytest.mark.parametrize("option", ["max_stream_len", "dlq_max_stream_len"])
@pytest.mark.parametrize("value", [2**63, 10**19, str(2**70)])
def test_stream_caps_above_redis_integer_range_are_rejected(option: str, value: object) -> None:
    """Redis answers XADD MAXLEN above 2**63-1 with "value is not an integer or out of range"."""
    with pytest.raises(ConfigurationError, match=rf"{option}.*at most {_REDIS_MAX_INTEGER}"):
        RedisStreamsBroker(client=FakeRedis(), **{option: value})


def test_stream_caps_accept_the_redis_integer_limit() -> None:
    broker = RedisStreamsBroker(
        client=FakeRedis(),
        max_stream_len=_REDIS_MAX_INTEGER,
        dlq_max_stream_len=str(_REDIS_MAX_INTEGER),
    )
    assert (broker._max_stream_len, broker._dlq_max_stream_len) == (
        _REDIS_MAX_INTEGER,
        _REDIS_MAX_INTEGER,
    )


@pytest.mark.parametrize("max_stream_len", [10**18, _REDIS_MAX_INTEGER])
async def test_default_dead_letter_cap_is_clamped_to_the_redis_integer_limit(
    max_stream_len: int,
) -> None:
    """max_stream_len * 10 overflows 2**63-1 for a large but valid max_stream_len."""
    fake = FakeRedis()
    broker = RedisStreamsBroker(client=fake, max_stream_len=max_stream_len)
    await broker.dead_letter("orders", "1-0", {b"data": b"{}"})

    assert broker._dlq_max_stream_len == _REDIS_MAX_INTEGER
    assert _REDIS_MAX_INTEGER in fake.eval_calls[0][2]


@pytest.mark.parametrize(
    ("env", "name"),
    [
        ("MODULITH_STREAM_MAXLEN", "max_stream_len"),
        ("MODULITH_BROKER_DLQ_MAX_STREAM_LEN", "dlq_max_stream_len"),
        ("MODULITH_BROKER_MAX_STREAM_LEN", "MODULITH_BROKER_MAX_STREAM_LEN"),
    ],
)
def test_register_hook_rejects_a_stream_cap_above_the_redis_limit_naming_the_option(
    monkeypatch, env: str, name: str
) -> None:
    from modulith.config import Configuration
    from modulith.runtime import _runtime

    for variable in (
        "MODULITH_STREAM_MAXLEN",
        "MODULITH_BROKER_DLQ_MAX_STREAM_LEN",
        "MODULITH_BROKER_MAX_STREAM_LEN",
    ):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv(env, str(2**63))
    monkeypatch.setattr(
        _runtime, "_config", Configuration(package="fakeapp", broker="redis-streams")
    )

    with pytest.raises(ConfigurationError, match=rf"{name}.*at most {_REDIS_MAX_INTEGER}"):
        modulith_register_brokers(registry=BrokerRegistry())


_DEAD_LETTER_CALL_RE = re.compile(r"redis\.p?call\('(\w+)'[^)]*\)")


def _run_dead_letter_script(
    script: str,
    keys: tuple[Any, ...],
    dedup_store: set[Any],
    on_xadd: Any,
    on_xack: Any,
) -> Any:
    """Execute ``dead_letter``'s Lua script by reading its actual call order
    and if-guard off the script text the production code just built, rather
    than assuming an order — no Lua runtime (lupa) is installed in this
    environment to run the real thing. Understands only the fixed grammar
    ``dead_letter`` ever emits: an optional guard-setting call, a single
    ``if <guard> then ... end`` block (itself containing one inline
    ``for ... do ... end`` loop), and one trailing unconditional call.
    """
    if_match = re.search(r"\bif\s+(.+?)\s+then\b", script)
    assert if_match, "dead_letter script must contain exactly one if-guard"
    after_then = script[if_match.end() :]
    ends = [m.start() for m in re.finditer(r"\bend\b", after_then)]
    assert len(ends) >= 2, "expected the for-loop's end and the if-block's end"
    if_block_end = if_match.end() + ends[1]

    calls = [(m.group(1), m.start()) for m in _DEAD_LETTER_CALL_RE.finditer(script)]
    before = [name for name, pos in calls if pos < if_match.start()]
    guarded = [name for name, pos in calls if if_match.end() <= pos < if_block_end]
    after = [name for name, pos in calls if pos >= if_block_end]

    dedup_key = keys[2]

    def _exec(name: str) -> Any:
        if name == "XPENDING":
            return []
        if name == "EXISTS":
            return 1 if dedup_key in dedup_store else 0
        if name == "SET":
            set_src = script[script.index("redis.call('SET'") :]
            set_src = set_src[: set_src.index(")") + 1]
            if "NX" in set_src and dedup_key in dedup_store:
                return None
            dedup_store.add(dedup_key)
            return True
        if name == "XADD":
            on_xadd()
            return b"1-0"
        if name == "XACK":
            on_xack()
            return 1
        raise AssertionError(f"unhandled dead_letter script command: {name}")

    guard_value: Any = None
    for name in before:
        guard_value = _exec(name)

    guard_expr = if_match.group(1)
    if "==" in guard_expr:
        _, _, rhs = guard_expr.partition("==")
        passed = guard_value == int(rhs.strip())
    else:
        passed = bool(guard_value)

    if passed:
        for name in guarded:
            _exec(name)

    result: Any = None
    for name in after:
        result = _exec(name)
    return result


class _XaddFailure(RuntimeError):
    """Simulates a Redis-level XADD failure (e.g. WRONGTYPE) inside eval()."""


class InterpretedDeadLetterRedis(FakeRedis):
    """Genuinely executes ``dead_letter``'s Lua script (via
    ``_run_dead_letter_script``) instead of only recording the eval call, so
    a test can inject an XADD failure and observe the real consequence on the
    dedup key, the source ack, and the DLQ stream — proving the ordering
    fix, not an assumed one (#brokers-net-4)."""

    def __init__(self) -> None:
        super().__init__()
        self.dedup_keys: set[Any] = set()
        self.dlq_entries: list[Any] = []
        self.acked_ids: list[Any] = []
        self.xadd_should_fail = False

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> int:
        await super().eval(script, numkeys, *keys_and_args)
        keys = keys_and_args[:numkeys]
        args = keys_and_args[numkeys:]
        message_id = args[1]

        def _xadd() -> None:
            if self.xadd_should_fail:
                raise _XaddFailure(
                    "WRONGTYPE Operation against a key holding the wrong kind of value"
                )
            self.dlq_entries.append(message_id)

        def _xack() -> None:
            self.acked_ids.append(message_id)

        return _run_dead_letter_script(script, keys, self.dedup_keys, _xadd, _xack)


async def test_dead_letter_xadd_failure_leaves_no_dangling_dedup_key() -> None:
    """A failed DLQ append must not persist the dedup key it never earned.

    Regression (#brokers-net-4): the dedup key used to be SET before the
    guarded XADD, so an XADD failure (e.g. WRONGTYPE on ``<stream>.dead``)
    left the dedup key behind while the source stayed pending. The consumer's
    retry then found the dedup key already present, skipped the XADD
    entirely, and fell through to the unconditional XACK — acking and
    dropping the poison message with no DLQ record ever written.
    """
    fake = InterpretedDeadLetterRedis()
    broker = RedisStreamsBroker(client=fake, stream_prefix="modulith.events", consumer_group="g")

    fake.xadd_should_fail = True
    with pytest.raises(_XaddFailure):
        await broker.dead_letter("orders", "1-0", {b"data": b"{}"})

    assert fake.acked_ids == []  # source must stay pending — no premature XACK
    assert fake.dedup_keys == set()  # no dedup key survives a failed append

    fake.xadd_should_fail = False
    await broker.dead_letter("orders", "1-0", {b"data": b"{}"})

    assert fake.dlq_entries == ["1-0"]  # retry actually reaches the DLQ
    assert fake.acked_ids == ["1-0"]


def test_dead_letter_of_reports_the_delivery_count_the_dead_letter_copied(broker) -> None:
    dead = broker._dead_letter_of("orders", b"1-0", {b"data": b"{}", b"h:attempts": b"4"})

    assert dead.attempts == 4


def test_dead_letter_of_counts_one_attempt_for_a_dead_letter_written_by_an_earlier_version(
    broker,
) -> None:
    """Dead letters written before ``h:attempts`` was copied carry no count."""
    dead = broker._dead_letter_of("orders", b"1-0", {b"data": b"{}"})

    assert dead.attempts == 1


async def test_close_calls_aclose(broker, fake) -> None:
    await broker.close()
    assert fake.closed is True


# ---------------------------------------------------------------------------
# Stateful behavioral layer — a fake that models consumer-group semantics
# (append-only streams, per-group last-delivered cursor, PEL, XACK clearing,
# XAUTOCLAIM recovery). Unlike the recording FakeRedis above (which pins the
# exact commands/args), this exercises the adapter's consume→ack→reclaim
# *behavior*: a published message is consumable, ACK clears it from pending,
# and an un-ACK'd message is recoverable via reclaim — none of which the
# canned-return fake can assert (#40).
# ---------------------------------------------------------------------------


class StatefulFakeRedis:
    """In-memory Redis Streams + consumer groups, faithful enough to test
    delivery semantics without a server.

    Models (semantics probed against real Redis 7 / redis-py 6.4):
      * append-only streams with monotonic ``<seq>-0`` ids; ``maxlen`` trims
        the stream WITHOUT touching any group's PEL (real MAXLEN trimming is
        blind to pending state);
      * per-(stream, group) last-delivered cursor and a pending-entries dict
        (PEL) recording the owning consumer and a delivery timestamp on the
        fake's **virtual clock** (``now_ms`` / ``advance()`` — deterministic,
        no sleeps);
      * ``>`` reads deliver only past-the-cursor messages and add them to the
        PEL; XACK removes from the PEL;
      * XREADGROUP with no data returns ``[]`` for ``block=None`` and any
        ``block > 0`` (redis-py returns ``[]`` on a BLOCK timeout; the fake
        skips the actual wait). ``block == 0`` on an empty read raises — real
        Redis blocks FOREVER there, which a fake cannot model, so it fails
        loudly instead of returning the inverted ``[]``;
      * XAUTOCLAIM honors ``min_idle_time`` against the virtual clock, caps
        claims at ``count`` (Redis default 100) and returns an inclusive
        continuation cursor — ``0-0`` once the PEL scan completes; claiming
        reassigns the consumer and
        RESETS the idle clock; pending ids no longer present in the stream
        (trimmed/XDEL'd while pending) are reported via the third (deleted)
        tuple element and purged from the PEL;
      * XPENDING's range form takes ``(``-prefixed exclusive bounds and the
        ``IDLE`` filter; ``eval`` runs ``claim_pending``'s script as well as
        ``renew_claim``'s, replying with raw nested lists as Lua does;
      * a consumer exists in its group from the first XREADGROUP or XAUTOCLAIM
        naming it (even one that finds nothing) until XGROUP DELCONSUMER, which
        also drops that consumer's pending entries from the PEL — the data loss
        an unconditional delete causes.
    """

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[bytes, dict[bytes, bytes]]]] = {}
        # (stream, group) -> {"cursor": int, "pel": dict[bytes, dict]}
        # pel entry: mid -> {"consumer": str, "delivered_ms": int}
        self.groups: dict[tuple[str, str], dict[str, Any]] = {}
        # (stream, group, mid) -> Redis's delivery count: XREADGROUP and
        # XAUTOCLAIM raise it, the JUSTID renewal does not.
        self.times_delivered: dict[tuple[str, str, bytes], int] = {}
        # (stream, group) -> consumer names XINFO CONSUMERS would list.
        self.consumers: dict[tuple[str, str], set[str]] = {}
        self._seq: dict[str, int] = {}
        self.closed = False
        # Virtual clock (ms). Deliveries/claims are stamped with it; tests
        # advance it to make idle-time behavior deterministic.
        self.now_ms = 0

    def advance(self, ms: int) -> None:
        """Advance the virtual clock — 'time passes' for idle-time checks."""
        self.now_ms += ms

    async def xadd(
        self, name: str, fields: dict, *, maxlen: int | None = None, approximate: bool = True
    ) -> bytes:
        seq = self._seq.get(name, 0) + 1
        self._seq[name] = seq
        mid = f"{seq}-0".encode()
        self.streams.setdefault(name, []).append((mid, dict(fields)))
        if maxlen is not None and len(self.streams[name]) > maxlen:
            self.streams[name] = self.streams[name][-maxlen:]
        return mid

    async def xgroup_create(
        self, name: str, groupname: str, id: str = "$", mkstream: bool = False
    ) -> bool:
        key = (name, groupname)
        if key in self.groups:
            raise RuntimeError("BUSYGROUP Consumer Group name already exists")
        # id='0' → cursor before the first message (deliver backlog);
        # id='$'  → cursor at the current tail (only new messages).
        cursor = 0 if id == "0" else self._seq.get(name, 0)
        self.groups[key] = {"cursor": cursor, "pel": {}}
        return True

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: dict,
        count: int | None = None,
        block: int | None = None,
    ) -> list:
        out = []
        for name, _sid in streams.items():  # adapter always passes ">"
            grp = self.groups[(name, groupname)]
            self.consumers.setdefault((name, groupname), set()).add(consumername)
            delivered = []
            for mid, fields in self.streams.get(name, []):
                seq = int(mid.split(b"-")[0])
                if seq > grp["cursor"]:
                    delivered.append((mid, fields))
                    grp["pel"][mid] = {"consumer": consumername, "delivered_ms": self.now_ms}
                    self.times_delivered[(name, groupname, mid)] = 1
                    grp["cursor"] = seq
                    if count is not None and len(delivered) >= count:
                        break
            if delivered:
                out.append((name.encode(), delivered))
        if not out and block == 0:
            raise NotImplementedError(
                "XREADGROUP BLOCK 0 with no data blocks FOREVER on real Redis "
                "— the fake cannot model an infinite block; "
                "pass block > 0 (returns [] on timeout) or block=None."
            )
        # No data: redis-py returns [] both non-blocking and after a BLOCK
        # timeout (probed, Redis 7 / redis-py 6.4). The fake skips the wait.
        return out

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        pel = self.groups[(name, groupname)]["pel"]
        acked = 0
        for i in ids:
            mid = i if isinstance(i, bytes) else i.encode()
            if pel.pop(mid, None) is not None:
                acked += 1
        return acked

    async def xautoclaim(
        self,
        name: str,
        groupname: str,
        consumername: str,
        min_idle_time: int,
        start_id: str | bytes = "0-0",
        count: int | None = None,
    ) -> Any:
        limit = 100 if count is None else count  # Redis COUNT default is 100
        self.consumers.setdefault((name, groupname), set()).add(consumername)
        pel = self.groups[(name, groupname)]["pel"]
        by_id = dict(self.streams.get(name, []))
        sid = start_id.decode() if isinstance(start_id, bytes) else start_id
        start_seq = int(sid.split("-")[0])
        claimed: list[tuple[bytes, dict[bytes, bytes]]] = []
        deleted: list[bytes] = []
        cursor = b"0-0"  # scan completed unless the count cap interrupts it
        for mid in sorted(pel.keys(), key=lambda m: int(m.split(b"-")[0])):
            if int(mid.split(b"-")[0]) < start_seq:
                continue  # start_id is INCLUSIVE (probed real-Redis behavior)
            if len(claimed) + len(deleted) >= limit:
                cursor = mid  # continuation cursor: next unscanned entry
                break
            if mid not in by_id:
                # Trimmed/XDEL'd while still pending: real Redis reports the id
                # via the third tuple element and purges it from the PEL as a
                # side effect — it is NOT handed back as a claimable entry with
                # empty fields.
                del pel[mid]
                deleted.append(mid)
                continue
            entry = pel[mid]
            if self.now_ms - entry["delivered_ms"] < min_idle_time:
                continue  # not idle long enough — real XAUTOCLAIM skips it
            entry["consumer"] = consumername  # reassign to the claiming consumer
            entry["delivered_ms"] = self.now_ms  # claiming RESETS the idle clock
            key = (name, groupname, mid)
            self.times_delivered[key] = self.times_delivered.get(key, 0) + 1
            claimed.append((mid, by_id[mid]))
        return (cursor, claimed, deleted)

    async def xpending_range(
        self,
        name: str,
        groupname: str,
        min: str | bytes,
        max: str | bytes,
        count: int,
        consumername: str | None = None,
        idle: int | None = None,
    ) -> list[dict[str, Any]]:
        """XPENDING over ``min``..``max`` (ids, ``(id`` exclusive, or ``-``/``+``),
        oldest first, at most ``count``, only entries idle at least ``idle`` ms."""

        def seq(bound: str | bytes) -> int:
            text = bound.decode() if isinstance(bound, bytes) else bound
            return int(text.removeprefix("(").split("-")[0])

        def exclusive(bound: str | bytes) -> int:
            return int((bound.decode() if isinstance(bound, bytes) else bound).startswith("("))

        low = 0 if min in ("-", b"-") else seq(min) + exclusive(min)
        high = float("inf") if max in ("+", b"+") else seq(max) - exclusive(max)
        pel = self.groups[(name, groupname)]["pel"]
        return [
            {
                "message_id": mid,
                "consumer": entry["consumer"].encode(),
                "time_since_delivered": self.now_ms - entry["delivered_ms"],
                "times_delivered": self.times_delivered.get((name, groupname, mid), 1),
            }
            for mid, entry in sorted(pel.items(), key=lambda item: seq(item[0]))
            if low <= seq(mid) <= high
            and (consumername is None or entry["consumer"] == consumername)
            and (idle is None or self.now_ms - entry["delivered_ms"] >= idle)
        ][:count]

    async def xgroup_delconsumer(self, name: str, groupname: str, consumername: str) -> int:
        """Remove the consumer and its pending entries; return how many it had pending."""
        pel = self.groups[(name, groupname)]["pel"]
        owned = [mid for mid, entry in pel.items() if entry["consumer"] == consumername]
        for mid in owned:
            del pel[mid]
        self.consumers.get((name, groupname), set()).discard(consumername)
        return len(owned)

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        """Run the ownership-renewal, the read's reset, the keep, the release or the
        single-entry claim script.

        Renewal returns 1, resets the idle clock and raises a delivery count of
        0 to 1 when the entry is pending for the named consumer, else 0
        (pending for a peer, or not pending at all). The reset sets the count
        of each named entry the consumer owns to 0.
        """
        if "XAUTOCLAIM" in script:
            return await self._claim_one(*keys_and_args)
        if script in (_COUNT_READS_SCRIPT, _UNREAD_LOSS_SCRIPT):
            return 0  # the fake keeps no count of the entries a group read
        assert "XCLAIM" in script and "XPENDING" in script, "fake only models renew_claim"
        args = [a.decode() if isinstance(a, bytes) else str(a) for a in keys_and_args]
        if script == _RELEASE_SCRIPT:
            return self._release(*args)
        if "for i" in script:
            stream, group, consumer, *mids = args
            pel = self.groups[(stream, group)]["pel"]
            kept = 0
            for mid in mids:
                entry = pel.get(mid.encode())
                if entry is not None and entry["consumer"] == consumer:
                    entry["delivered_ms"] = self.now_ms
                    kept += 1
                    if script != _KEEP_CLAIMS_SCRIPT:
                        self.times_delivered[(stream, group, mid.encode())] = 0
            return kept
        stream, group, mid, consumer = args
        entry = self.groups[(stream, group)]["pel"].get(mid.encode())
        if entry is None or entry["consumer"] != consumer:
            return 0
        entry["delivered_ms"] = self.now_ms
        key = (stream, group, mid.encode())
        self.times_delivered[key] = max(self.times_delivered.get(key, 1), 1)
        return 1

    def _release(
        self,
        stream: str,
        group: str,
        consumer: str,
        released: str,
        idle_ms: str,
        taken_back: str,
        first: str,
        last: str,
        *keep: str,
    ) -> list[bytes]:
        """XCLAIM each entry ``consumer`` owns to ``released``; ids gone from the stream."""
        pel = self.groups[(stream, group)]["pel"]
        present = {mid for mid, _fields in self.streams.get(stream, [])}
        dropped = []
        for mid, entry in list(pel.items()):
            if entry["consumer"] != consumer or mid.decode() in keep:
                continue
            if first != "-" and mid.decode() != first:
                continue
            if mid not in present:
                del pel[mid]
                dropped.append(mid)
                continue
            entry.update(consumer=released, delivered_ms=self.now_ms - int(idle_ms))
            self.consumers.setdefault((stream, group), set()).add(released)
            key = (stream, group, mid)
            self.times_delivered[key] = max(self.times_delivered.get(key, 1) - int(taken_back), 0)
        return dropped

    async def _claim_one(self, *keys_and_args: Any) -> list[Any]:
        """XPENDING IDLE on one id, then XAUTOCLAIM COUNT 1 from it, as raw Lua lists."""
        stream, group, consumer, min_idle, mid = (
            a.decode() if isinstance(a, bytes) else str(a) for a in keys_and_args
        )
        if not await self.xpending_range(stream, group, mid, mid, 1, idle=int(min_idle)):
            return [b"0-0", [], []]
        cursor, claimed, deleted = await self.xautoclaim(
            stream, group, consumer, int(min_idle), start_id=mid, count=1
        )
        rows = [
            [cid, [part for pair in fields.items() for part in pair]] for cid, fields in claimed
        ]
        return [cursor, rows, deleted]

    async def aclose(self) -> None:
        self.closed = True


async def worked_off(consumer: BrokerConsumer) -> None:
    """Wait until every queued entry is through; raise what took a listener down."""
    while batches := set(consumer._dispatch._batches):
        try:
            await asyncio.gather(*batches)
        except BaseExceptionGroup as group:
            raise group.exceptions[0] from None


async def reclaim(consumer: BrokerConsumer, target: str) -> None:
    """One reclaim of ``target``, until every listener it started has returned."""
    await consumer._reclaim(target)
    await worked_off(consumer)


async def handle(consumer: BrokerConsumer, target: str, messages: Any) -> None:
    """Hand a read's ``messages`` to the consumer and wait for their listeners."""
    consumer._handle(target, messages)
    await worked_off(consumer)


@pytest.fixture
def stateful_fake() -> StatefulFakeRedis:
    return StatefulFakeRedis()


@pytest.fixture
def stateful_broker(stateful_fake: StatefulFakeRedis) -> RedisStreamsBroker:
    return RedisStreamsBroker(
        client=stateful_fake, stream_prefix="modulith.events", consumer_group="g"
    )


async def test_publish_then_consume_round_trip(stateful_broker) -> None:
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b'{"id": 1}', headers={"event_type": "Order"})

    messages = await stateful_broker.read("orders", consumer="c1", count=10, block_ms=1)
    assert messages
    _stream, entries = messages[0]
    (_mid, fields) = entries[0]
    assert fields[b"data"] == b'{"id": 1}'
    assert fields[b"h:event_type"] == b"Order"
    # A second ">" read returns nothing new — the message was delivered once.
    # block_ms must be POSITIVE: BLOCK 0 on an exhausted stream blocks forever
    # on real Redis; a positive BLOCK times out and returns [].
    assert await stateful_broker.read("orders", consumer="c1", count=10, block_ms=1) == []


async def test_unacked_message_is_recoverable_via_reclaim(stateful_broker) -> None:
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b"payload")
    [(_s, [(mid, _f)])] = await stateful_broker.read("orders", consumer="c1", block_ms=1)

    # Not ACK'd → still pending → another consumer can reclaim it (crash recovery).
    _cursor, claimed, _deleted = await stateful_broker.reclaim(
        "orders", consumer="c2", min_idle_ms=0
    )
    assert [m for m, _ in claimed] == [mid]


async def test_ack_clears_message_from_pending(stateful_broker) -> None:
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b"payload")
    [(_s, [(mid, _f)])] = await stateful_broker.read("orders", consumer="c1", block_ms=1)

    await stateful_broker.ack("orders", mid.decode())

    # ACK'd → no longer pending → reclaim finds nothing to recover.
    _cursor, claimed, _deleted = await stateful_broker.reclaim(
        "orders", consumer="c2", min_idle_ms=0
    )
    assert claimed == []


async def test_remove_consumer_deletes_an_identity_with_nothing_pending(
    stateful_broker, stateful_fake
) -> None:
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b"payload")
    [(_s, [(mid, _f)])] = await stateful_broker.read("orders", consumer="c1", block_ms=1)
    await stateful_broker.ack("orders", mid.decode())
    stream = "modulith.events.orders"
    assert stateful_fake.consumers[(stream, "g")] == {"c1"}

    assert await stateful_broker.remove_consumer("orders", consumer="c1") is True

    assert stateful_fake.consumers[(stream, "g")] == set()


async def test_remove_consumer_keeps_an_identity_that_still_owns_a_pending_entry(
    stateful_broker, stateful_fake
) -> None:
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b"payload")
    [(_s, [(mid, _f)])] = await stateful_broker.read("orders", consumer="c1", block_ms=1)

    assert await stateful_broker.remove_consumer("orders", consumer="c1") is False

    assert stateful_fake.consumers[("modulith.events.orders", "g")] == {"c1"}
    _cursor, claimed, _deleted = await stateful_broker.reclaim(
        "orders", consumer="c2", min_idle_ms=0
    )
    assert [m for m, _ in claimed] == [mid]


async def test_remove_consumer_ignores_a_peers_pending_entry(
    stateful_broker, stateful_fake
) -> None:
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b"payload")
    await stateful_broker.read("orders", consumer="busy", block_ms=1)
    assert await stateful_broker.read("orders", consumer="idle", block_ms=1) == []

    assert await stateful_broker.remove_consumer("orders", consumer="idle") is True

    assert stateful_fake.consumers[("modulith.events.orders", "g")] == {"busy"}


async def test_remove_consumer_uses_the_named_group(stateful_fake) -> None:
    broker = RedisStreamsBroker(client=stateful_fake, stream_prefix="modulith.events")
    await broker.ensure_group("orders", "modulith-billing")
    await broker.read("orders", consumer="c1", group="modulith-billing", block_ms=1)

    assert await broker.remove_consumer("orders", consumer="c1", group="modulith-billing") is True

    assert stateful_fake.consumers[("modulith.events.orders", "modulith-billing")] == set()


async def test_group_created_at_id_zero_delivers_pre_existing_backlog(stateful_broker) -> None:
    """Behavioral form of #39: a message published BEFORE the group exists is
    still delivered. The adapter's ensure_group(id='0') is what makes this work;
    a regression to '$' would leave the backlog undelivered and fail here."""
    await stateful_broker.publish("orders", b"published-before-subscribe")
    await stateful_broker.ensure_group("orders")  # adapter passes id='0'

    messages = await stateful_broker.read("orders", consumer="c1", count=10, block_ms=1)
    assert messages
    _stream, [(_mid, fields)] = messages[0]
    assert fields[b"data"] == b"published-before-subscribe"


async def test_read_with_block_zero_on_empty_stream_is_rejected_by_fake(stateful_broker) -> None:
    """BLOCK 0 on an empty stream blocks FOREVER on real Redis — the old fake
    returned [] immediately, the inverted contract. The fake cannot block
    forever, so it must fail loudly instead."""
    await stateful_broker.ensure_group("orders")
    with pytest.raises(NotImplementedError, match="BLOCK 0"):
        await stateful_broker.read("orders", consumer="c1", block_ms=0)


async def test_reclaim_honors_min_idle_time(stateful_fake, stateful_broker) -> None:
    """XAUTOCLAIM must NOT steal a freshly-delivered in-flight message: real
    Redis refuses to claim entries idle < min_idle_time; the old fake claimed
    everything unconditionally."""
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b"payload")
    [(_s, [(mid, _f)])] = await stateful_broker.read("orders", consumer="c1", block_ms=1)

    # Freshly delivered (idle ~0) — the production 60s threshold must not
    # claim it away from the (possibly just slow) owning consumer.
    _cursor, claimed, _deleted = await stateful_broker.reclaim(
        "orders", consumer="c2", min_idle_ms=60_000
    )
    assert claimed == []

    # Once it has been pending past the threshold, it IS reclaimable.
    stateful_fake.advance(60_000)
    _cursor, claimed, _deleted = await stateful_broker.reclaim(
        "orders", consumer="c2", min_idle_ms=60_000
    )
    assert [m for m, _ in claimed] == [mid]

    # Claiming RESET the idle clock (probed real-Redis behavior): the entry is
    # immediately un-reclaimable again until it re-ages past the threshold.
    _cursor, claimed, _deleted = await stateful_broker.reclaim(
        "orders", consumer="c3", min_idle_ms=1
    )
    assert claimed == []


async def test_fake_xautoclaim_caps_at_count_and_pages_via_cursor(
    stateful_fake, stateful_broker
) -> None:
    """Real XAUTOCLAIM enforces COUNT and returns a continuation cursor — the
    old fake returned the entire PEL in one call. Probed at raw-client level;
    the adapter's reclaim() follows the cursor itself
    (test_reclaim_follows_cursor_to_drain_full_backlog)."""
    await stateful_broker.ensure_group("orders")
    for i in range(5):
        await stateful_broker.publish("orders", f"m{i}".encode())
    await stateful_broker.read("orders", consumer="c1", count=100, block_ms=1)  # 5 → PEL

    cursor1, claimed1, _ = await stateful_fake.xautoclaim(
        "modulith.events.orders", "g", "c2", 0, start_id="0-0", count=2
    )
    assert len(claimed1) == 2  # capped at count, NOT all 5
    assert cursor1 != b"0-0"  # continuation cursor — more pending remain

    cursor2, claimed2, _ = await stateful_fake.xautoclaim(
        "modulith.events.orders", "g", "c2", 0, start_id=cursor1, count=2
    )
    assert len(claimed2) == 2
    cursor3, claimed3, _ = await stateful_fake.xautoclaim(
        "modulith.events.orders", "g", "c2", 0, start_id=cursor2, count=2
    )
    assert len(claimed3) == 1
    assert cursor3 == b"0-0"  # PEL scan completed
    assert len({m for m, _ in claimed1 + claimed2 + claimed3}) == 5  # no overlap, full drain


async def test_reclaim_follows_cursor_to_drain_full_backlog(stateful_broker) -> None:
    """reclaim() must page via XAUTOCLAIM's continuation cursor.

    A single XAUTOCLAIM(start_id='0-0', count=100) that never follows the
    returned cursor drains a larger-than-COUNT idle-pending backlog only across
    successive poll cycles. Paging until the cursor comes back 0-0 is exactly
    one full PEL scan — bounded, no spin.
    """
    await stateful_broker.ensure_group("orders")
    for i in range(5):
        await stateful_broker.publish("orders", f"m{i}".encode())
    await stateful_broker.read("orders", consumer="c1", count=100, block_ms=1)  # 5 → PEL

    cursor, claimed, deleted = await stateful_broker.reclaim(
        "orders", consumer="c2", min_idle_ms=0, count=2
    )

    # ONE reclaim() call drains the whole idle-pending backlog (2+2+1 pages)…
    assert len({m for m, _ in claimed}) == 5  # no overlap, full drain
    assert deleted == []
    # …and reports the completed scan.
    assert cursor == b"0-0"


async def test_trimmed_pending_entry_is_reported_deleted_and_purged(stateful_fake) -> None:
    """MAXLEN-trim vs PEL: an entry trimmed from the
    stream while still pending is reported via XAUTOCLAIM's third
    (deleted) element and purged from the PEL — NOT handed back as a claimable
    entry with empty fields (the old fake's silently-different failure mode).
    """
    broker = RedisStreamsBroker(
        client=stateful_fake,
        stream_prefix="modulith.events",
        consumer_group="g",
        max_stream_len=2,
    )
    await broker.ensure_group("orders")
    await broker.publish("orders", b"m1")
    [(_s, [(mid1, _f)])] = await broker.read("orders", consumer="c1", count=10, block_ms=1)

    # Publish burst trims m1 out of the stream while it is still pending.
    await broker.publish("orders", b"m2")
    await broker.publish("orders", b"m3")

    _cursor, claimed, deleted = await broker.reclaim("orders", consumer="c2", min_idle_ms=0)
    assert deleted == [mid1]  # reported as permanently lost
    assert claimed == []  # m2/m3 were never delivered → not in the PEL

    # Purged from the PEL server-side: a second reclaim reports nothing.
    _cursor, claimed2, deleted2 = await broker.reclaim("orders", consumer="c2", min_idle_ms=0)
    assert claimed2 == []
    assert deleted2 == []


async def test_renew_claim_resets_idle_for_the_owner_and_refuses_a_peer(
    stateful_fake, stateful_broker
) -> None:
    await stateful_broker.ensure_group("orders")
    await stateful_broker.publish("orders", b"m1")
    [(_s, [(mid, _f)])] = await stateful_broker.read("orders", consumer="a", count=10, block_ms=1)
    mid = mid.decode()
    stateful_fake.advance(900)

    assert await stateful_broker.renew_claim("orders", mid, consumer="b") is False
    assert await stateful_broker.renew_claim("orders", mid, consumer="a") is True
    stateful_fake.advance(900)

    # Renewed at t=900, so at t=1800 it is only 900 ms idle: a peer's reclaim
    # with a 1000 ms threshold leaves it alone.
    _cursor, claimed, _deleted = await stateful_broker.reclaim(
        "orders", consumer="b", min_idle_ms=1000
    )
    assert claimed == []
    await stateful_broker.ack("orders", mid)
    assert await stateful_broker.renew_claim("orders", mid, consumer="a") is False


async def test_pending_entries_lists_every_idle_entry_page_by_page(
    stateful_broker, stateful_fake
) -> None:
    await stateful_broker.ensure_group("t")
    for n in range(5):
        await stateful_broker.publish("t", f"m{n}".encode())
    await stateful_broker.read("t", consumer="crashed", count=4, block_ms=1)
    stateful_fake.advance(500)
    await stateful_broker.read("t", consumer="live", count=10, block_ms=1)

    listed = await stateful_broker.pending_entries("t", min_idle_ms=500, count=2)

    # The read counts no delivery: none of these entries started.
    assert listed == [(f"{n}-0", 500, 0, False) for n in range(1, 5)]


async def test_read_returns_its_batch_when_marking_it_not_started_fails(caplog) -> None:
    class ResetFails(FakeRedis):
        async def xreadgroup(self, *args: Any, **kwargs: Any) -> list:
            await super().xreadgroup(*args, **kwargs)
            return [(b"modulith.events.t", _ENTRIES)]

        async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> int:
            raise ConnectionError("connection reset")

    broker = RedisStreamsBroker(
        client=ResetFails(), stream_prefix="modulith.events", consumer_group="g"
    )

    with caplog.at_level("WARNING", logger="modulith.adapters.redis"):
        messages = await broker.read("t", consumer="c1")

    assert [mid for mid, _fields in messages[0][1]] == [b"1-0", b"2-0"]
    assert "could not mark 2 entries read from modulith.events.t as not started" in caplog.text


_ENTRIES = [(b"1-0", {b"data": b"{}"}), (b"2-0", {b"data": b"{}"})]


@pytest.mark.parametrize(
    "reply",
    [{b"modulith.events.t": [_ENTRIES]}, {b"modulith.events.t": _ENTRIES}],
    ids=["resp3", "resp3-unified"],
)
async def test_read_accepts_the_resp3_map_reply(reply: dict[bytes, Any]) -> None:
    """With ``protocol=3`` in the URL redis-py answers XREADGROUP with a map,
    each stream's entries wrapped in a one-item list (or bare, with
    ``legacy_responses=false``). read() unpacked it as RESP2's list of pairs
    and raised after the entries were already pending, so every event waited
    for a reclaim."""

    class Resp3(FakeRedis):
        async def xreadgroup(self, *args: Any, **kwargs: Any) -> Any:
            await super().xreadgroup(*args, **kwargs)
            return reply

    fake = Resp3()
    broker = RedisStreamsBroker(client=fake, stream_prefix="modulith.events", consumer_group="g")

    messages = await broker.read("t", consumer="c1")

    assert messages == [(b"modulith.events.t", _ENTRIES)]
    _script, _numkeys, keys_and_args = fake.eval_calls[-1]
    assert keys_and_args[-2:] == (b"1-0", b"2-0")


async def test_claim_pending_claims_only_the_named_entry_once_it_has_been_idle_long_enough(
    stateful_broker, stateful_fake
) -> None:
    await stateful_broker.ensure_group("t")
    for n in range(2):
        await stateful_broker.publish("t", f"m{n}".encode())
    await stateful_broker.read("t", consumer="crashed", count=10, block_ms=1)
    stateful_fake.advance(100)

    assert await stateful_broker.claim_pending("t", "1-0", consumer="c2", min_idle_ms=101) == (
        b"0-0",
        [],
        [],
    )
    _cursor, claimed, deleted = await stateful_broker.claim_pending(
        "t", "1-0", consumer="c2", min_idle_ms=100
    )

    assert claimed == [(b"1-0", {b"data": b"m0"})]
    assert deleted == []
    pel = stateful_fake.groups[("modulith.events.t", "g")]["pel"]
    assert {mid: entry["consumer"] for mid, entry in pel.items()} == {
        b"1-0": "c2",
        b"2-0": "crashed",
    }
    assert stateful_fake.times_delivered[("modulith.events.t", "g", b"1-0")] == 1
    assert stateful_fake.times_delivered[("modulith.events.t", "g", b"2-0")] == 0


async def test_claim_pending_reports_an_entry_trimmed_from_the_stream_as_deleted(
    stateful_broker, stateful_fake
) -> None:
    await stateful_broker.ensure_group("t")
    await stateful_broker.publish("t", b"m0")
    await stateful_broker.read("t", consumer="crashed", count=10, block_ms=1)
    stateful_fake.streams["modulith.events.t"].clear()

    assert await stateful_broker.claim_pending("t", "1-0", consumer="c2", min_idle_ms=0) == (
        b"0-0",
        [],
        [b"1-0"],
    )


@event
@dataclass(frozen=True)
class ReplicaWork:
    n: int


def _replica(
    broker: RedisStreamsBroker,
    name: str,
    listener: Any,
    serializer: JsonEventSerializer,
    min_idle_ms: int,
) -> BrokerConsumer:
    bus = InMemoryEventBus()
    bus.register(ReplicaWork, listener)
    return BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name=name,
        group="g",
        targets=["t"],
        poll_block_ms=1,
        reclaim_min_idle_ms=min_idle_ms,
        dispatch_concurrency=1,
    )


async def _publish_work(
    broker: RedisStreamsBroker, serializer: JsonEventSerializer, n: int
) -> None:
    for i in range(1, n + 1):
        await broker.publish(
            "t", serializer.serialize(ReplicaWork(i)), {"event_type": f"{__name__}.ReplicaWork"}
        )


@pytest.mark.parametrize("how", ["read", "reclaim"])
async def test_peer_reclaim_mid_batch_does_not_double_dispatch(
    stateful_fake, stateful_broker, how: str
) -> None:
    """Replica A works a three-message batch (each listener call 600 ms, under
    the 1000 ms reclaim threshold). Replica B's reclaim fires as A finishes the
    second message, when the third has sat unstarted for 1200 ms. Each message
    must reach a listener once: B runs the third, A skips it."""
    serializer = JsonEventSerializer(allowed_event_types=[ReplicaWork])
    calls: list[tuple[str, int]] = []
    replica_b: BrokerConsumer

    async def on_a(evt: ReplicaWork) -> None:
        calls.append(("a", evt.n))
        stateful_fake.advance(600)
        if evt.n == 2:
            await reclaim(replica_b, "t")

    async def on_b(evt: ReplicaWork) -> None:
        calls.append(("b", evt.n))

    replica_a = _replica(stateful_broker, "a", on_a, serializer, 1000)
    replica_b = _replica(stateful_broker, "b", on_b, serializer, 1000)
    await stateful_broker.ensure_group("t")
    await _publish_work(stateful_broker, serializer, 3)

    if how == "read":
        await handle(
            replica_a, "t", await stateful_broker.read("t", consumer="a", count=10, block_ms=1)
        )
    else:
        await stateful_broker.read("t", consumer="crashed", count=10, block_ms=1)
        stateful_fake.advance(1050)  # the threshold plus the 50 ms failure backoff
        await reclaim(replica_a, "t")

    assert sorted(n for _who, n in calls) == [1, 2, 3]
    assert ("b", 3) in calls
    assert stateful_fake.groups[("modulith.events.t", "g")]["pel"] == {}


# ---------------------------------------------------------------------------
# a Redis error whose text cannot be produced
# ---------------------------------------------------------------------------


class _UnprintableError(Exception):
    """An exception whose ``__str__`` raises, as a third-party one that skips
    ``super().__init__`` and formats a missing attribute does."""

    def __str__(self) -> str:
        return str(self.message)  # type: ignore[attr-defined]


@pytest.mark.parametrize("command", ["xreadgroup", "xpending_range"])
async def test_a_read_or_reclaim_error_whose_text_cannot_be_produced_keeps_the_consumer_polling(
    command: str,
) -> None:
    """Looking for NOGROUP in the error's text raised instead, so the poll
    loop died after one failure with health "failed"."""
    calls = 0

    class FailingRedis(FakeRedis):
        async def xreadgroup(self, *args: Any, **kwargs: Any) -> list:
            nonlocal calls
            if command == "xreadgroup":
                calls += 1
                raise _UnprintableError(7)
            self.armed = True
            return []

        async def xpending_range(self, *args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            # Armed by the first read: a reclaim failure inside start() is not the poll loop's.
            if command == "xpending_range" and getattr(self, "armed", False):
                calls += 1
                raise _UnprintableError(7)
            return []

    broker = RedisStreamsBroker(client=FailingRedis(), consumer_group="g")
    consumer = BrokerConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="orders:1",
        group="g",
        targets=["t"],
        poll_block_ms=1,
        reclaim_min_idle_ms=0,
    )
    await consumer.start()
    try:
        deadline = asyncio.get_running_loop().time() + 5.0
        while calls < 3 and asyncio.get_running_loop().time() < deadline:
            if consumer.health().status == "failed":
                break
            await asyncio.sleep(0.01)
        polled, health = calls, consumer.health()
    finally:
        await consumer.stop()

    assert (health.status, health.detail) == ("degraded", "_UnprintableError(7)")
    assert polled >= 3


async def test_a_group_or_stream_error_whose_text_cannot_be_produced_is_raised_unchanged() -> None:
    """Matching BUSYGROUP or "no such key" in the error's text raised an
    AttributeError instead, replacing the Redis error."""

    class FailingRedis(FakeRedis):
        async def xgroup_create(self, *args: Any, **kwargs: Any) -> bool:
            raise _UnprintableError(7)

        async def xinfo_groups(self, name: str) -> list:
            raise _UnprintableError(8)

    broker = RedisStreamsBroker(client=FailingRedis(), consumer_group="g")

    with pytest.raises(_UnprintableError):
        await broker.ensure_group("t")
    with pytest.raises(_UnprintableError):
        await broker._consumer_groups("modulith.events.t")


# ---------------------------------------------------------------------------
# registration hook
# ---------------------------------------------------------------------------


def test_register_hook_noop_when_broker_not_redis(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    configure(package="fakeapp", broker="memory")
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    assert "redis-streams" not in registry.schemes()


def test_register_hook_registers_when_configured(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379")
    configure(package="fakeapp", broker="redis-streams")
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    assert "redis-streams" in registry.schemes()


def test_runtime_loads_redis_broker_builtin_when_configured(make_fake_app, monkeypatch) -> None:
    """Normal bootstrap must load the shipped Redis adapter.

    Unit tests that call ``modulith_register_brokers`` directly are not enough:
    process topology uses the runtime's plugin manager, so the adapter must be
    registered through the same built-in plugin path as the rest of modulith.
    """
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379")
    configure(package="fakeapp", broker="redis-streams")

    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    assert "redis-streams" in _runtime.broker_registry.schemes()


def test_register_hook_reads_broker_options_from_config(make_fake_app, monkeypatch) -> None:
    """[tool.modulith.broker] settings (broker_options) reach the adapter.

    Regression: TOML broker options were never parsed/consumed — only env
    vars were honored — so the SPEC's broker config silently did nothing.
    """
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    # No env overrides → broker_options is the sole source.
    for key in ("REDIS_URL", "MODULITH_STREAM_PREFIX"):
        monkeypatch.delenv(key, raising=False)
    configure(
        package="fakeapp",
        broker="redis-streams",
        broker_options={"stream_prefix": "myapp.evts"},
    )
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")
    assert broker._stream_prefix == "myapp.evts"


def test_env_var_overrides_broker_options_for_stream_prefix(make_fake_app, monkeypatch) -> None:
    """Env > TOML: deploy-time MODULITH_STREAM_PREFIX wins over broker_options."""
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_STREAM_PREFIX", "prefix-from-env")
    configure(
        package="fakeapp",
        broker="redis-streams",
        broker_options={"stream_prefix": "prefix-from-toml"},
    )
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")
    assert broker._stream_prefix == "prefix-from-env"


@pytest.mark.parametrize(
    ("env_group", "option_group"),
    [
        (None, "grp-from-toml"),
        ("grp-from-env", None),
        ("grp-from-env", "grp-from-toml"),
    ],
    ids=["option", "env-var", "env-var-and-option"],
)
async def test_register_hook_default_group_ignores_consumer_group_settings(
    monkeypatch: pytest.MonkeyPatch,
    fake: FakeRedis,
    env_group: str | None,
    option_group: str | None,
) -> None:
    """``consumer_group`` and ``MODULITH_CONSUMER_GROUP`` are not Redis settings.

    Process-per-module workers pass their own group on every broker call, so
    the setting only ever renamed the group of a call that passes none. The
    registration hook leaves that default at the adapter's own, and a stale
    deployment that still sets either one changes nothing.
    """
    from redis.asyncio import Redis

    from modulith.config import Configuration
    from modulith.runtime import _runtime

    for key in ("REDIS_URL", "MODULITH_STREAM_PREFIX", "MODULITH_CONSUMER_GROUP"):
        monkeypatch.delenv(key, raising=False)
    if env_group is not None:
        monkeypatch.setenv("MODULITH_CONSUMER_GROUP", env_group)
    options = {} if option_group is None else {"consumer_group": option_group}
    monkeypatch.setattr(
        _runtime,
        "_config",
        Configuration(package="fakeapp", broker="redis-streams", broker_options=options),
    )
    monkeypatch.setattr(Redis, "from_pool", lambda pool: fake)

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    await registry.get("redis-streams").ensure_group("orders")

    assert fake.groups == [("modulith.events.orders", "modulith")]


def test_env_var_overrides_broker_options_for_max_payload_bytes(make_fake_app, monkeypatch) -> None:
    """MODULITH_BROKER_MAX_PAYLOAD_BYTES must win over broker_options.

    Regression: cli.py's process-topology forwarding writes every
    broker_options key into each worker's environment as
    MODULITH_BROKER_<KEY>, but the redis adapter never read it back for this
    key — the forwarded override was silently dropped and the TOML/default
    value stayed in effect.
    """
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", "999999")
    configure(
        package="fakeapp",
        broker="redis-streams",
        broker_options={"max_payload_bytes": 111},
    )
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")
    assert broker._max_payload_bytes == 999999


def test_env_var_overrides_broker_options_for_dlq_max_stream_len(
    make_fake_app, monkeypatch
) -> None:
    """MODULITH_BROKER_DLQ_MAX_STREAM_LEN must win over broker_options.

    Same forwarding gap as max_payload_bytes above, for the DLQ retention cap.
    """
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_BROKER_DLQ_MAX_STREAM_LEN", "424242")
    configure(
        package="fakeapp",
        broker="redis-streams",
        broker_options={"dlq_max_stream_len": 111},
    )
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")
    assert broker._dlq_max_stream_len == 424242


@pytest.mark.parametrize(
    "env_var",
    [
        "MODULITH_STREAM_MAXLEN",
        "MODULITH_BROKER_DLQ_MAX_STREAM_LEN",
        "MODULITH_BROKER_MAX_STREAM_LEN",
    ],
)
@pytest.mark.parametrize("value", ["0", "-1", "abc"])
def test_register_hook_rejects_invalid_stream_cap_env(
    make_fake_app, monkeypatch, env_var: str, value: str
) -> None:
    """The supervisor copies ``MODULITH_BROKER_MAX_STREAM_LEN`` onto the workers'
    ``MODULITH_STREAM_MAXLEN``, so a bad value must stop the parent under its own
    name instead of crash-looping every worker under the alias."""
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv(env_var, value)
    configure(package="fakeapp", broker="redis-streams")

    with pytest.raises(ConfigurationError, match=rf"{env_var}.*positive integer"):
        _runtime.ensure_bootstrapped()


@pytest.mark.parametrize("option", ["max_stream_len", "dlq_max_stream_len"])
def test_register_hook_rejects_zero_stream_cap_in_broker_options(monkeypatch, option: str) -> None:
    """The broker validates the cap itself, so a Configuration built without
    ``load_configuration``'s checks still cannot slip a zero cap past it."""
    from modulith.config import Configuration
    from modulith.runtime import _runtime

    monkeypatch.delenv("MODULITH_STREAM_MAXLEN", raising=False)
    monkeypatch.delenv("MODULITH_BROKER_DLQ_MAX_STREAM_LEN", raising=False)
    monkeypatch.setattr(
        _runtime,
        "_config",
        Configuration(package="fakeapp", broker="redis-streams", broker_options={option: 0}),
    )

    with pytest.raises(ConfigurationError, match=rf"^{option} .*positive integer, got 0"):
        modulith_register_brokers(registry=BrokerRegistry())


def test_register_hook_rejects_non_numeric_max_payload_bytes_env(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", "abc")
    configure(package="fakeapp", broker="redis-streams")

    with pytest.raises(ConfigurationError, match="max_payload_bytes must be an integer"):
        _runtime.ensure_bootstrapped()


def test_consumer_factory_reads_the_retry_backoff_from_options_and_environment(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    from modulith import ConsumerSpec, configure
    from modulith.adapters.redis_broker import _make_redis_consumer
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS", "40")
    configure(
        package="fakeapp",
        broker="redis-streams",
        broker_options={"retry_backoff_base_seconds": 2.5, "retry_backoff_cap_seconds": 30},
    )
    _runtime.ensure_bootstrapped()
    registry = BrokerRegistry()
    registry.register("redis-streams", object())  # type: ignore[arg-type]

    consumer = _make_redis_consumer(
        ConsumerSpec(
            scheme="redis-streams",
            module_name="orders",
            group="modulith-orders",
            consumer_name="orders:1",
            targets=("t",),
            bus=object(),
            serializer=object(),
            broker_registry=registry,
        )
    )

    assert isinstance(consumer, BrokerConsumer)
    assert (consumer._retry_backoff_base_s, consumer._retry_backoff_cap_s) == (2.5, 40.0)


@pytest.mark.parametrize(
    ("env", "options", "expected"),
    [(" ", {}, 10), (" ", {"dispatch_concurrency": 4}, 4), ("7", {"dispatch_concurrency": 4}, 7)],
)
def test_consumer_factory_reads_dispatch_concurrency_from_options_and_environment(
    make_fake_app, monkeypatch, env: str, options: dict[str, Any], expected: int
) -> None:
    make_fake_app({"orders": ""})
    from modulith import ConsumerSpec, configure
    from modulith.adapters.redis_broker import _make_redis_consumer
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_BROKER_DISPATCH_CONCURRENCY", env)
    configure(package="fakeapp", broker="redis-streams", broker_options=options)
    _runtime.ensure_bootstrapped()
    registry = BrokerRegistry()
    registry.register("redis-streams", object())  # type: ignore[arg-type]

    consumer = _make_redis_consumer(
        ConsumerSpec(
            scheme="redis-streams",
            module_name="orders",
            group="modulith-orders",
            consumer_name="orders:1",
            targets=("t",),
            bus=object(),
            serializer=object(),
            broker_registry=registry,
        )
    )

    assert consumer._dispatch._dispatch_concurrency == expected


def test_register_hook_rejects_an_invalid_dispatch_concurrency_env(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_BROKER_DISPATCH_CONCURRENCY", "0")
    configure(package="fakeapp", broker="redis-streams")

    with pytest.raises(
        ConfigurationError, match=r"MODULITH_BROKER_DISPATCH_CONCURRENCY.*positive integer"
    ):
        _runtime.ensure_bootstrapped()


@pytest.mark.parametrize(
    "source", ["MODULITH_BROKER_URL", "REDIS_URL", "[tool.modulith.broker_options] url"]
)
@pytest.mark.parametrize(
    "url, misread",
    [
        ("localhost:6379", False),
        ("postgres//app:s3cret@h/d", False),
        # Refused when the configuration is read, before redis-py sees them.
        ("redis://app:s3cret@h:port/0", True),
        ("redis://app:s3cret#1@h/0", True),
        ("redis://app:s3cret@h/0?no_such_option=1", False),
    ],
)
def test_a_malformed_url_is_one_error_line_naming_its_setting_without_the_password(
    make_fake_app, monkeypatch, source: str, url: str, misread: bool
) -> None:
    from typer.testing import CliRunner

    from modulith import configure
    from modulith.cli import app

    make_fake_app({"orders": ""})
    monkeypatch.delenv("MODULITH_BROKER_URL", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)
    if source.endswith("_URL"):
        monkeypatch.setenv(source, url)
        configure(package="fakeapp", broker="redis-streams")
    else:
        configure(package="fakeapp", broker="redis-streams", broker_options={"url": url})

    result = CliRunner().invoke(app, ["info"])

    assert result.exit_code == 1, result.output
    if misread:
        setting = source if source.endswith("_URL") else "broker_options.url"
        expected = f"{setting} cannot be read as written"
    else:
        expected = f"{source} is not a valid Redis URL"
    assert expected in " ".join(result.output.split())
    assert "Traceback" not in result.output
    assert "s3cret" not in result.output


@pytest.mark.parametrize("url_set", [False, True])
async def test_a_worker_that_cannot_reach_the_default_url_names_the_unset_setting(
    make_fake_app, monkeypatch, url_set: bool
) -> None:
    from redis.exceptions import ConnectionError as RedisConnectionError

    from modulith import configure
    from modulith.runtime import _runtime

    make_fake_app({"orders": ""})
    monkeypatch.delenv("MODULITH_BROKER_URL", raising=False)
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379" if url_set else " ")
    configure(package="fakeapp", broker="redis-streams")
    _runtime.ensure_bootstrapped()
    broker = _runtime.broker_registry.get("redis-streams")

    async def refused(*args: Any, **kwargs: Any) -> None:
        raise RedisConnectionError("Error 111 connecting to localhost:6379.")

    monkeypatch.setattr(broker._client, "xgroup_create", refused)
    with pytest.raises(RedisConnectionError if url_set else ConfigurationError) as raised:
        await broker.ensure_group("t", "g")
    setting = "Set REDIS_URL or [tool.modulith.broker_options] url"
    assert (setting in str(raised.value)) is not url_set
    assert "Error 111 connecting to localhost:6379." in str(raised.value)


def test_register_hook_rejects_a_retry_backoff_base_above_its_cap(
    make_fake_app, monkeypatch
) -> None:
    """Only the workers' consumers use the backoff; the parent still stops on it."""
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS", "10")
    configure(package="fakeapp", broker="redis-streams")

    with pytest.raises(ConfigurationError, match="must not exceed"):
        _runtime.ensure_bootstrapped()


def test_register_hook_stream_caps_from_env_and_default(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.runtime import _runtime

    monkeypatch.delenv("MODULITH_BROKER_DLQ_MAX_STREAM_LEN", raising=False)
    monkeypatch.delenv("MODULITH_STREAM_MAXLEN", raising=False)
    configure(package="fakeapp", broker="redis-streams")
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")
    assert (broker._max_stream_len, broker._dlq_max_stream_len) == (10000, 100000)

    monkeypatch.setenv("MODULITH_STREAM_MAXLEN", "2500")
    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")
    assert (broker._max_stream_len, broker._dlq_max_stream_len) == (2500, 25000)


_MAXLEN_VARS = ("MODULITH_STREAM_MAXLEN", "MODULITH_BROKER_MAX_STREAM_LEN")


def _register_with_maxlen_env(
    monkeypatch: pytest.MonkeyPatch,
    maxlen: str | None,
    generic: str | None,
    option: int | None,
) -> RedisStreamsBroker:
    """Build the parent's broker through the registration hook from this env."""
    from modulith.config import Configuration
    from modulith.runtime import _runtime

    for name, value in zip(_MAXLEN_VARS, (maxlen, generic), strict=True):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    monkeypatch.delenv("MODULITH_BROKER_DLQ_MAX_STREAM_LEN", raising=False)
    options = {} if option is None else {"max_stream_len": option}
    monkeypatch.setattr(
        _runtime,
        "_config",
        Configuration(package="fakeapp", broker="redis-streams", broker_options=options),
    )
    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")
    assert isinstance(broker, RedisStreamsBroker)
    return broker


def test_register_hook_uses_broker_max_stream_len_env_as_the_stream_cap(monkeypatch) -> None:
    """Only ``MODULITH_BROKER_MAX_STREAM_LEN`` set: the workers get it as
    ``MODULITH_STREAM_MAXLEN`` from the supervisor, so the parent must trim at it too."""
    broker = _register_with_maxlen_env(monkeypatch, None, "3000", None)

    assert (broker._max_stream_len, broker._dlq_max_stream_len) == (3000, 30000)


@pytest.mark.parametrize(
    ("maxlen", "generic", "option", "expected"),
    [
        (None, None, None, 10000),
        (None, None, 500, 500),
        (None, "3000", None, 3000),
        (None, "3000", 500, 3000),
        (None, " ", 500, 500),
        ("2500", None, 500, 2500),
        ("2500", "3000", 500, 2500),
        ("2500", " ", None, 2500),
        (" ", None, 500, 500),
        (" ", "3000", 500, 500),
        (" ", "3000", None, 10000),
    ],
)
def test_register_hook_stream_cap_matches_what_the_worker_resolves(
    monkeypatch: pytest.MonkeyPatch,
    maxlen: str | None,
    generic: str | None,
    option: int | None,
    expected: int,
) -> None:
    """The parent and a worker started by the supervisor trim streams at the same
    length. The worker side runs the real ``_build_worker_env`` and the same hook."""
    from modulith.supervisor import WorkerSpec, _build_worker_env

    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")
    parent = _register_with_maxlen_env(monkeypatch, maxlen, generic, option)

    worker_env = _build_worker_env(WorkerSpec(module_name="orders", package="fakeapp", port=9000))
    worker = _register_with_maxlen_env(
        monkeypatch, worker_env.get(_MAXLEN_VARS[0]), worker_env.get(_MAXLEN_VARS[1]), option
    )

    assert parent._max_stream_len == expected
    assert worker._max_stream_len == expected


def _redis_target(broker: RedisStreamsBroker) -> tuple[object, object, object, str]:
    kwargs = broker._client.connection_pool.connection_kwargs
    return kwargs.get("host"), kwargs.get("port"), kwargs.get("db"), broker._stream_prefix


@pytest.mark.parametrize(
    ("specific", "generic", "value"),
    [
        ("REDIS_URL", "MODULITH_BROKER_URL", "redis://cache.example:6380/2"),
        ("MODULITH_STREAM_PREFIX", "MODULITH_BROKER_STREAM_PREFIX", "shop"),
    ],
)
def test_register_hook_reads_the_generic_env_the_supervisor_gives_workers(
    monkeypatch: pytest.MonkeyPatch, specific: str, generic: str, value: str
) -> None:
    """Only the generic ``MODULITH_BROKER_*`` name set: the supervisor copies it
    onto each worker's specific variable, so the parent must connect to the
    same Redis and use the same stream prefix."""
    from modulith.config import Configuration
    from modulith.runtime import _runtime
    from modulith.supervisor import WorkerSpec, _build_worker_env

    def registered() -> RedisStreamsBroker:
        registry = BrokerRegistry()
        modulith_register_brokers(registry=registry)
        broker = registry.get("redis-streams")
        assert isinstance(broker, RedisStreamsBroker)
        return broker

    for name in ("REDIS_URL", "MODULITH_BROKER_URL", "MODULITH_STREAM_PREFIX"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("MODULITH_BROKER_STREAM_PREFIX", raising=False)
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")
    monkeypatch.setenv(generic, value)
    monkeypatch.setattr(
        _runtime,
        "_config",
        Configuration(package="fakeapp", broker="redis-streams", broker_options={}),
    )
    parent = registered()

    worker_env = _build_worker_env(WorkerSpec(module_name="orders", package="fakeapp", port=9000))
    monkeypatch.setenv(specific, worker_env[specific])
    worker = registered()

    assert worker_env[specific] == value
    assert _redis_target(parent) == _redis_target(worker)


@pytest.mark.parametrize(
    "env_var",
    [
        "REDIS_URL",
        "MODULITH_STREAM_PREFIX",
        "MODULITH_STREAM_MAXLEN",
        "MODULITH_BROKER_DLQ_MAX_STREAM_LEN",
        "MODULITH_BROKER_MAX_STREAM_LEN",
    ],
)
def test_register_hook_whitespace_only_env_counts_as_unset(
    monkeypatch: pytest.MonkeyPatch, fake: FakeRedis, env_var: str
) -> None:
    """A templated ``MODULITH_X=" "`` must fall through to ``broker_options``,
    as an empty or missing variable does, instead of raising or shadowing it."""
    from redis.asyncio import Redis

    from modulith.config import Configuration
    from modulith.runtime import _runtime

    for name in (
        "REDIS_URL",
        "MODULITH_STREAM_PREFIX",
        "MODULITH_STREAM_MAXLEN",
        "MODULITH_BROKER_DLQ_MAX_STREAM_LEN",
        "MODULITH_BROKER_MAX_STREAM_LEN",
        "MODULITH_BROKER_MAX_PAYLOAD_BYTES",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(env_var, "  \t ")
    options = {
        "url": "redis://from-options:6380",
        "stream_prefix": "from-options",
        "max_stream_len": 500,
        "dlq_max_stream_len": 7000,
    }
    monkeypatch.setattr(
        _runtime,
        "_config",
        Configuration(package="fakeapp", broker="redis-streams", broker_options=options),
    )
    servers: list[tuple[str, int]] = []

    def from_pool(pool: Any) -> FakeRedis:
        servers.append((pool.connection_kwargs["host"], pool.connection_kwargs["port"]))
        return fake

    monkeypatch.setattr(Redis, "from_pool", from_pool)

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    broker = registry.get("redis-streams")

    assert set(servers) == {("from-options", 6380)}
    assert (broker._stream_prefix, broker._max_stream_len, broker._dlq_max_stream_len) == (
        "from-options",
        500,
        7000,
    )


# ---------------------------------------------------------------------------
# Integration (real Redis) — see the redis_url/redis_client fixtures (conftest)
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_integration_publish_and_consume_roundtrip(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = RedisStreamsBroker(
        url=redis_url, stream_prefix=redis_key_prefix, consumer_group="itest"
    )
    stream = "roundtrip"
    try:
        await broker.ensure_group(stream)
        await broker.publish(stream, b'{"hello": "world"}', headers={"k": "v"})

        messages = await broker.read(stream, consumer="c1", count=10, block_ms=1000)
        # XREADGROUP returns [(stream, [(id, {field: value}, ...)])]
        assert messages
        _stream_name, entries = messages[0]
        msg_id, fields = entries[0]
        assert fields[b"data"] == b'{"hello": "world"}'
        assert fields[b"h:k"] == b"v"
        await broker.ack(stream, msg_id.decode() if isinstance(msg_id, bytes) else msg_id)
    finally:
        await broker.close()


@event
@externalized(target="redis-streams: orders.placed")
@dataclass(frozen=True)
class PaddedTargetOrder:
    order_id: str


@pytest.mark.integration
async def test_integration_whitespace_padded_target_reaches_the_consumer(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix)
    registry = BrokerRegistry()
    registry.register("redis-streams", broker)
    delivered: list[PaddedTargetOrder] = []

    async def on_order(item: PaddedTargetOrder) -> None:
        delivered.append(item)

    bus = InMemoryEventBus()
    bus.register(PaddedTargetOrder, on_order)
    cfg = SimpleNamespace(
        broker="redis-streams", subscription_source="listener", package=None, subscriptions={}
    )
    serializer = JsonEventSerializer(allowed_event_types=[PaddedTargetOrder])
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=consumer_targets(bus, cfg, "inventory"),
        poll_block_ms=100,
    )
    await consumer.start()
    try:
        await registry.publish(
            "redis-streams: orders.placed",
            serializer.serialize(PaddedTargetOrder("o-1")),
            {"event_type": f"{__name__}.PaddedTargetOrder"},
        )
        deadline = asyncio.get_running_loop().time() + 60.0
        while not delivered and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.02)
        assert delivered == [PaddedTargetOrder("o-1")]
    finally:
        await consumer.stop()
        await broker.close()


async def test_client_gets_socket_timeout_above_block_time_and_keepalive() -> None:
    broker = RedisStreamsBroker(url="redis://localhost:6379", poll_block_ms=2000)
    try:
        kwargs = broker._client.connection_pool.connection_kwargs
        assert kwargs["socket_timeout"] == 7.0
        assert kwargs["socket_keepalive"] is True
    finally:
        await broker.close()


async def test_socket_options_in_the_url_win_over_defaults() -> None:
    broker = RedisStreamsBroker(
        url="redis://localhost:6379?socket_timeout=30&socket_keepalive=false",
        poll_block_ms=2000,
    )
    try:
        kwargs = broker._client.connection_pool.connection_kwargs
        assert kwargs["socket_timeout"] == 30.0
        assert kwargs["socket_keepalive"] is False
    finally:
        await broker.close()


async def test_a_refused_connection_fails_instead_of_holding_the_pool() -> None:
    from redis.exceptions import ConnectionError as RedisConnectionError

    with socket.socket() as not_listening:
        not_listening.bind(("127.0.0.1", 0))
        broker = RedisStreamsBroker(url=f"redis://127.0.0.1:{not_listening.getsockname()[1]}")
        try:
            async with asyncio.timeout(15):
                with pytest.raises(RedisConnectionError, match="connecting to"):
                    await broker.publish("orders.Placed", b"{}")
        finally:
            await broker.close()


@event
@dataclass(frozen=True)
class TrimmedPending:
    n: int


@pytest.fixture(scope="module")
def redis_6_2_url():
    """A throwaway ``redis:6.2`` container: XAUTOCLAIM answers a nil row there, not Redis 7's deleted-ids list."""
    try:
        from testcontainers.community.redis import RedisContainer
    except ImportError:
        try:
            from testcontainers.redis import RedisContainer
        except ImportError:
            pytest.skip("testcontainers not installed")
    try:
        import docker

        docker.from_env().ping()
    except Exception:
        pytest.skip("Docker unavailable")
    with RedisContainer("redis:6.2-alpine") as container:
        yield f"redis://{container.get_container_host_ip()}:{container.get_exposed_port(6379)}"


@pytest.mark.integration
async def test_integration_redis_6_2_trimmed_pending_entries_are_acked_and_reported(
    redis_6_2_url, caplog
) -> None:
    """Redis 6.2 keeps a trimmed pending entry in the pending list forever and
    hands XAUTOCLAIM a nil row for it. The consumer must XACK the entry and log
    it at ERROR, exactly as it does for Redis 7's deleted-ids element."""
    from uuid import uuid4

    prefix = f"modupy.test.{uuid4().hex}"
    broker = RedisStreamsBroker(url=redis_6_2_url, stream_prefix=prefix, consumer_group="g")
    received: list[int] = []

    async def handler(evt: TrimmedPending) -> None:
        received.append(evt.n)

    bus = InMemoryEventBus()
    bus.register(TrimmedPending, handler)
    serializer = JsonEventSerializer(allowed_event_types=[TrimmedPending])
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="c1",
        group="g",
        targets=["t"],
        poll_block_ms=100,
        reclaim_min_idle_ms=1,
    )
    stream = f"{prefix}.t"
    try:
        await broker.ensure_group("t")
        for n in range(3):
            await broker.publish(
                "t",
                serializer.serialize(TrimmedPending(n)),
                {"event_type": f"{__name__}.TrimmedPending"},
            )
        read = await broker.read("t", consumer="crashed-peer", count=10, block_ms=100)
        ids = [mid for _stream, entries in read for mid, _fields in entries]
        await broker._client.xdel(stream, ids[0], ids[1])
        await asyncio.sleep(0.1)  # past reclaim_min_idle_ms plus the 50 ms failure backoff

        with caplog.at_level("INFO", logger="modulith.consumer"):
            await reclaim(consumer, "t")

        assert (await broker._client.xpending(stream, "g"))["pending"] == 0
        assert received == [2]
        errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
        assert len(errors) == 1
        assert "permanently lost" in errors[0]
        assert all(mid.decode() in errors[0] for mid in ids[:2])
    finally:
        await broker._client.delete(stream)
        await broker.close()


@pytest.mark.integration
async def test_integration_renew_claim_keeps_ownership_and_the_delivery_count(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, consumer_group="g")
    stream = f"{redis_key_prefix}.t"
    try:
        await broker.ensure_group("t")
        await broker.publish("t", b"m1")
        [(_s, [(raw_id, _f)])] = await broker.read("t", consumer="a", count=10, block_ms=1000)
        mid = raw_id.decode()
        await asyncio.sleep(0.3)

        assert await broker.renew_claim("t", mid, consumer="b") is False
        [entry] = await redis_client.xpending_range(stream, "g", min=mid, max=mid, count=1)
        assert (entry["consumer"], entry["times_delivered"]) == (b"a", 0)
        assert entry["time_since_delivered"] >= 300  # a refused renewal left the clock alone

        # The first renewal marks the entry started; a later one spends nothing.
        for _ in range(2):
            assert await broker.renew_claim("t", mid, consumer="a") is True
            [entry] = await redis_client.xpending_range(stream, "g", min=mid, max=mid, count=1)
            assert (entry["consumer"], entry["times_delivered"]) == (b"a", 1)
            assert entry["time_since_delivered"] < 200

        await broker.ack("t", mid)
        assert await broker.renew_claim("t", mid, consumer="a") is False
    finally:
        await redis_client.delete(stream)
        await broker.close()


@pytest.mark.integration
async def test_integration_a_reclaim_charges_only_the_entries_their_consumer_started(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, consumer_group="g")
    stream = f"{redis_key_prefix}.t"

    async def counts() -> list[int]:
        pending = await redis_client.xpending_range(stream, "g", min="-", max="+", count=10)
        return [entry["times_delivered"] for entry in pending]

    try:
        await broker.ensure_group("t")
        for n in range(3):
            await broker.publish("t", f"m{n}".encode())
        [(_s, entries)] = await broker.read("t", consumer="a", count=10, block_ms=1000)
        ids = [raw_id.decode() for raw_id, _f in entries]
        assert await counts() == [0, 0, 0]

        assert await broker.renew_claim("t", ids[1], consumer="a") is True
        assert await broker.renew_claim("t", ids[0], consumer="a") is True
        assert await counts() == [1, 1, 0]

        # "a" dies running ids[1]; a peer's reclaim hands ids[2] over as its first delivery.
        for mid in ids:
            await broker.claim_pending("t", mid, consumer="b", min_idle_ms=0)
        assert await counts() == [2, 2, 1]
    finally:
        await redis_client.delete(stream)
        await broker.close()


@pytest.mark.integration
async def test_integration_replicas_do_not_double_dispatch_while_one_works_a_batch(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Replica A works five messages at 0.2 s each (reclaim threshold 0.5 s)
    while replica B reclaims every 50 ms. Entries wait behind A's earlier ones
    for longer than the threshold, so B takes some; each listener must still
    run once."""
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, consumer_group="g")
    stream = f"{redis_key_prefix}.t"
    serializer = JsonEventSerializer(allowed_event_types=[ReplicaWork])
    calls: list[tuple[str, int]] = []

    async def on_a(evt: ReplicaWork) -> None:
        calls.append(("a", evt.n))
        await asyncio.sleep(0.2)

    async def on_b(evt: ReplicaWork) -> None:
        calls.append(("b", evt.n))

    replica_a = _replica(broker, "a", on_a, serializer, 500)
    replica_b = _replica(broker, "b", on_b, serializer, 500)

    async def reclaim_forever() -> None:
        while True:
            await reclaim(replica_b, "t")
            await asyncio.sleep(0.05)

    try:
        await broker.ensure_group("t")
        await _publish_work(broker, serializer, 5)
        peer = asyncio.create_task(reclaim_forever())
        try:
            await handle(
                replica_a, "t", await broker.read("t", consumer="a", count=10, block_ms=1000)
            )
            await asyncio.sleep(0.2)
        finally:
            peer.cancel()
            await asyncio.gather(peer, return_exceptions=True)

        assert sorted(n for _who, n in calls) == [1, 2, 3, 4, 5]
        assert (await redis_client.xpending(stream, "g"))["pending"] == 0
    finally:
        await redis_client.delete(stream)
        await broker.close()


@pytest.mark.integration
async def test_integration_a_large_max_stream_len_still_dead_letters(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """The derived dead-letter cap (max_stream_len * 10 = 10**19) is past Redis's
    int64 range; the clamped cap must reach XADD MAXLEN ~ without an error."""
    broker = RedisStreamsBroker(
        url=redis_url,
        stream_prefix=redis_key_prefix,
        consumer_group="itest",
        max_stream_len=10**18,
    )
    stream = "bigcap"
    try:
        await broker.ensure_group(stream)
        await broker.publish(stream, b'{"n": 1}')
        [(_name, entries)] = await broker.read(stream, consumer="c1", count=1, block_ms=1000)
        msg_id, fields = entries[0]
        msg_id = msg_id.decode() if isinstance(msg_id, bytes) else msg_id

        await broker.dead_letter(stream, msg_id, fields)

        dead = await redis_client.xrange(f"{redis_key_prefix}.{stream}.dead")
        assert [f[b"data"] for _id, f in dead] == [b'{"n": 1}']
        pending = await redis_client.xpending(f"{redis_key_prefix}.{stream}", "itest")
        assert pending["pending"] == 0
    finally:
        await broker.close()


@event
@dataclass(frozen=True)
class Backlogged:
    n: int


@pytest.mark.integration
@pytest.mark.parametrize("group_existed", [True, False])
async def test_integration_events_trimmed_before_the_module_read_them_are_reported(
    redis_url, redis_key_prefix, caplog, group_existed: bool
) -> None:
    """1000 events for a stream capped near 100 while the module is down. What a
    module's first start finds already gone was never meant for it."""
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, max_stream_len=100)
    target = f"{__name__}.Backlogged"
    serializer = JsonEventSerializer(allowed_event_types=[Backlogged])
    received: list[int] = []

    async def handler(evt: Backlogged) -> None:
        received.append(evt.n)

    bus = InMemoryEventBus()
    bus.register(Backlogged, handler)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="c1",
        group="g",
        targets=[target],
        poll_block_ms=50,
    )
    try:
        if group_existed:
            await broker.ensure_group(target, "g")
        for n in range(1000):
            await broker.publish(
                target, serializer.serialize(Backlogged(n)), {"event_type": target}
            )
        with caplog.at_level("ERROR"):
            await consumer.start()
            async with asyncio.timeout(20):
                while 999 not in received:
                    await asyncio.sleep(0.02)
            await consumer.stop()

        errors = [r.getMessage() for r in caplog.records]
        if not group_existed:
            assert errors == []
            return
        [error] = errors
        lost = re.match(r"at least (\d+) event\(s\) on \S+ were trimmed from the stream", error)
        assert lost is not None, error
        assert int(lost[1]) + len(received) == 1000
        assert "permanently lost" in error and "max_stream_len=100" in error
    finally:
        await broker.close()


@pytest.mark.integration
async def test_integration_a_burst_larger_than_the_connection_pool_waits(
    redis_url, redis_client, redis_key_prefix
) -> None:
    # poll_block_ms sets the socket timeout too: a busy machine can need longer than
    # the default 6 s to open 100 connections at once.
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, poll_block_ms=60_000)
    try:
        await asyncio.gather(*(broker.publish("burst", b"{}") for _ in range(150)))
        assert await redis_client.xlen(f"{redis_key_prefix}.burst") == 150
    finally:
        await broker.close()


async def _dead_letter_one(broker: RedisStreamsBroker, target: str) -> None:
    await broker.ensure_group(target)
    await broker.publish(target, b"{}", {"event_type": target})
    [(_stream, [(message_id, fields)])] = await broker.read(target, consumer="c1", block_ms=1000)
    await broker.dead_letter(target, message_id.decode(), fields)


@pytest.mark.integration
async def test_integration_a_prefix_extending_another_keeps_its_dead_letters(
    redis_url, redis_client, redis_key_prefix
) -> None:
    shop, staging = (
        RedisStreamsBroker(url=redis_url, stream_prefix=prefix, consumer_group="g")
        for prefix in (redis_key_prefix, f"{redis_key_prefix}.staging")
    )
    try:
        await _dead_letter_one(staging, "orders.Placed")
        assert await shop.list_dead_letters() == []
        assert await shop.retry_dead_letters() == 0
        assert [dead.target for dead in await staging.list_dead_letters()] == ["orders.Placed"]

        await _dead_letter_one(shop, "orders.Placed")
        assert [dead.target for dead in await shop.list_dead_letters()] == ["orders.Placed"]
        assert await shop.retry_dead_letters() == 1
        assert await staging.retry_dead_letters() == 1
        # The resubmitted entry is the one first published, without the bookkeeping fields.
        [_first, (_id, again)] = await redis_client.xrange(f"{redis_key_prefix}.orders.Placed")
        assert again == {b"data": b"{}", b"h:event_type": b"orders.Placed"}
    finally:
        await shop.close()
        await staging.close()


@pytest.mark.integration
async def test_integration_a_dead_letter_without_a_recorded_prefix_is_still_retried(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Dead letters written before the prefix was recorded."""
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, consumer_group="g")
    try:
        await broker.ensure_group("orders.Placed")
        await redis_client.xadd(
            f"{redis_key_prefix}.orders.Placed.dead",
            {"data": "{}", "h:source_message_id": "1-0", "h:source_group": "g"},
        )
        assert [dead.target for dead in await broker.list_dead_letters()] == ["orders.Placed"]
        assert await broker.retry_dead_letters() == 1
    finally:
        await broker.close()


async def test_close_clients_falls_back_to_drop_when_loop_closes_concurrently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from typing import cast

    from modulith.adapters import redis_broker

    class _ClosingLoop:
        def is_running(self) -> bool:
            return True

    dropped: list[object] = []

    def fake_drop(client: object) -> None:
        dropped.append(client)

    def fail_threadsafe(coro: Any, loop: Any) -> Any:
        raise RuntimeError("Event loop is closed")

    monkeypatch.setattr(redis_broker, "_drop_connections", fake_drop)
    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", fail_threadsafe)
    c1, c2 = object(), object()
    await redis_broker._close_clients(cast(Any, _ClosingLoop()), (c1, c2))
    assert dropped == [c1, c2]
