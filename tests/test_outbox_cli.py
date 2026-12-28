"""The ``modulith outbox`` commands of an application on disk, against a real outbox database."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine
from typer.testing import CliRunner, Result

from modulith._claims import BROKER_ROUTE_LISTENER_PREFIX
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.cli import app
from modulith.runtime import _runtime
from modulith.types import EventPublication

from conftest import replace_current_event_loop

APP = {
    "contracts/__init__.py": "",
    "contracts/events.py": """
from dataclasses import dataclass

from modulith import event


@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str


@event
@dataclass(frozen=True)
class OrderCancelled:
    order_id: str
""",
    "payments/__init__.py": """
import os

from modulith import listener

from shop.contracts.events import OrderCancelled, OrderPlaced


@listener
async def charge(event: OrderPlaced) -> None:
    if event.order_id in os.environ.get("DECLINED", "").split():
        raise RuntimeError("card declined\\nby the bank")


@listener
async def refund(event: OrderCancelled) -> None: ...
""",
    "email/__init__.py": """
from modulith import listener

from shop.contracts.events import OrderPlaced


@listener
async def confirm(event: OrderPlaced) -> None: ...
""",
}


def _forget_application() -> None:
    outbox._reset_for_testing()
    _runtime._reset_for_testing()
    for name in [n for n in sys.modules if n.partition(".")[0] == "shop"]:
        del sys.modules[name]


@dataclass
class Shop:
    """An application on disk with its outbox database, driven through the CLI."""

    root: Path
    url: str

    def run(self, *args: str, **env: str) -> Result:
        """Run ``modulith *args`` as a fresh process would: nothing imported or bootstrapped."""
        _forget_application()
        with pytest.MonkeyPatch.context() as patch:
            patch.chdir(self.root)
            patch.syspath_prepend(str(self.root))
            for name in [n for n in os.environ if n.startswith("MODULITH_")]:
                patch.delenv(name)
            for name, value in {"MODULITH_OUTBOX_URL": self.url, **env}.items():
                patch.setenv(name, value)
            return CliRunner().invoke(app, args)

    def outbox(self, *args: str, **env: str) -> Result:
        return self.run("outbox", *args, **env)

    def with_store(
        self,
        use: Callable[[PostgresPublicationStore], Awaitable[Any]],
        *,
        dead_letter_after_attempts: int = 10,
    ) -> Any:
        async def go() -> Any:
            engine = create_async_engine(self.url)
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            store = PostgresPublicationStore(
                engine=engine, dead_letter_after_attempts=dead_letter_after_attempts
            )
            try:
                return await use(store)
            finally:
                await store.dispose()
                await engine.dispose()

        return asyncio.run(go())

    def seed(
        self,
        order_id: str,
        *,
        listener: str = "payments.charge",
        event: str = "OrderPlaced",
        dead_letter_after_attempts: int = 10,
        **fields: Any,
    ) -> UUID:
        """Store one publication; it is dead-lettered after 10 attempts by default."""
        publication = EventPublication(
            **{
                "id": uuid4(),
                "payload": json.dumps({"order_id": order_id}).encode(),
                "event_type": f"shop.contracts.events.{event}",
                "listener": f"shop.{listener}",
                "published_at": datetime.now(UTC),
                **fields,
            }
        )
        self.with_store(
            lambda store: store.save(publication),
            dead_letter_after_attempts=dead_letter_after_attempts,
        )
        return publication.id

    def dead(self, order_id: str, **fields: Any) -> UUID:
        return self.seed(order_id, attempt_count=10, last_error="KeyError: 'zone'", **fields)

    def row(self, publication_id: UUID) -> EventPublicationRow:
        async def read(store: PostgresPublicationStore) -> EventPublicationRow:
            async with store._open_session() as session:
                stmt = select(EventPublicationRow).where(EventPublicationRow.id == publication_id)
                return (await session.execute(stmt)).scalar_one()

        row: EventPublicationRow = self.with_store(read)
        return row


@pytest.fixture
def shop(tmp_path: Path) -> Iterator[Shop]:
    root = tmp_path / "project"
    for name, source in {"__init__.py": "", **APP}.items():
        file = root / "shop" / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(source)
    (root / "pyproject.toml").write_text(
        '[project]\nname = "shop"\n\n[tool.modulith]\noutbox = "postgres"\n'
    )
    yield Shop(root, f"sqlite+aiosqlite:///{tmp_path / 'shop.db'}")
    _forget_application()
    replace_current_event_loop()


# ---------------------------------------------------------------------------
# retry and dead-letter --retry-all
# ---------------------------------------------------------------------------


def test_retry_says_delivered_once_the_listener_ran(shop: Shop) -> None:
    publication = shop.dead("o-1")

    result = shop.outbox("retry", str(publication))

    assert result.exit_code == 0, result.stderr
    assert result.stdout.splitlines()[-1] == f"delivered publication {publication}"
    assert shop.row(publication).completed_at is not None


def test_retry_reports_a_listener_that_failed_again(shop: Shop) -> None:
    publication = shop.dead("o-1")

    result = shop.outbox("retry", str(publication), DECLINED="o-1")

    assert result.exit_code == 1
    assert "delivered" not in result.stdout
    (error,) = [line for line in result.stderr.splitlines() if line.startswith("error: ")]
    assert f"publication {publication} failed again" in error
    assert "RuntimeError: card declined\\nby the bank" in error
    row = shop.row(publication)
    assert (row.attempt_count, row.completed_at, row.is_dead_lettered) == (1, None, False)


def test_retry_of_an_unknown_id_says_so_once(shop: Shop, caplog: pytest.LogCaptureFixture) -> None:
    shop.seed("o-1")
    unknown = str(uuid4())

    result = shop.outbox("retry", unknown)

    assert result.exit_code == 1
    assert (result.stderr + caplog.text).count(unknown) == 1


def test_retry_reaches_an_event_that_died_under_a_lower_attempt_limit(shop: Shop) -> None:
    publication = shop.seed("o-1", attempt_count=3, last_error="boom", dead_letter_after_attempts=3)
    assert shop.row(publication).is_dead_lettered

    result = shop.outbox("retry", str(publication))

    assert result.exit_code == 0, result.stderr
    assert shop.row(publication).completed_at is not None


def test_retry_all_reports_each_event_and_fails_when_one_failed_again(shop: Shop) -> None:
    good, bad = shop.dead("o-1"), shop.dead("o-2")

    result = shop.outbox("dead-letter", "--retry-all", DECLINED="o-2")

    assert result.exit_code == 1
    lines = {line.split()[0]: line for line in result.stdout.splitlines()}
    assert lines[str(good)].endswith("listener=shop.payments.charge  delivered")
    assert lines[str(bad)].endswith("failed again: RuntimeError: card declined\\nby the bank")
    assert "resubmitted 2 dead-lettered publication(s)" in result.stdout.splitlines()
    assert "error: 1 of 2 failed again" in result.stderr
    assert shop.row(good).completed_at is not None
    assert shop.row(bad).attempt_count == 1


def test_retry_all_exits_0_when_every_event_was_delivered(shop: Shop) -> None:
    shop.dead("o-1")

    result = shop.outbox("dead-letter", "--retry-all")

    assert result.exit_code == 0, result.stderr
    assert "resubmitted 1 dead-lettered publication(s)" in result.stdout.splitlines()
    assert "error:" not in result.stderr


def test_retry_all_says_when_another_process_was_faster(shop: Shop) -> None:
    now = datetime.now(UTC)
    first = shop.dead("o-1", published_at=now - timedelta(minutes=1))
    second = shop.dead("o-2", published_at=now)
    (shop.root / "shop/payments/__init__.py").write_text(f"""
from uuid import UUID

from modulith import listener
from modulith.builtin import outbox

from shop.contracts.events import OrderPlaced


@listener
async def charge(event: OrderPlaced) -> None:
    if event.order_id == "o-1":
        await outbox.force_retry(UUID("{second}"))
""")

    result = shop.outbox("dead-letter", "--retry-all")

    assert result.exit_code == 0, result.stderr
    lines = {line.split()[0]: line for line in result.stdout.splitlines()}
    assert lines[str(first)].endswith("  delivered")
    assert lines[str(second)].endswith("not attempted: another process has already retried it")
    assert "resubmitted 1 dead-lettered publication(s)" in result.stdout.splitlines()


@pytest.mark.parametrize(
    ("options", "delivered"),
    [
        (["--listener", "payments"], {"charge", "refund"}),
        (["--listener", "payments.charge"], {"charge"}),
        (["--listener", "shop.email.confirm"], {"confirm"}),
        (["--event", "OrderPlaced"], {"charge", "confirm"}),
        (["--event", "OrderPlaced", "--listener", "payments"], {"charge"}),
        (["--event", "Order"], set()),
    ],
)
def test_retry_all_touches_only_the_named_events_and_listeners(
    shop: Shop, options: list[str], delivered: set[str]
) -> None:
    dead = {
        "charge": shop.dead("o-1"),
        "refund": shop.dead("o-1", listener="payments.refund", event="OrderCancelled"),
        "confirm": shop.dead("o-1", listener="email.confirm"),
    }

    listed = shop.outbox("dead-letter", *options)
    result = shop.outbox("dead-letter", "--retry-all", *options)

    assert result.exit_code == 0, result.stderr
    assert {name for name, id_ in dead.items() if str(id_) in listed.stdout} == delivered
    assert {name for name, id_ in dead.items() if shop.row(id_).completed_at} == delivered
    if not delivered:
        assert listed.stdout == "no matching dead-lettered publications\n"


def test_a_filter_that_matches_nothing_says_what_is_dead_lettered(shop: Shop) -> None:
    """``resubmitted 0`` after a misspelled name read as "nothing left to do"."""
    shop.seed("o-0", completed_at=datetime.now(UTC))
    none_dead = shop.outbox("dead-letter", "--retry-all", "--event", "OrderPlacd")
    for number in range(2):
        shop.dead(f"o-{number}")
    shop.dead("o-1", listener="payments.refund", event="OrderCancelled")
    retried = shop.outbox("dead-letter", "--retry-all", "--event", "OrderPlacd")
    listed = shop.outbox("dead-letter", "--listener", "paymnts", "--event", "OrderPlaced")
    as_json = shop.outbox("dead-letter", "--retry-all", "--json", "--listener", "paymnts")

    there = (
        "Dead-lettered: shop.contracts.events.OrderPlaced for shop.payments.charge (2), "
        "shop.contracts.events.OrderCancelled for shop.payments.refund (1)\n"
    )
    assert "nothing matches --event OrderPlacd. No publication is dead-lettered\n" in (
        none_dead.stderr
    )
    assert f"nothing matches --event OrderPlacd. {there}" in retried.stderr
    assert f"nothing matches --event OrderPlaced --listener paymnts. {there}" in listed.stderr
    assert f"nothing matches --listener paymnts. {there}" in as_json.stderr
    assert json.loads(as_json.stdout) == {"publications": []}
    assert {r.exit_code for r in (none_dead, retried, listed, as_json)} == {0}


def test_commands_that_change_the_outbox_name_its_database(shop: Shop) -> None:
    publication = shop.dead("o-1")
    database = f"outbox database: {shop.url.replace('+aiosqlite', '')}"

    for command in (
        ["retry", str(publication)],
        ["dead-letter", "--retry-all"],
        ["purge", "--older-than", "0s", "--dry-run"],
        ["purge", "--older-than", "0s"],
    ):
        result = shop.outbox(*command)
        assert result.stdout.splitlines()[0] == database, command


def test_purge_dry_run_counts_and_deletes_nothing(shop: Shop) -> None:
    long_ago = datetime.now(UTC) - timedelta(days=90)
    publication = shop.seed("o-1", published_at=long_ago, completed_at=long_ago)
    shop.seed("o-2", completed_at=datetime.now(UTC))

    preview = shop.outbox("purge", "--dry-run")

    assert preview.exit_code == 0, preview.stderr
    assert preview.stdout.splitlines()[-1] == (
        "would purge 1 completed publication(s) older than 30d; nothing was deleted"
    )
    assert shop.row(publication).completed_at is not None
    purged = shop.outbox("purge")
    assert purged.stdout.splitlines()[-1] == "purged 1 completed publication(s) older than 30d"


# ---------------------------------------------------------------------------
# Lists and --json
# ---------------------------------------------------------------------------


def test_a_list_row_is_one_line_whatever_the_error_holds(shop: Shop) -> None:
    error = "ValidationError: 2 errors\n  field required\r\n\x1b[31mred\u2028end"
    failing = shop.seed("o-1", attempt_count=1, last_error=error)
    dead = shop.seed("o-2", attempt_count=10, last_error=error)

    for command, publication in ((["failing"], failing), (["dead-letter"], dead)):
        lines = shop.outbox(*command).stdout.splitlines()
        assert len(lines) == 2, lines
        assert str(publication) in lines[1]
        assert (
            r"last_error=ValidationError: 2 errors\n  field required\r\n\x1b[31mred\u2028end"
        ) in lines[1]


def _document(result: Result) -> Any:
    return json.loads(result.stdout)


def test_json_status_is_one_object_of_counts(shop: Shop) -> None:
    shop.dead("o-1")
    shop.seed("o-2", attempt_count=1)

    result = shop.outbox("status", "--json")

    assert result.exit_code == 0, result.stderr
    assert _document(result) == {
        "incomplete": 1,
        "completed": 0,
        "dead_lettered": 1,
        "no_listener": {},
    }


def test_json_lists_hold_one_object_per_publication(shop: Shop) -> None:
    published = datetime(2026, 1, 1, 12, tzinfo=UTC)
    failing = shop.seed(
        "o-1",
        attempt_count=2,
        last_error="a\nb",
        published_at=published,
        last_attempt_at=published,
    )
    dead = shop.dead("o-2")

    (row,) = _document(shop.outbox("failing", "--json"))["publications"]
    (dead_row,) = _document(shop.outbox("dead-letter", "--list", "--json"))["publications"]

    assert row == {
        "id": str(failing),
        "event_type": "shop.contracts.events.OrderPlaced",
        "listener": "shop.payments.charge",
        "state": "failing",
        "attempt_count": 2,
        "last_error": "a\nb",
        "published_at": "2026-01-01T12:00:00+00:00",
        "last_attempt_at": "2026-01-01T12:00:00+00:00",
        "next_retry_at": "2026-01-01T12:00:02+00:00",
        "completed_at": None,
    }
    assert (dead_row["id"], dead_row["state"], dead_row["next_retry_at"]) == (
        str(dead),
        "dead-lettered",
        None,
    )


def test_json_of_an_empty_list_is_an_empty_list(shop: Shop) -> None:
    shop.with_store(lambda store: store.count_open())

    for command in ("failing", "dead-letter"):
        assert _document(shop.outbox(command, "--json")) == {"publications": []}


def test_json_retry_all_gives_each_publication_its_outcome(shop: Shop) -> None:
    good, bad = shop.dead("o-1"), shop.dead("o-2")

    result = shop.outbox("dead-letter", "--retry-all", "--json", DECLINED="o-2")

    assert result.exit_code == 1
    assert {p["id"]: (p["outcome"], p["state"]) for p in _document(result)["publications"]} == {
        str(good): ("delivered", "delivered"),
        str(bad): ("failed", "failing"),
    }
    assert "outbox database: " in result.stderr


# ---------------------------------------------------------------------------
# log
# ---------------------------------------------------------------------------


def test_log_follows_one_order_through_every_listener(shop: Shop) -> None:
    now = datetime.now(UTC)
    minute = timedelta(minutes=1)
    placed = now - 3 * minute
    shop.seed("o-1", completed_at=placed + timedelta(seconds=1.5), published_at=placed)
    failing = shop.seed(
        "o-1",
        listener="email.confirm",
        attempt_count=2,
        last_error="down\nagain",
        published_at=placed,
    )
    dead = shop.dead("o-1", event="OrderCancelled", published_at=now - 2 * minute)
    pending = shop.seed("o-1", listener="payments.refund", published_at=now - minute)
    shop.seed("o-2")

    result = shop.outbox("log", "o-1")

    assert result.exit_code == 0, result.output
    *rows, counts, hint = result.stdout.splitlines()
    assert {row.split("  ")[0] for row in rows[:2]} == {placed.isoformat(timespec="seconds")}
    text = {row.split("  ", 2)[2] for row in rows}
    assert text == {
        "OrderPlaced     shop.payments.charge  delivered in 1.500s",
        f"OrderPlaced     shop.email.confirm    failing  attempts=2  id={failing}  "
        "last_error=down\\nagain",
        f"OrderCancelled  shop.payments.charge  dead-lettered  attempts=10  id={dead}  "
        "last_error=KeyError: 'zone'",
        f"OrderPlaced     shop.payments.refund  pending  id={pending}",
    }
    assert "2m ago" in rows[2] and "OrderCancelled" in rows[2]
    assert counts == "4 publication(s): 1 delivered, 1 pending, 1 failing, 1 dead-lettered"
    assert "`modulith outbox retry <id>`" in hint
    assert "order_id" not in result.output


def test_log_says_how_an_event_was_delivered_or_sent(shop: Shop) -> None:
    now = datetime.now(UTC)
    shop.seed("o-1", attempt_count=2, completed_at=now, published_at=now)
    route = BROKER_ROUTE_LISTENER_PREFIX + "redis-streams:orders.placed"
    shop.seed("o-2", completed_at=now, published_at=now)
    shop.with_store(
        lambda store: store.save(
            EventPublication(
                id=uuid4(),
                payload=b"{}",
                event_type="shop.contracts.events.OrderPlaced",
                listener=route,
                published_at=now + timedelta(seconds=1),
                completed_at=now + timedelta(seconds=1),
            )
        )
    )

    result = shop.outbox("log")

    assert "delivered in 0.000s after 2 failed attempt(s)" in result.stdout
    assert result.stdout.splitlines()[2].endswith(
        "broker redis-streams:orders.placed  sent in 0.000s"
    )
    assert result.stdout.splitlines()[-1] == "3 publication(s): 3 delivered"


def test_log_shows_the_payload_only_when_asked(shop: Shop) -> None:
    shop.seed("o-1")

    assert "order_id" not in shop.outbox("log", "o-1").output
    assert 'payload={"order_id": "o-1"}' in shop.outbox("log", "o-1", "--payload").stdout
    [plain] = _document(shop.outbox("log", "--json"))["publications"]
    [full] = _document(shop.outbox("log", "--json", "--payload"))["publications"]
    assert "payload" not in plain
    assert full == {**plain, "payload": '{"order_id": "o-1"}'}


def test_log_says_that_a_limit_hides_older_events(shop: Shop) -> None:
    now = datetime.now(UTC)
    for minutes in (3, 2, 1):
        shop.seed(f"o-{minutes}", published_at=now - timedelta(minutes=minutes))

    result = shop.outbox("log", "--limit", "2", "--json", "--payload")

    assert [json.loads(p["payload"])["order_id"] for p in _document(result)["publications"]] == [
        "o-2",
        "o-1",
    ]
    assert result.stderr == "showing the newest 2; --limit shows more\n"
    assert shop.outbox("log", "--limit", "3").stderr == ""


def test_log_with_nothing_to_show_says_where_it_looked(shop: Shop) -> None:
    shop.seed("o-1", published_at=datetime.now(UTC) - timedelta(days=2))

    nothing = shop.outbox("log", "o-1")
    assert nothing.exit_code == 0, nothing.output
    assert nothing.stdout == (
        "no publications about 'o-1' in the last 24h. --since looks further back\n"
    )
    assert "1 publication(s)" in shop.outbox("log", "o-1", "--since", "3d").stdout

    with (shop.root / "pyproject.toml").open("a") as config:
        config.write('outbox_options = { completion_mode = "delete" }\n')
    assert 'completion_mode = "delete" keeps no delivered ones' in shop.outbox("log").stdout


@pytest.mark.parametrize("since", ["yesterday", "999999d"])
def test_log_refuses_a_duration_it_cannot_use(shop: Shop, since: str) -> None:
    result = shop.outbox("log", "--since", since)

    assert result.exit_code == 1, result.output
    [error] = result.stderr.splitlines()
    assert since in error


# ---------------------------------------------------------------------------
# A database the commands cannot use
# ---------------------------------------------------------------------------

EVERY_COMMAND = [
    ("status",),
    ("failing",),
    ("dead-letter",),
    ("dead-letter", "--retry-all"),
    ("purge",),
    ("purge", "--dry-run"),
    ("retry", "00000000-0000-4000-8000-000000000000"),
    ("log", "o-1"),
]


@pytest.mark.parametrize("command", EVERY_COMMAND, ids=" ".join)
def test_a_database_without_the_tables_names_migrate_in_one_line(
    shop: Shop, command: tuple[str, ...]
) -> None:
    result = shop.outbox(*command)

    assert result.exit_code == 1, result.output
    (error,) = result.stderr.splitlines()
    assert error.startswith("error: the outbox tables in sqlite:///")
    assert "Run `modulith migrate` against that database" in error


@pytest.mark.parametrize("command", EVERY_COMMAND, ids=" ".join)
def test_an_unreachable_database_is_one_line_without_the_password(
    shop: Shop, command: tuple[str, ...]
) -> None:
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    shop.url = "postgresql+asyncpg://app:s3cret@127.0.0.1:1/app"

    result = shop.outbox(*command)

    assert result.exit_code == 1, result.output
    (error,) = result.stderr.splitlines()
    assert error.startswith(
        "error: cannot use the outbox database postgresql://127.0.0.1:1/app: ConnectionRefusedError"
    )
    assert "s3cret" not in result.output


def test_doctor_reports_a_database_without_the_tables_in_one_line(shop: Shop) -> None:
    # An empty database; a missing file has its own answer.
    Path(shop.url.partition("///")[2]).touch()

    result = shop.run("doctor")

    assert result.exit_code == 1, result.output
    (finding,) = [line for line in result.output.splitlines() if "outbox health" in line]
    assert "Run `modulith migrate` against that database" in finding
    assert "Traceback" not in result.output
    assert "SELECT" not in result.output
