"""``modulith doctor`` on configurations that do not work: what ``modulith run``
refuses, workers that cannot start, and brokers and databases nobody answers at."""

from __future__ import annotations

import json
import logging
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from modulith import configure
from modulith.builtin import outbox
from modulith.cli import app
from modulith.doctor import HealthCheck, HealthReport, render_report, run_doctor
from modulith.runtime import _runtime

from conftest import _free_port, replace_current_event_loop

runner = CliRunner()

_EVENT = """
from dataclasses import dataclass
from modulith import event

@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: int
"""
_LISTENER = """
from modulith import listener
from fakeapp.contracts import OrderPlaced

@listener
def on_order(event: OrderPlaced) -> None: ...
"""


@pytest.fixture(autouse=True)
def _reset_state(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    from modulith import manifest as manifest_module

    monkeypatch.setenv("MODULITH_ACTUATOR_TOKEN", "t")
    monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", str(tmp_path / "state"))
    manifest_module._reset_for_testing()
    outbox._reset_for_testing()
    yield
    manifest_module._reset_for_testing()
    outbox._reset_for_testing()
    replace_current_event_loop()


@pytest.fixture
def project(make_fake_app: Callable[..., str], tmp_path: Path) -> Callable[..., None]:
    """An application with an event and a listener, configured by ``toml``."""

    def _make(toml: str, modules: dict[str, str] | None = None) -> None:
        make_fake_app(modules or {"contracts": _EVENT, "orders": "", "billing": _LISTENER})
        (tmp_path / "pyproject.toml").write_text(
            f'[tool.modulith]\npackage = "fakeapp"\n{toml}', encoding="utf-8"
        )

    return _make


@pytest.fixture
def silent_port() -> Iterator[int]:
    """A port that accepts connections and never answers."""
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(16)
        yield int(server.getsockname()[1])


def _check(report: HealthReport, name: str) -> HealthCheck:
    return next(check for check in report.checks if check.name == name)


def _line(output: str, name: str) -> str:
    return next(line for line in output.splitlines() if line[2:].startswith(name))


@pytest.mark.parametrize(
    ("toml", "names"),
    [
        ('broker = "shm"\nown_process = ["biling"]\n', ["own_process", "'biling'", "billing"]),
        ('broker = "shm"\n[tool.modulith.workers]\nbilling = 2\nordrs = 2\n', ["'ordrs'"]),
        ('broker = "redis"\n', ["'redis'", "Did you mean 'redis-streams'?"]),
        ('broker = "shm"\noutbox = "postgres"\n', ["outbox_url", "MODULITH_OUTBOX_URL"]),
        (
            'broker = "shm"\nsubscription_source = "config"\n'
            '[tool.modulith.subscriptions]\nbilling = ["redis-streams:x"]\n',
            ["billing", "redis-streams:x", "'shm'"],
        ),
    ],
)
def test_doctor_fails_on_what_run_refuses_or_its_workers_cannot_start_with(
    project: Callable[..., None], toml: str, names: list[str]
) -> None:
    project('topology = "processes"\n' + toml)

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1, result.output
    assert "overall: error" in result.output
    for name in names:
        assert name in result.output


def test_a_subscription_of_no_module_is_a_warning_as_it_is_for_run(
    project: Callable[..., None],
) -> None:
    project(
        'topology = "processes"\nbroker = "shm"\nsubscription_source = "config"\n'
        "[tool.modulith.subscriptions]\n"
        'billin = ["shm:placed"]\nbilling = ["shm:placed"]\n'
    )

    result = runner.invoke(app, ["doctor", "--json"])

    assert result.exit_code == 0, result.output
    workers = next(c for c in json.loads(result.stdout)["checks"] if c["name"] == "workers")
    assert workers["status"] == "warn"
    # Not that nothing consumes shm:placed: billing does.
    assert workers["details"] == [
        "[tool.modulith.subscriptions] names 'billin', which is not a module of 'fakeapp', "
        "so no worker reads its entry (shm:placed). Did you mean 'billing'?"
    ]


def test_every_wrong_module_name_is_reported_at_once(project: Callable[..., None]) -> None:
    project(
        'topology = "processes"\nbroker = "shm"\nown_process = ["bilin"]\n'
        "[tool.modulith.workers]\nordrs = 2\n"
    )

    output = runner.invoke(app, ["doctor"]).output

    assert "'bilin'" in output
    assert "'ordrs'" in output


def test_an_unreadable_proxy_limit_is_an_error(
    project: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    project('topology = "processes"\nbroker = "shm"\n')
    monkeypatch.setenv("MODULITH_PROXY_MAX_BODY_BYTES", "10MB")

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    assert "MODULITH_PROXY_MAX_BODY_BYTES must be a positive integer" in result.output


@pytest.mark.parametrize("package", ["fastapi", "uvicorn", "httpx"])
@pytest.mark.parametrize("command", ["run", "dev", "doctor"])
def test_a_missing_server_package_is_one_line_with_the_command_that_installs_it(
    project: Callable[..., None],
    monkeypatch: pytest.MonkeyPatch,
    silent_port: int,
    command: str,
    package: str,
) -> None:
    project('topology = "processes"\nbroker = "shm"\n')
    monkeypatch.setitem(sys.modules, package, None)
    # A port in use, so that a command which tries to start all the same comes back.
    serve = [] if command == "doctor" else ["fakeapp.main:app", "--port", str(silent_port)]

    result = runner.invoke(app, [command, *serve])

    assert result.exit_code == 1, result.output
    line = next((line for line in result.output.splitlines() if "pip install" in line), "")
    assert f"does not have: {package}. Run: pip install 'modupy[fastapi]'" in line
    if command != "doctor":
        assert result.output.strip() == line


def test_a_worker_on_the_default_port_of_run_is_a_warning(project: Callable[..., None]) -> None:
    project('topology = "processes"\nbroker = "shm"\nworker_port_base = 8000\n')

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0
    assert "port 8000" in result.output
    assert "overall: warn" in result.output


def test_a_working_process_topology_lists_its_workers(project: Callable[..., None]) -> None:
    project(
        'topology = "processes"\nbroker = "shm"\nown_process = ["billing"]\n'
        "[tool.modulith.workers]\nbilling = 3\n",
        {"contracts": _EVENT, "orders": "", "billing": _LISTENER, "stock": ""},
    )

    workers = _check(run_doctor(), "workers")

    assert workers.status == "ok"
    assert "billing x3" in workers.summary
    assert "orders + stock" in workers.summary


def test_a_stale_worker_name_is_a_warning_while_one_process_runs_everything(
    project: Callable[..., None],
) -> None:
    project("[tool.modulith.workers]\nnotifications = 2\n")

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0
    line = _line(result.output, "workers")
    assert line.startswith("⚠")
    assert "--topology processes" in line
    assert "'notifications'" in line


def test_one_process_has_no_workers_to_check(project: Callable[..., None]) -> None:
    project("")

    report = run_doctor()

    assert not _check(report, "workers").applies
    assert not _check(report, "broker connection").applies


@pytest.mark.parametrize(
    ("broker", "url"),
    [
        ("redis-streams", "redis://app:s3cret@127.0.0.1:{port}/0"),
        ("database", "postgresql+asyncpg://app:s3cret@127.0.0.1:{port}/shop"),
    ],
)
def test_a_broker_nobody_listens_at_is_an_error_without_its_password(
    project: Callable[..., None], broker: str, url: str
) -> None:
    port = _free_port()
    project(
        f'topology = "processes"\nbroker = "{broker}"\n'
        f'[tool.modulith.broker_options]\nurl = "{url.format(port=port)}"\n'
    )

    began = time.monotonic()
    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    assert time.monotonic() - began < 8
    line = _line(result.output, "broker connection")
    assert line.startswith("✗")
    assert f"127.0.0.1:{port}" in line
    assert "MODULITH_BROKER_URL" in result.output
    assert "s3cret" not in result.output
    assert "Traceback" not in result.output


@pytest.mark.parametrize(
    ("broker", "url"),
    [
        ("redis-streams", "redis://:s3cret@127.0.0.1:{port}/0"),
        ("database", "postgresql+asyncpg://app:s3cret@127.0.0.1:{port}/shop"),
    ],
)
def test_a_broker_that_never_answers_ends_the_check(
    project: Callable[..., None],
    silent_port: int,
    monkeypatch: pytest.MonkeyPatch,
    broker: str,
    url: str,
) -> None:
    monkeypatch.setattr("modulith.doctor._BROKER_TIMEOUT", 0.3)
    project(
        f'topology = "processes"\nbroker = "{broker}"\n'
        f'[tool.modulith.broker_options]\nurl = "{url.format(port=silent_port)}"\n'
    )

    began = time.monotonic()
    check = _check(run_doctor(), "broker connection")

    assert time.monotonic() - began < 5
    assert check.status == "error"
    assert f"127.0.0.1:{silent_port}" in check.summary
    assert "did not answer within 0.3 s" in check.summary
    assert "s3cret" not in check.summary


def test_a_name_server_that_never_answers_ends_the_check(
    project: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    answered = threading.Event()

    def getaddrinfo(*args: Any, **kwargs: Any) -> Any:
        answered.wait(20)
        raise socket.gaierror(-3, "Temporary failure in name resolution")

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    monkeypatch.setattr("modulith.doctor._BROKER_TIMEOUT", 0.3)
    project(
        'topology = "processes"\nbroker = "database"\n[tool.modulith.broker_options]\n'
        'url = "postgresql+asyncpg://app:pw@db.example/shop"\n'
    )

    began = time.monotonic()
    try:
        check = _check(run_doctor(), "broker connection")
        assert time.monotonic() - began < 5
    finally:
        answered.set()

    assert check.status == "error"
    assert "db.example" in check.summary


def test_an_unreachable_broker_nothing_uses_yet_is_a_warning(
    project: Callable[..., None],
) -> None:
    project(
        'broker = "redis-streams"\n'
        f'[tool.modulith.broker_options]\nurl = "redis://127.0.0.1:{_free_port()}/0"\n'
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0, result.output
    assert _line(result.output, "broker connection").startswith("⚠")
    assert "topology" in result.output


def test_a_sqlite_broker_in_a_missing_directory_is_an_error(
    project: Callable[..., None], tmp_path: Path
) -> None:
    project(
        'topology = "processes"\nbroker = "database"\n[tool.modulith.broker_options]\n'
        f'url = "sqlite+aiosqlite:///{(tmp_path / "data" / "broker.db").as_posix()}"\n'
    )

    check = _check(run_doctor(), "broker connection")

    assert check.status == "error"
    assert "does not exist" in check.summary
    assert not (tmp_path / "data").exists()


def test_a_sqlite_broker_whose_file_is_not_there_yet_is_fine_and_not_created(
    project: Callable[..., None], tmp_path: Path
) -> None:
    store = tmp_path / "broker.db"
    project(
        'topology = "processes"\nbroker = "database"\n[tool.modulith.broker_options]\n'
        f'url = "sqlite+aiosqlite:///{store.as_posix()}"\n'
    )

    assert _check(run_doctor(), "broker connection").status == "ok"
    assert not store.exists()


def test_a_url_no_outbox_uses_is_a_warning_and_an_explicit_memory_outbox_is_not(
    project: Callable[..., None],
) -> None:
    url = 'outbox_url = "postgresql+asyncpg://app:s3cret@db/shop"\n'
    project(url)

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0
    assert _line(result.output, "outbox health").startswith("⚠")
    assert "outbox_url is set" in result.output
    assert 'outbox = "postgres"' in result.output
    assert "s3cret" not in result.output

    _runtime._reset_for_testing()
    project(url + 'outbox = "memory"\n')
    assert _line(runner.invoke(app, ["doctor"]).output, "outbox health").startswith("✓")


def test_an_outbox_database_nobody_listens_at_is_an_error(project: Callable[..., None]) -> None:
    port = _free_port()
    project(
        'outbox = "postgres"\n'
        f'outbox_url = "postgresql+asyncpg://app:s3cret@127.0.0.1:{port}/shop"\n'
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    line = _line(result.output, "outbox health")
    assert line.startswith("✗")
    assert f"127.0.0.1:{port}/shop" in line
    assert "MODULITH_OUTBOX_URL" in result.output
    assert "s3cret" not in result.output
    assert "Traceback" not in result.output


def test_missing_outbox_tables_name_the_command_that_creates_them(
    project: Callable[..., None], tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    database = tmp_path / "shop.db"
    database.touch()
    project(
        f'outbox = "postgres"\noutbox_url = "sqlite+aiosqlite:///{database.as_posix()}"\n',
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    assert "modulith migrate" in _line(result.output, "outbox health")
    assert not [r for r in caplog.records if r.exc_info]


def test_an_outbox_file_that_does_not_exist_is_reported_and_not_created(
    project: Callable[..., None], tmp_path: Path
) -> None:
    database = tmp_path / "shop.db"
    project(
        f'outbox = "postgres"\noutbox_url = "sqlite+aiosqlite:///{database.as_posix()}"\n',
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    assert "modulith migrate" in result.output
    assert not database.exists()


def test_a_single_process_outbox_bound_in_main_is_a_warning(project: Callable[..., None]) -> None:
    """``doctor`` does not import the application's main file, where it may be bound."""
    project('outbox = "postgres"\n')

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0
    assert _line(result.output, "outbox health").startswith("⚠")
    assert "outbox_url" in result.output


def test_an_outbox_the_application_does_not_bind_is_a_warning(
    project: Callable[..., None], tmp_path: Path
) -> None:
    from sqlalchemy import create_engine

    from modulith.adapters.postgres_outbox import Base

    database = (tmp_path / "shop.db").as_posix()
    Base.metadata.create_all(create_engine(f"sqlite:///{database}"))
    toml = f'outbox = "postgres"\noutbox_url = "sqlite+aiosqlite:///{database}"\n'
    project(toml)
    assert _check(run_doctor(), "outbox health").status == "ok"

    _runtime._reset_for_testing()
    outbox._reset_for_testing()
    project(toml + "auto_discover = false\n")
    result = runner.invoke(app, ["doctor"])

    assert _line(result.output, "outbox health").startswith("⚠")
    assert "auto_discover" in result.output


def test_a_name_nothing_reads_is_a_warning_said_once(
    project: Callable[..., None], monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("MODULITH_TOPOLGY", "processes")
    monkeypatch.setenv("MODULITH_SHOP_THEME", "dark")
    project("")

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0
    assert _line(result.output, "configuration").startswith("⚠")
    assert (result.output + capfd.readouterr().err).count("MODULITH_TOPOLGY") == 1
    assert "MODULITH_TOPOLOGY" in result.output
    # It may belong to the application or a plugin, so it is listed, not warned about.
    assert "MODULITH_SHOP_THEME" in result.output


def test_the_configuration_line_says_where_the_settings_came_from(
    project: Callable[..., None], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("MODULITH_PRODUCTION", "false")
    project("")

    check = _check(run_doctor(), "configuration")

    assert check.status == "ok"
    assert str(tmp_path / "pyproject.toml") in check.summary
    assert "MODULITH_PRODUCTION" in check.summary


def test_a_subscriptions_table_that_is_not_read_is_a_warning(
    project: Callable[..., None],
) -> None:
    project(
        'topology = "processes"\nbroker = "shm"\n'
        '[tool.modulith.subscriptions]\nbilling = ["shm:x"]\n'
    )

    check = _check(run_doctor(), "workers")

    assert check.status == "warn"
    assert 'subscription_source = "config"' in check.fix


def test_a_warning_an_import_logs_is_in_the_report_and_not_beside_it(
    project: Callable[..., None], capfd: pytest.CaptureFixture[str]
) -> None:
    project(
        "",
        {
            "orders": "import logging\n"
            "logging.getLogger('modulith').warning('orders exports no router')\n"
        },
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0
    assert _line(result.output, "modules").startswith("⚠")
    assert "    orders exports no router" in result.output
    assert (result.output + capfd.readouterr().err).count("orders exports no router") == 1


def test_warnings_are_not_lost_when_the_application_does_not_start(
    project: Callable[..., None], caplog: pytest.LogCaptureFixture
) -> None:
    project(
        "",
        {
            "orders": "import logging\n"
            "logging.getLogger('modulith').warning('orders exports no router')\n"
            "raise RuntimeError('boom')\n"
        },
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    assert "orders exports no router" in caplog.text
    assert not logging.getLogger("modulith").handlers


class _Redis:
    """The Redis commands the backlog check sends, over streams given as
    ``{name: (event type of the newest entry, pending)}``."""

    def __init__(self, streams: dict[str, tuple[str, int]]) -> None:
        self.streams = streams

    async def ping(self) -> bool:
        return True

    async def scan_iter(self, *, match: str, _type: str = "STREAM", count: int = 10) -> Any:
        from fnmatch import fnmatchcase

        for name in self.streams:
            if fnmatchcase(name, match):
                yield name.encode()

    async def xinfo_groups(self, name: str) -> list[dict[str, Any]]:
        return [{"name": b"modulith-billing", "pending": self.streams[name][1], "lag": 0}]

    async def xrevrange(self, name: str, count: int) -> list[tuple[bytes, dict[bytes, bytes]]]:
        return [(b"1-0", {b"h:event_type": self.streams[name][0].encode()})]

    async def aclose(self) -> None: ...


def _use_redis(client: _Redis, *, stream_prefix: str) -> None:
    from modulith.adapters.redis_broker import RedisStreamsBroker

    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None
    registry.unregister("redis-streams")
    registry.register(
        "redis-streams",
        RedisStreamsBroker(
            client=client,  # type: ignore[arg-type]
            stream_prefix=stream_prefix,
            max_stream_len=1000,
        ),
    )


def test_the_redis_backlog_leaves_out_another_application_under_a_longer_prefix(
    project: Callable[..., None],
) -> None:
    project('topology = "processes"\nbroker = "redis-streams"\n')
    _use_redis(
        _Redis(
            {
                "shop.fakeapp.contracts.OrderPlaced": ("fakeapp.contracts.OrderPlaced", 10),
                "shop.eu.other.contracts.OrderPlaced": ("other.contracts.OrderPlaced", 999),
            }
        ),
        stream_prefix="shop",
    )

    check = _check(run_doctor(), "redis retention")

    assert not any("999" in detail for detail in check.details)
    assert not any("backlog is" in detail for detail in check.details)


def test_the_redis_backlog_counts_a_target_a_routing_hook_chose(
    project: Callable[..., None],
) -> None:
    project('topology = "processes"\nbroker = "redis-streams"\n')
    _use_redis(
        _Redis({"shop.tenant-7": ("fakeapp.contracts.OrderPlaced", 990)}), stream_prefix="shop"
    )

    check = _check(run_doctor(), "redis retention")

    assert check.status == "error"
    assert any("shop.tenant-7" in detail for detail in check.details)


def test_the_report_puts_problems_first_and_folds_what_does_not_apply() -> None:
    report = HealthReport(
        [
            HealthCheck("boundary health", "ok", "0 violation(s)"),
            HealthCheck("shm notifier", "ok", "no shm broker", applies=False),
            HealthCheck("redis retention", "ok", "not redis", applies=False),
            HealthCheck("configuration", "warn", "1 name is not read", ["x is ignored"]),
            HealthCheck("outbox health", "error", "no tables", fix="modulith migrate"),
        ],
        {"package": "shop", "topology": "single"},
    )

    assert render_report(report).splitlines() == [
        "modulith doctor — shop (topology single)",
        "",
        "✗ outbox health — no tables",
        "    → modulith migrate",
        "⚠ configuration — 1 name is not read",
        "    x is ignored",
        "",
        "✓ boundary health — 0 violation(s)",
        "- not checked, does not apply here: shm notifier, redis retention",
        "",
        "overall: error (1 error, 1 warning)",
    ]


def test_long_details_wrap_under_their_check_in_a_terminal() -> None:
    long = "one two three four five six seven eight nine ten eleven twelve"
    report = HealthReport([HealthCheck("configuration", "warn", long, [long], fix=long)])

    lines = render_report(report, width=40).splitlines()

    assert all(len(line) <= 40 for line in lines)
    assert all(line.startswith("    ") for line in lines[3:-2])
    assert " ".join(" ".join(lines).split()).count("eleven twelve") == 3


def test_doctor_json_is_one_document_with_the_same_exit_code(
    project: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MODULITH_TOPOLGY", "processes")
    project('topology = "processes"\nbroker = "shm"\noutbox = "postgres"\n')

    result = runner.invoke(app, ["doctor", "--json"])

    assert result.exit_code == 1
    document = json.loads(result.stdout)
    assert document["status"] == "error"
    assert document["application"] == {
        "package": "fakeapp",
        "modules": ["billing", "contracts", "orders"],
        "topology": "processes",
        "broker": "shm",
        "outbox": "postgres",
    }
    checks = {check["name"]: check for check in document["checks"]}
    assert checks["outbox health"]["status"] == "error"
    assert checks["outbox health"]["fix"]
    assert checks["configuration"]["status"] == "warn"
    assert checks["redis retention"]["applies"] is False
    assert set(checks["workers"]) == {"name", "status", "summary", "details", "fix", "applies"}


def test_doctor_says_each_problem_once_and_where(
    make_fake_app: Callable[..., str],
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = {"billing/_secret.py": "".join(f"x{n} = 1\n" for n in range(7))}
    make_fake_app({"orders": "", "billing": ""}, extra_files=secret)
    source = tmp_path / "fakeapp" / "orders"
    imports = "".join(
        f"def f{n}():\n    from fakeapp.billing._secret import x{n}\n" for n in range(7)
    )
    (source / "api.py").write_text(imports, encoding="utf-8")
    (source / "broken.py").write_text("def f(:\n", encoding="utf-8")
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\n'
        '[tool.modulith.verify]\ndisabled_rules = ["no-internal-import"]\n',
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path / "fakeapp")

    with caplog.at_level(logging.WARNING, logger="modulith"):
        result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1, result.output
    assert caplog.records == []
    assert "    disabled_rules names no known rule: no-internal-import" in result.stdout
    assert result.stdout.count("could not be parsed") == 1
    lines = result.stdout.splitlines()
    assert any(line.endswith("(orders/api.py:2)") for line in lines), lines
    assert "    and 3 more: `modulith verify` lists them all" in lines


def test_a_broker_nothing_provides_is_not_judged_further(project: Callable[..., None]) -> None:
    project('topology = "processes"\nbroker = "kafka"\n')

    report = run_doctor()

    assert _check(report, "broker connection").status == "error"
    assert not _check(report, "single-host broker").applies


def test_the_report_of_a_configured_runtime_needs_no_pyproject(
    make_fake_app: Callable[..., str],
) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    check = _check(run_doctor(), "configuration")

    assert check.status == "ok"
