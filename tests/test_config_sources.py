"""Where a setting came from, and the configured names nothing reads."""

from __future__ import annotations

import logging
import os
import re
from pathlib import Path
from typing import Any

import pytest

from modulith import ConfigurationError
from modulith.config import (
    _BROKER_OPTION_KEYS,
    Configuration,
    _known_variables,
    _pyproject_only_variables,
    load_configuration,
    unused_settings,
)

PACKAGE = Path(__file__).resolve().parent.parent / "modulith"
DOCS = PACKAGE.parent


@pytest.fixture(autouse=True)
def _isolated_sources(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    for name in list(os.environ):
        if name.startswith("MODULITH_") or name == "REDIS_URL":
            monkeypatch.delenv(name)


def _pyproject(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "pyproject.toml"
    path.write_text(body, encoding="utf-8")
    return path


# ----- the source of a wrong value --------------------------------------------


@pytest.mark.parametrize(
    ("setting", "typo", "choices", "meant"),
    [
        ("topology", "proceses", "single, processes", "processes"),
        ("topology", "Single", "single, processes", "single"),
        ("subscription_source", "listeners", "manifest, config, listener", "listener"),
        ("actuator_mode", "opne", "auto, token, open, disabled", "open"),
    ],
)
def test_a_wrong_choice_names_its_source_and_the_nearest_accepted_value(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    setting: str,
    typo: str,
    choices: str,
    meant: str,
) -> None:
    advice = f"; expected one of: {choices}. Did you mean {meant!r}?"

    path = _pyproject(tmp_path, f'[tool.modulith]\n{setting} = "{typo}"\n')
    with pytest.raises(ConfigurationError) as from_file:
        load_configuration()
    assert str(from_file.value) == f"invalid {setting} {typo!r} (set by {path}){advice}"

    variable = f"MODULITH_{setting.upper()}"
    monkeypatch.setenv(variable, typo)
    with pytest.raises(ConfigurationError) as from_variable:
        load_configuration()
    assert str(from_variable.value) == f"invalid {setting} {typo!r} (set by {variable}){advice}"

    overrides: dict[str, Any] = {setting: typo}
    with pytest.raises(ConfigurationError, match=r"set by configure\(\) or the command line"):
        load_configuration(**overrides)


def test_the_file_named_is_the_one_a_parent_directory_supplied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _pyproject(tmp_path, '[tool.modulith]\ntopolgy = "processes"\n')
    below = tmp_path / "services" / "api"
    below.mkdir(parents=True)
    monkeypatch.chdir(below)

    with pytest.raises(ConfigurationError, match="Unknown config keys") as caught:
        load_configuration()

    assert "'topolgy' -> 'topology'" in str(caught.value)
    assert str(caught.value).endswith(f"(set by {path})")


@pytest.mark.parametrize(
    "body",
    [
        'production = "true"',
        'package = 3\nbroker = "shm"',
        'contracts_module = "a/b"',
        "worker_port_base = 0",
        "worker_liveness_timeout_seconds = 0",
        'own_process = "orders"',
        'own_process = ["orders", "orders"]',
        "workers = 3",
        "[tool.modulith.workers]\norders = 0",
        "[tool.modulith.verify]\ndisabled_rules = 1",
        "[tool.modulith.subscriptions]\norders = 1",
        '[tool.modulith.subscriptions]\norders = ["no-scheme"]',
        "[tool.modulith.outbox_options]\npool_size = 0",
        "[tool.modulith.outbox_options]\npoolsize = 1",
        'broker = "shm"\n[tool.modulith.broker_options]\nbatch_size = 0',
        'broker = "database"\n[tool.modulith.broker_options]\ncompletion_mode = "x"',
        'broker = "redis-streams"\n[tool.modulith.broker_options]\nmax_stream_len = 0',
        "[tool.modulith.broker_options]\nmax_payload_bytes = 0",
        'topology = "processes"\nbroker = "memory"',
        'topology = "subinterpreters"',
        "production = true",
    ],
)
def test_every_refused_pyproject_value_names_the_file(tmp_path: Path, body: str) -> None:
    path = _pyproject(tmp_path, f"[tool.modulith]\n{body}\n")

    with pytest.raises(ConfigurationError) as caught:
        load_configuration()

    assert str(path) in str(caught.value)


def test_a_refused_production_start_names_the_variable_that_turned_it_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MODULITH_PRODUCTION", "1")

    with pytest.raises(ConfigurationError, match=r"mode \(set by MODULITH_PRODUCTION\)"):
        load_configuration()


def test_a_reserved_topology_is_refused_without_being_offered() -> None:
    with pytest.raises(ConfigurationError) as caught:
        load_configuration(topology="threads")
    assert "subinterpreters" not in str(caught.value)


def test_whitespace_around_a_variable_is_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    """An env file read by Docker keeps the space after the equals sign."""
    monkeypatch.setenv("MODULITH_TOPOLOGY", " processes ")
    monkeypatch.setenv("MODULITH_BROKER", "shm ")
    monkeypatch.setenv("MODULITH_PACKAGE", " shop")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", " sqlite+aiosqlite:///app.db")

    cfg = load_configuration()

    assert (cfg.topology, cfg.broker, cfg.package) == ("processes", "shm", "shop")
    assert cfg.outbox_url == "sqlite+aiosqlite:///app.db"


def test_a_wrong_shm_option_names_the_variable_it_came_from(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from modulith.adapters.shm_broker import shm_store_path

    monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("MODULITH_BROKER_BATCH_SIZE", "many")

    with pytest.raises(ConfigurationError, match=r"^batch_size \(MODULITH_BROKER_BATCH_SIZE\)"):
        shm_store_path("shop", {"batch_size": 5})


# ----- names nothing reads ----------------------------------------------------


def test_a_misspelled_broker_option_is_reported_and_the_app_still_starts(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = _pyproject(
        tmp_path,
        '[tool.modulith]\ntopology = "processes"\nbroker = "shm"\n'
        '[tool.modulith.broker_options]\nstate_dirr = "/data"\n',
    )

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        for _ in range(3):  # one start resolves its configuration more than once
            assert load_configuration().broker == "shm"

    assert [record.getMessage() for record in caplog.records] == [
        f"broker_options.state_dirr in {path} is ignored: the 'shm' broker has no such "
        "option. Did you mean 'state_dir'?"
    ]


@pytest.mark.parametrize(
    ("broker", "option", "owner"),
    [
        ("shm", "pool_size", "'database'"),
        ("shm", "reclaim_min_idle_ms", "'redis-streams'"),
        ("database", "max_stream_len", "'redis-streams'"),
        ("database", "shm_capacity", "'shm'"),
        ("redis-streams", "retention_age_seconds", "'shm' and 'database'"),
    ],
)
def test_an_option_of_another_broker_names_that_broker(
    broker: str, option: str, owner: str
) -> None:
    cfg = load_configuration(broker=broker, broker_options={option: 1})

    assert unused_settings(cfg).ignored == [
        f"broker_options.{option} in configure() is ignored: it is an option of the "
        f"{owner} broker, and broker is {broker!r}."
    ]


def test_an_option_with_no_near_name_lists_what_the_broker_reads() -> None:
    cfg = load_configuration(broker="redis-streams", broker_options={"colour": "red"})

    (note,) = unused_settings(cfg).ignored

    assert "Its options are dispatch_concurrency, dlq_max_stream_len" in note


def test_a_broker_modupy_does_not_ship_owns_its_options(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODULITH_BROKER_STATE_DIRR", "x")
    cfg = load_configuration(broker="kafka", broker_options={"state_dirr": 1, "acks": "all"})

    assert unused_settings(cfg) == ([], [])


@pytest.mark.parametrize("broker", sorted(_BROKER_OPTION_KEYS))
def test_the_option_names_are_exactly_the_ones_the_adapter_reads(broker: str) -> None:
    """The adapter's own source: a key it reads by a literal name, or validates."""
    adapter = {"shm": "shm_broker", "database": "db_broker", "redis-streams": "redis_broker"}
    source = (PACKAGE / "adapters" / f"{adapter[broker]}.py").read_text(encoding="utf-8")
    read = set(
        re.findall(r"""(?:_broker_opt|_consumer_option)\(\s*[^,]+(?:\{\})?,\s*"(\w+)\"""", source)
    ) | set(re.findall(r"""(?:opts|options)\.get\(\s*"(\w+)\"""", source))
    if broker == "shm":
        from modulith.adapters.shm_broker import _SHM_OPTION_ENV_SUFFIXES

        read = set(_SHM_OPTION_ENV_SUFFIXES)
    if broker == "redis-streams":
        read |= {"max_payload_bytes"}  # through serializers._resolve_max_payload_bytes
    assert read == _BROKER_OPTION_KEYS[broker] | ({"url"} & read)


def test_a_key_of_the_verify_table_that_nothing_reads_is_reported(tmp_path: Path) -> None:
    path = _pyproject(
        tmp_path,
        '[tool.modulith.verify]\ndisabled_rule = ["data-ownership"]\nmode = "ratchet"\n',
    )

    assert unused_settings(load_configuration()).ignored == [
        f"[tool.modulith.verify] disabled_rule in {path} is ignored. Did you mean "
        "'disabled_rules'?",
        f"[tool.modulith.verify] mode in {path} is ignored. The only key there is "
        "'disabled_rules'.",
    ]


@pytest.mark.parametrize(
    ("table", "note"),
    [
        (
            "[tool.modulith.verify]\nstrict_boundaries = true\n",
            "It belongs in [tool.modulith]: write it above the first [tool.modulith.<name>] line.",
        ),
        (
            '[tool.modulith.broker_options]\ntopology = "processes"\n',
            "It belongs in [tool.modulith]: write it above the first [tool.modulith.<name>] line.",
        ),
        (
            "[tool.modulith.broker_options]\npool_size = 5\n[tool.modulith.verify]\n"
            "retry_backoff_cap_seconds = 9\n",
            "It belongs in [tool.modulith.broker_options].",
        ),
    ],
)
def test_a_key_in_the_wrong_table_is_told_where_it_belongs(
    tmp_path: Path, table: str, note: str
) -> None:
    _pyproject(tmp_path, f'[tool.modulith]\nbroker = "database"\n{table}')

    (ignored,) = unused_settings(load_configuration()).ignored

    assert ignored.endswith(note)


def test_an_unknown_key_is_answered_before_the_long_list(tmp_path: Path) -> None:
    _pyproject(tmp_path, '[tool.modulith]\nbrokr = "shm"\nstate_dir = "/srv/x"\n')

    with pytest.raises(ConfigurationError) as caught:
        load_configuration()

    assert str(caught.value).startswith(
        "Unknown config keys: ['brokr', 'state_dir']. Did you mean: 'brokr' -> 'broker'? "
        "'state_dir' belongs in [tool.modulith.broker_options]. Valid keys: ['actuator_mode', "
    )


@pytest.mark.parametrize(
    ("variable", "note"),
    [
        ("MODULITH_TOPOLGY", "{near} 'MODULITH_TOPOLOGY'?"),
        ("MODULITH_STRICT_BOUNDARY", "{near} 'MODULITH_STRICT_BOUNDARIES'?"),
        ("MODULITH_BROKR", "{near} 'MODULITH_BROKER'?"),
        ("MODULITH_OUTBOX_ULR", "{near} 'MODULITH_OUTBOX_URL'?"),
        (
            "MODULITH_OUTBOX_DSN",
            "modupy reads no such variable. It reads MODULITH_OUTBOX and MODULITH_OUTBOX_URL.",
        ),
        (
            "MODULITH_OWN_PROCESS",
            "set own_process under [tool.modulith] in pyproject.toml; no variable is read for it.",
        ),
        (
            "MODULITH_WORKERS",
            "set [tool.modulith.workers] in pyproject.toml; no variable is read for it.",
        ),
        (
            "MODULITH_OUTBOX_POOL_SIZE",
            "set pool_size under [tool.modulith.outbox_options] in pyproject.toml; no "
            "variable is read for it.",
        ),
    ],
)
def test_a_variable_that_changes_nothing_is_reported(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    variable: str,
    note: str,
) -> None:
    monkeypatch.setenv(variable, "1")

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        load_configuration()

    note = note.format(near="modupy reads no such variable. Did you mean")
    assert [r.getMessage() for r in caplog.records] == [f"{variable} is ignored: {note}"]


@pytest.mark.parametrize(
    ("broker", "variable", "note"),
    [
        (
            "shm",
            "MODULITH_BROKER_STATE_DIRR",
            "the 'shm' broker has no such option. Did you mean 'MODULITH_BROKER_STATE_DIR'?",
        ),
        (
            "shm",
            "MODULITH_BROKER_POOL_SIZE",
            "it is an option of the 'database' broker, and broker is 'shm'.",
        ),
        (
            "redis-streams",
            "MODULITH_BROKER_MAX_DELIVERY_ATTEMPTS",
            "the 'redis-streams' broker reads max_delivery_attempts from "
            "[tool.modulith.broker_options] in pyproject.toml only.",
        ),
    ],
)
def test_a_broker_variable_that_changes_nothing_is_reported(
    monkeypatch: pytest.MonkeyPatch, broker: str, variable: str, note: str
) -> None:
    monkeypatch.setenv(variable, "1")

    assert unused_settings(load_configuration(broker=broker)).ignored == [
        f"{variable} is ignored: {note}"
    ]


@pytest.mark.parametrize("broker", ["memory", "shm", "database", "redis-streams"])
def test_names_that_resemble_no_setting_are_not_warned_about(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, broker: str
) -> None:
    """A plugin's table and variables, and what Kubernetes sets in every pod for
    Services named ``modulith`` and ``modulith-broker``."""
    _pyproject(tmp_path, "[tool.modulith.sentry]\ndsn = 1\n")
    names = ["MODULITH_SENTRY_DSN", "MODULITH_LOG_LEVEL"]
    for service in ("MODULITH", "MODULITH_BROKER"):
        names += [
            f"{service}_{suffix}"
            for suffix in (
                "PORT",
                "PORT_6379_TCP",
                "PORT_6379_TCP_ADDR",
                "PORT_6379_TCP_PORT",
                "PORT_6379_TCP_PROTO",
                "SERVICE_HOST",
                "SERVICE_PORT",
                "SERVICE_PORT_HTTP",
            )
        ]
    for name in names:
        monkeypatch.setenv(name, "x")

    unused = unused_settings(load_configuration(broker=broker))

    assert unused.ignored == []
    assert {"[tool.modulith.sentry]", "MODULITH_SENTRY_DSN", "MODULITH_LOG_LEVEL"} <= set(
        unused.unknown
    )


@pytest.mark.parametrize("broker", ["shm", "database", "redis-streams"])
def test_every_variable_a_broker_reads_is_accepted(
    monkeypatch: pytest.MonkeyPatch, broker: str
) -> None:
    source = (PACKAGE / "adapters" / "redis_broker.py").read_text(encoding="utf-8")
    names = (
        set(re.findall(r'"(MODULITH_BROKER_\w+)"', source))
        if broker == "redis-streams"
        else {f"MODULITH_BROKER_{key.upper()}" for key in _BROKER_OPTION_KEYS[broker]}
    )
    cfg = load_configuration(broker=broker)
    for name in names:
        monkeypatch.setenv(name, "1")

    assert len(names) >= 7
    assert unused_settings(cfg) == ([], [])


def test_a_worker_leaves_the_warning_to_its_supervisor(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("MODULITH_TOPOLGY", "processes")
    monkeypatch.setenv("MODULITH_SUPERVISOR_PID", str(os.getppid()))

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        assert load_configuration(topology="processes").broker == "shm"

    assert caplog.records == []


# ----- the lists above against the code and the documents ----------------------


def _names_in(paths: list[Path]) -> set[str]:
    return {
        name
        for path in paths
        for name in re.findall(r"MODULITH_[A-Z0-9]+(?:_[A-Z0-9]+)*", path.read_text("utf-8"))
    }


def test_every_variable_the_code_names_is_a_known_one() -> None:
    placeholders = {"MODULITH_X", "MODULITH_BROKER"}
    named = {
        name
        for name in _names_in(sorted(PACKAGE.rglob("*.py")))
        if not name.startswith("MODULITH_BROKER_")
    }

    assert named - placeholders - set(_pyproject_only_variables()) <= _known_variables()


def test_settings_without_a_variable_are_named_where_the_docs_explain_variables() -> None:
    """README, ARCHITECTURE.md and SPEC.md each say which settings have none."""
    from dataclasses import fields

    without = {
        field.name
        for field in fields(Configuration)
        if f"MODULITH_{field.name.upper()}" not in _known_variables()
    } - {"explicit_keys", "verify_disabled_rules"}
    assert without == {
        "own_process",
        "outbox_options",
        "broker_options",
        "workers",
        "subscriptions",
    }
    for name in ("README.md", "docs/ARCHITECTURE.md", "SPEC.md"):
        paragraphs = (DOCS / name).read_text(encoding="utf-8").split("\n\n")
        assert any(all(f"`{key}`" in text for key in without) for text in paragraphs), name


def test_every_variable_a_user_may_set_is_documented() -> None:
    set_by_modupy = {
        "MODULITH_DEPLOYMENT_TOKEN",
        "MODULITH_ISOLATED_RESULT_FILE",
        "MODULITH_ISOLATED_SUBPROCESS",
        "MODULITH_ROOT",
        "MODULITH_SUPERVISOR_PID",
    }
    documented = _names_in([DOCS / "README.md", DOCS / "SPEC.md", *DOCS.glob("docs/*.md")])
    assert _known_variables() - set_by_modupy <= documented

    guide = (DOCS / "docs" / "DEPLOYMENT.md").read_text(encoding="utf-8")
    skill = (PACKAGE / "skill" / "references" / "configuration.md").read_text(encoding="utf-8")
    for text in (guide, skill):
        assert "| `MODULITH_CONTAINER_RUNTIME` |" in text
