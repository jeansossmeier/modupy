"""Tests for configuration loading and validation."""

from __future__ import annotations

import logging
import os
import re
import subprocess
import tomllib
from pathlib import Path, PurePosixPath

import pytest
from typer.testing import CliRunner

from modulith import ConfigurationError
from modulith.adapters.shm_broker import ShmBroker, _effective_shm_options
from modulith.cli import app
from modulith.config import (
    Configuration,
    _redact_broker_url,
    load_configuration,
    unused_settings,
)

runner = CliRunner()


# Reset cwd-dependent state by running each test in a tmp_path. This
# keeps pyproject.toml from a parent directory from leaking in.
@pytest.fixture(autouse=True)
def _isolate_cwd(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    # Strip any MODULITH_* env vars the test runner inherits.
    for key in list(os.environ):
        if key.startswith("MODULITH_"):
            monkeypatch.delenv(key)
    yield


def _ignored(cfg: Configuration) -> str:
    """What the start says about the names it does not read."""
    return "\n".join(unused_settings(cfg).ignored)


# ----- Defaults --------------------------------------------------------------


def test_defaults_when_no_config_present() -> None:
    """With no pyproject.toml, no env, no overrides, all defaults apply."""
    cfg = load_configuration()
    assert cfg.package is None  # auto-detect signal
    assert cfg.outbox == "memory"
    assert cfg.topology == "single"
    assert cfg.broker == "memory"
    assert cfg.subscription_source == "manifest"
    assert cfg.subscriptions == {}
    assert cfg.actuator_mode == "auto"
    assert cfg.auto_discover is True
    assert cfg.production is False
    assert cfg.explicit_keys == frozenset()


# ----- pyproject.toml --------------------------------------------------------


def test_reads_pyproject_modulith_section(tmp_path: Path) -> None:
    """[tool.modulith] in pyproject.toml populates Configuration."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text('[tool.modulith]\npackage = "myapp"\noutbox = "postgres"\n')
    cfg = load_configuration()
    assert cfg.package == "myapp"
    assert cfg.outbox == "postgres"
    # Keys read from pyproject are tracked as explicit.
    assert cfg.is_explicit("package")
    assert cfg.is_explicit("outbox")
    # Unset keys still get defaults.
    assert cfg.topology == "single"
    assert not cfg.is_explicit("topology")


def test_missing_pyproject_falls_through_to_defaults(tmp_path: Path) -> None:
    """No pyproject.toml is fine — defaults apply."""
    # tmp_path has no pyproject.toml.
    cfg = load_configuration()
    assert cfg.outbox == "memory"


def test_malformed_pyproject_raises_configuration_error(tmp_path: Path) -> None:
    """TOML parse errors are LOUD.

    A malformed pyproject.toml must raise ConfigurationError instead of
    silently discarding the whole [tool.modulith] table (which would
    revert production/outbox to unsafe defaults with zero warning).
    Contract changed by user decision 1 — this test previously encoded
    the silent-skip behavior.
    """
    (tmp_path / "pyproject.toml").write_text("not [valid toml at all")
    with pytest.raises(ConfigurationError, match=r"pyproject\.toml"):
        load_configuration()


# ----- contracts_module (convention with a configurable default) -------------


def test_contracts_module_defaults_to_convention() -> None:
    """Unset, the contracts module follows the 'contracts' convention."""
    cfg = load_configuration(package="x")
    assert cfg.contracts_module == "contracts"
    assert not cfg.is_explicit("contracts_module")


def test_contracts_module_override() -> None:
    """The convention is a default, not a hardcode — it can be overridden."""
    cfg = load_configuration(package="x", contracts_module="shared.kernel")
    assert cfg.contracts_module == "shared.kernel"
    assert cfg.is_explicit("contracts_module")


def test_contracts_module_from_pyproject(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\ncontracts_module = "shared"\n')
    cfg = load_configuration()
    assert cfg.contracts_module == "shared"


def test_contracts_module_from_env(monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_CONTRACTS_MODULE", "kernel")
    cfg = load_configuration(package="x")
    assert cfg.contracts_module == "kernel"


@pytest.mark.parametrize(
    "value",
    [
        "",
        "/shared",
        r"shared\kernel",
        "shared/kernel",
        "shared..kernel",
        ".shared",
        "shared.",
        "shared\nkernel",
        "shared.class",
    ],
)
def test_contracts_module_rejects_non_importable_names(value: str) -> None:
    with pytest.raises(ConfigurationError, match="contracts_module"):
        load_configuration(package="x", contracts_module=value)


def test_contracts_module_from_pyproject_rejects_path(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\ncontracts_module = "../outside"\n')

    with pytest.raises(ConfigurationError, match="contracts_module"):
        load_configuration()


def test_contracts_module_from_env_rejects_keyword(monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_CONTRACTS_MODULE", "shared.class")

    with pytest.raises(ConfigurationError, match="contracts_module"):
        load_configuration(package="x")


# ----- Environment variables -------------------------------------------------


def test_readme_env_var_promise_excepts_own_process(monkeypatch) -> None:
    """own_process is a list and, like every non-scalar setting, has no env var,
    so the README must not promise one for it."""
    monkeypatch.setenv("MODULITH_OWN_PROCESS", "agent")
    assert load_configuration().own_process == ()
    readme = (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")
    promise = next(
        line for line in readme.splitlines() if "can also come from an environment variable" in line
    )
    assert "own_process" in promise


def test_env_vars_override_pyproject(tmp_path: Path, monkeypatch) -> None:
    """MODULITH_* env vars take priority over pyproject.toml."""
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\noutbox = "postgres"\n')
    monkeypatch.setenv("MODULITH_OUTBOX", "mongodb")
    cfg = load_configuration()
    assert cfg.outbox == "mongodb"


def test_worker_port_base_env_var_overrides_pyproject(tmp_path: Path, monkeypatch) -> None:
    (tmp_path / "pyproject.toml").write_text("[tool.modulith]\nworker_port_base = 11000\n")
    monkeypatch.setenv("MODULITH_WORKER_PORT_BASE", "12000")
    assert load_configuration().worker_port_base == 12000


@pytest.mark.parametrize("value", ["abc", "0", "70000"])
def test_worker_port_base_env_var_must_be_a_port(monkeypatch, value: str) -> None:
    monkeypatch.setenv("MODULITH_WORKER_PORT_BASE", value)
    with pytest.raises(ConfigurationError, match="worker_port_base"):
        load_configuration()


def test_outbox_url_comes_from_pyproject_and_env_overrides_it(tmp_path: Path, monkeypatch) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\noutbox_url = "sqlite+aiosqlite:///from-pyproject.db"\n'
    )
    from_pyproject = load_configuration().outbox_url
    monkeypatch.setenv("MODULITH_OUTBOX_URL", "postgresql+asyncpg://db/app")

    assert (from_pyproject, load_configuration().outbox_url) == (
        "sqlite+aiosqlite:///from-pyproject.db",
        "postgresql+asyncpg://db/app",
    )


def test_outbox_url_must_be_a_string(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text("[tool.modulith]\noutbox_url = 5\n")

    with pytest.raises(ConfigurationError, match="outbox_url must be str"):
        load_configuration()


def test_production_env_var_parses_truthy(monkeypatch) -> None:
    """MODULITH_PRODUCTION accepts 1, true, yes (case-insensitive)."""
    for value in ("1", "true", "TRUE", "yes", "Yes"):
        monkeypatch.setenv("MODULITH_PRODUCTION", value)
        # Need to also set outbox so production check passes.
        monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
        cfg = load_configuration()
        assert cfg.production is True, f"expected truthy for {value!r}"


# ----- Explicit overrides ----------------------------------------------------


def test_explicit_overrides_beat_everything(tmp_path: Path, monkeypatch) -> None:
    """Kwargs to load_configuration() win over pyproject and env."""
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\noutbox = "postgres"\n')
    monkeypatch.setenv("MODULITH_OUTBOX", "mongodb")
    cfg = load_configuration(outbox="memory")
    assert cfg.outbox == "memory"


# ----- Validation ------------------------------------------------------------


def test_unknown_keys_raise_with_helpful_message() -> None:
    """Typos in config keys are caught immediately."""
    with pytest.raises(ConfigurationError, match="Unknown config keys"):
        load_configuration(outboxx="postgres")  # typo


def test_invalid_topology_raises() -> None:
    """Topology must be one of the known modes."""
    with pytest.raises(ConfigurationError, match="invalid topology"):
        load_configuration(topology="quantum")


def test_production_with_default_outbox_refuses_to_start() -> None:
    """Production mode + memory outbox = data loss waiting to happen."""
    with pytest.raises(ConfigurationError, match="production mode"):
        load_configuration(production=True)


def test_production_with_explicit_memory_outbox_is_allowed() -> None:
    """User can opt in to memory outbox in production by being explicit."""
    # No exception — they said yes, we trust them.
    cfg = load_configuration(production=True, outbox="memory")
    assert cfg.outbox == "memory"
    assert cfg.production is True


def test_production_with_durable_outbox_is_allowed() -> None:
    """The normal production case: explicit durable outbox."""
    cfg = load_configuration(production=True, outbox="postgres")
    assert cfg.outbox == "postgres"


def test_process_topology_defaults_to_shm_broker() -> None:
    """topology=processes with no broker configured auto-selects the shm
    broker (shared-memory ring buffer) — the broker is NOT marked as explicitly set."""
    cfg = load_configuration(topology="processes")
    assert cfg.broker == "shm"
    assert cfg.is_explicit("broker") is False


def test_env_driven_process_topology_also_defaults_broker(monkeypatch) -> None:
    """MODULITH_TOPOLOGY=processes (no kwargs) takes the same defaulting path —
    the injection keys off the merged explicit dict, not the call site."""
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")
    cfg = load_configuration()
    assert cfg.broker == "shm"
    assert cfg.is_explicit("broker") is False


def test_default_broker_warning_fires_only_on_defaulted_path(caplog) -> None:
    """The defaulting warning names the broker file; an explicit broker stays
    silent — 'the warnings on startup tell users exactly which defaults are
    active' (module docstring contract)."""
    import logging

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        load_configuration(topology="processes")
    assert any(".modulith-shm-broker.db" in r.getMessage() for r in caplog.records)

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        load_configuration(topology="processes", broker="database")
    assert caplog.records == []


@pytest.mark.parametrize("source", ["option", "environment", "default"])
def test_default_broker_warning_names_the_directory_the_broker_uses(
    tmp_path: Path, monkeypatch, caplog, source: str
) -> None:
    """It named a "private per-user state directory" even with state_dir set."""
    from modulith.adapters._state_path import default_state_directory

    options = {"state_dir": "/srv/option"} if source != "default" else {}
    if source == "environment":
        monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", "/srv/environment")
    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        load_configuration(topology="processes", package="shop", broker_options=options)

    [record] = caplog.records
    expected = default_state_directory("shop") if source == "default" else f"/srv/{source}"
    assert f"in {expected}," in record.getMessage()


def test_a_supervised_worker_does_not_repeat_the_default_broker_warning(
    monkeypatch, caplog
) -> None:
    """modulith run prints it before it starts a worker; each worker said it again."""
    monkeypatch.setenv("MODULITH_SUPERVISOR_PID", str(os.getppid()))
    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        assert load_configuration(topology="processes").broker == "shm"

    assert caplog.records == []


def test_default_broker_warning_is_announced_once_per_boot(caplog) -> None:
    """One boot resolving the configuration repeatedly announces the default once.

    ``modulith run --topology=processes`` resolves the same configuration three
    times before the first worker starts (the CLI places the topology, then
    finds the application package, then ``Runtime.ensure_bootstrapped()``
    resolves it again), and each resolution reaches the same defaulting branch.
    Three identical warnings read as three separate problems.
    """
    import logging

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        for _ in range(3):
            assert load_configuration(topology="processes").broker == "shm"

    announced = [r for r in caplog.records if ".modulith-shm-broker.db" in r.getMessage()]
    assert len(announced) == 1, [r.getMessage() for r in announced]


def test_a_different_broker_default_is_still_announced(caplog) -> None:
    """Suppression is per decision, so a reload landing elsewhere still warns.

    The URL-inferred 'database' adapter and the SHM fallback are different
    answers to the same question; announcing one must not silence the other.
    """
    import logging

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        load_configuration(topology="processes")
        load_configuration(
            topology="processes",
            broker_options={"url": "postgresql+asyncpg://db/prod"},
        )

    messages = [r.getMessage() for r in caplog.records]
    assert any(".modulith-shm-broker.db" in m for m in messages), messages
    assert any("inferring the 'database' adapter" in m for m in messages), messages


def test_subinterpreters_without_broker_raises_not_implemented() -> None:
    """topology=subinterpreters with NO broker no longer hits the cross-process
    broker guard (that now needs an explicit memory broker) — it falls through
    to the 'not yet implemented' rejection. Pins the new error identity."""
    with pytest.raises(ConfigurationError, match="not yet implemented"):
        load_configuration(topology="subinterpreters")


def test_process_topology_with_explicit_memory_broker_refuses_to_start() -> None:
    """An explicit broker='memory' with processes topology still fails fast."""
    with pytest.raises(ConfigurationError, match="requires a cross-process broker"):
        load_configuration(topology="processes", broker="memory")


def test_subinterpreters_topology_with_memory_broker_refuses_to_start() -> None:
    """Same coupling applies to the subinterpreters topology."""
    with pytest.raises(ConfigurationError, match="requires a cross-process broker"):
        load_configuration(topology="subinterpreters", broker="memory")


def test_production_allows_implicit_shm_with_explicit_outbox() -> None:
    """The private durable SHM default is valid in production on one host."""
    cfg = load_configuration(topology="processes", production=True, outbox="postgres")
    assert cfg.broker == "shm"
    assert cfg.is_explicit("broker") is False


def test_production_with_explicit_database_broker_requires_url() -> None:
    """Production + broker='database' without a URL is refused — otherwise
    registration would invent a per-host SQLite file."""
    with pytest.raises(ConfigurationError, match="no URL"):
        load_configuration(
            topology="processes", production=True, broker="database", outbox="postgres"
        )


def test_production_with_explicit_database_broker_and_url_is_allowed() -> None:
    """Explicit broker='database' + URL in production + processes is accepted."""
    cfg = load_configuration(
        topology="processes",
        production=True,
        broker="database",
        outbox="postgres",
        broker_options={"url": "postgresql+asyncpg://db/prod"},
    )
    assert cfg.broker == "database"
    assert cfg.topology == "processes"


def test_blank_broker_name_is_rejected() -> None:
    with pytest.raises(ConfigurationError, match="non-empty"):
        load_configuration(broker="   ")


def test_process_topology_with_url_infers_database_and_redacts_credentials(caplog) -> None:
    """A legacy URL-only config selects database without logging its password."""
    import logging

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        cfg = load_configuration(
            topology="processes",
            broker_options={"url": "postgresql+asyncpg://alice:secret@db/prod"},
        )
    assert cfg.broker == "database"
    assert cfg.is_explicit("broker") is False
    joined = " ".join(r.getMessage() for r in caplog.records)
    assert "secret" not in joined
    assert "alice" not in joined
    assert "***@db" in joined


@pytest.mark.parametrize("url", ["redis://localhost:6379/0", "rediss://alice:secret@cache:6380/0"])
def test_process_topology_with_a_redis_url_and_no_broker_name_asks_for_one(url: str) -> None:
    """A broker URL infers the database adapter, which cannot use a Redis URL:
    name the broker to set instead of failing later inside SQLAlchemy."""
    with pytest.raises(ConfigurationError, match="broker = 'redis-streams'") as excinfo:
        load_configuration(topology="processes", broker_options={"url": url})

    assert "secret" not in str(excinfo.value)


def test_process_topology_with_plain_filesystem_url_infers_shm(tmp_path: Path) -> None:
    """The SHM adapter's legacy ``url`` path alias is not a database connection."""
    cfg = load_configuration(
        topology="processes",
        broker_options={"url": str(tmp_path / "broker.db")},
    )

    assert cfg.broker == "shm"
    assert cfg.broker_options["url"] == str(tmp_path / "broker.db")


def test_env_broker_url_does_not_claim_embedded_sqlite(caplog, monkeypatch) -> None:
    """MODULITH_BROKER_URL alone must not emit the embedded-SQLite-file warning."""
    import logging

    monkeypatch.setenv("MODULITH_BROKER_URL", "postgresql+asyncpg://db/prod")
    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        cfg = load_configuration(topology="processes")
    assert cfg.broker == "database"
    assert cfg.is_explicit("broker") is False
    assert not any(".modulith-shm-broker.db" in r.getMessage() for r in caplog.records)
    assert any("broker URL" in r.getMessage() for r in caplog.records)


def test_env_plain_filesystem_url_takes_precedence_over_dsn(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """The URL alias remains first in env precedence without becoming a DSN."""
    monkeypatch.setenv("MODULITH_BROKER_URL", str(tmp_path / "broker.db"))
    monkeypatch.setenv("MODULITH_BROKER_DSN", "postgresql+asyncpg://db/prod")

    cfg = load_configuration(topology="processes")

    assert cfg.broker == "shm"


def test_env_broker_dsn_infers_database(monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_BROKER_DSN", "postgresql+asyncpg://db/prod")

    cfg = load_configuration(topology="processes")

    assert cfg.broker == "database"
    assert cfg.is_explicit("broker") is False


def test_broker_options_dsn_infers_database() -> None:
    cfg = load_configuration(
        topology="processes",
        broker_options={"dsn": "postgresql+asyncpg://db/prod"},
    )

    assert cfg.broker == "database"
    assert cfg.is_explicit("broker") is False


def test_production_allows_inferred_database_with_url(monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_BROKER_URL", "postgresql+asyncpg://db/prod")

    cfg = load_configuration(topology="processes", production=True, outbox="postgres")

    assert cfg.broker == "database"
    assert cfg.is_explicit("broker") is False


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://db/prod",
        "sqlite+aiosqlite:///tmp/broker.db",
        "redis://cache:6379/0",
    ],
)
def test_explicit_shm_rejects_sqlalchemy_and_network_urls(url: str) -> None:
    with pytest.raises(ConfigurationError, match="shm"):
        load_configuration(
            topology="processes",
            broker="shm",
            broker_options={"url": url},
        )


def test_explicit_shm_accepts_plain_filesystem_url_alias(tmp_path: Path) -> None:
    cfg = load_configuration(
        topology="processes",
        broker="shm",
        broker_options={"url": str(tmp_path / "broker.db")},
    )

    assert cfg.broker_options["url"] == str(tmp_path / "broker.db")


@pytest.mark.parametrize("option", ["sqlite_path", "hint_path"])
def test_shm_path_options_reject_urls_without_touching_disk(option: str, tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    with pytest.raises(ConfigurationError, match="state_dir"):
        load_configuration(
            topology="processes",
            broker="shm",
            broker_options={"state_dir": str(state_dir), option: "sqlite+aiosqlite:///x.db"},
        )

    assert not state_dir.exists()
    assert not (tmp_path / "sqlite+aiosqlite:").exists()


@pytest.mark.parametrize("option", ["sqlite_path", "hint_path"])
def test_shm_path_options_accept_plain_relative_paths(option: str) -> None:
    cfg = load_configuration(
        topology="processes",
        broker="shm",
        broker_options={option: "sub/x.db"},
    )

    assert cfg.broker_options[option] == "sub/x.db"


def test_padded_broker_name_is_stripped() -> None:
    cfg = load_configuration(topology="processes", broker=" shm ")

    assert cfg.broker == "shm"
    assert cfg.is_explicit("broker") is True


def test_padded_memory_broker_is_rejected_for_processes_topology() -> None:
    with pytest.raises(ConfigurationError, match="memory"):
        load_configuration(topology="processes", broker=" memory ")


def test_implicit_shm_validates_canonical_path_options() -> None:
    with pytest.raises(ConfigurationError, match="state_dir"):
        load_configuration(
            topology="processes",
            broker_options={"state_dir": 42},
        )


@pytest.mark.parametrize(
    ("url", "secrets"),
    [
        ("postgresql://:passwordonly@db/prod", ("passwordonly",)),
        ("postgresql://alice:s%65cret@db/prod", ("s%65cret", "secret")),
        (
            "postgresql://db/prod?access_token=querysecret&ssl=true",
            ("querysecret",),
        ),
        (
            "postgresql://alice:usersecret@db/prod?sslmode=querysecret#fragmentsecret",
            ("alice", "usersecret", "querysecret", "fragmentsecret"),
        ),
        (
            "postgresql://alice:malformed-secret@@db/prod",
            ("alice", "malformed-secret"),
        ),
        ("host=db password=rawsecret", ("rawsecret",)),
        ("postgresql+asyncpg://app:/SECa@db/app", ("SECa",)),
        ("postgresql+asyncpg://app:8/SECa@db:5432/app", ("SECa",)),
        ("postgresql+asyncpg://app:?SECa@db/app", ("SECa",)),
    ],
)
def test_inferred_broker_warning_redacts_adversarial_urls(
    caplog, url: str, secrets: tuple[str, ...]
) -> None:
    import logging

    refused = ""
    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        try:
            load_configuration(topology="processes", broker_options={"url": url})
        except ConfigurationError as exc:
            # A URL SQLAlchemy would misread ("@@db") is refused instead of announced.
            refused = str(exc)

    joined = " ".join(record.getMessage() for record in caplog.records) + refused
    assert joined
    for secret in secrets:
        assert secret not in joined


def test_broker_url_redaction_masks_all_userinfo_the_query_and_fragment() -> None:
    redacted = _redact_broker_url(
        "postgresql://alice:password@db/prod"
        "?sslmode=verify-full&application_name=orders#client-certificate"
    )

    assert redacted == "postgresql://***@db/prod?***#***"


@pytest.mark.parametrize(
    "url",
    [
        "host=db password=secret",
        "postgresql://db:invalid-port/prod",
        "postgresql://[invalid/prod",
        "postgresql://db/prod\ninjected",
    ],
)
def test_broker_url_redaction_fails_closed_for_unparseable_input(url: str) -> None:
    assert _redact_broker_url(url) == "<redacted broker URL>"


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://app:/SECa@db/app",
        "postgresql+asyncpg://app:8/SECa@db:5432/app",
        "postgresql+asyncpg://app:?SECa@db/app",
        "redis://:97531#SECa@cache:6379/0",
        "postgresql+asyncpg://app:pw@db/app?user=SECa@corp",
    ],
)
def test_broker_url_redaction_fails_closed_for_an_at_sign_outside_the_netloc(url: str) -> None:
    """SQLAlchemy reads ``app:/SECa@db`` as password ``/SECa``; urlsplit ends
    the netloc at the ``/``, so no ``@`` is left in it to mask."""
    assert _redact_broker_url(url) == "<redacted broker URL>"


@pytest.mark.parametrize(
    ("text", "redacted"),
    [
        (
            "connect to postgresql+asyncpg://alice:TOP'SECRET@db/app failed",
            "connect to postgresql+asyncpg://***@db/app failed",
        ),
        (
            'connect to postgresql+asyncpg://alice:TOP"SECRET@db/app failed',
            "connect to postgresql+asyncpg://***@db/app failed",
        ),
        (
            "connect to postgresql+asyncpg://alice:TOP SECRET@db/app failed",
            "connect to postgresql+asyncpg://***@db/app failed",
        ),
        ("url='redis://:TOPSECRET@cache:6379/0'", "url='redis://***@cache:6379/0'"),
        ("mysql+aiomysql://alice:TOP@SECRET@db/app", "<redacted broker URL>"),
        ("see https://sqlalche.me/e/20/e3q8 for details", None),
        ("connect to redis://:TOP SECRET@cache failed", "connect to redis://***@cache failed"),
        (
            "connect to redis://:TOP SECRET@cache:6379 failed",
            "connect to redis://***@cache:6379 failed",
        ),
        (
            "connect to postgresql+asyncpg://alice:1234 5678@db/app failed",
            "connect to <redacted broker URL> failed",
        ),
        ("connect to redis://:1234 5678@cache failed", "connect to <redacted broker URL> failed"),
        (
            "connect to redis://alice:1234 5678@cache failed",
            "connect to <redacted broker URL> failed",
        ),
        ("connect to redis://my user:pw@cache failed", "connect to <redacted broker URL> failed"),
        (
            "connect to redis://:!Secret@cache:6379 failed",
            "connect to redis://***@cache:6379 failed",
        ),
    ],
)
def test_urls_in_a_message_lose_a_raw_password_whatever_it_holds(
    text: str, redacted: str | None
) -> None:
    """The userinfo runs to the last ``@`` before the host, so a raw password
    holding a quote, a space or an ``@`` is masked whole."""
    from modulith.config import _redact_urls

    assert _redact_urls(text) == (text if redacted is None else redacted)


@pytest.mark.parametrize(
    "user",
    ["admin@srv", "us?er", "u#x", "[u", "a@b?c#d"],
)
@pytest.mark.parametrize("password", ["SECa SECb", "SECa'SECb", 'SECa"SECb'])
def test_a_url_in_a_message_loses_its_password_whatever_its_user_name_holds(
    user: str, password: str
) -> None:
    """SQLAlchemy reads a raw "@", "?", "#" or "[" in a user name (Azure's
    ``admin@server`` form among them). urllib reads a "?" or "#" there as the
    start of a query or fragment, which may run on past a space, so the rest
    of the message is masked too."""
    from modulith.config import _redact_urls

    text = f"connect to postgresql+asyncpg://{user}:{password}@db/app failed"

    tail = "" if "?" in user or "#" in user else " failed"
    assert _redact_urls(text) == f"connect to <redacted broker URL>{tail}"


@pytest.mark.parametrize(
    ("text", "redacted"),
    [
        (
            "could not connect to redis://cache:6379 ; ask ops@example.com",
            "could not connect to <redacted broker URL>",
        ),
        (
            "could not connect to redis://cache:6379; ask ops@example.com",
            "could not connect to <redacted broker URL>",
        ),
        (
            "broker_url redis://cache:6379 rejected (see @REDIS_URL docs)",
            "broker_url <redacted broker URL> docs)",
        ),
        ("connect to redis://cache refused; mail ops@example.com", None),
        (
            "replica redis://primary:6379 user admin@corp failover redis://:pw@standby:6379/1",
            "replica <redacted broker URL>",
        ),
        (
            "could not connect to redis://cache:6379. Ask ops@example.com",
            "could not connect to <redacted broker URL>",
        ),
        (
            "url (redis://cache:6379) refused; contact ops@example.com",
            "url (<redacted broker URL>",
        ),
        ("redis://cache:6379! mail ops@example.com", "<redacted broker URL>"),
        (
            "redis://cache:6379 refused, see git@github.com/org/repo",
            "<redacted broker URL>",
        ),
        # A user name may start with "[", so this reads as "[2001" and a password.
        (
            "could not connect to redis://[2001:db8::1]:6379 ; ask ops@example.com",
            "could not connect to <redacted broker URL>",
        ),
        ("could not connect to redis://[2001:db8::1]:6379 refused", None),
        ("copy redis://cache to redis://:pw@standby:6379/1", "copy <redacted broker URL>"),
        (
            "redis://alice@cache is down, ping admin@corp",
            "redis://***@cache is down, ping admin@corp",
        ),
    ],
)
def test_an_at_sign_in_the_words_after_a_url_is_not_read_as_its_userinfo(
    text: str, redacted: str | None
) -> None:
    """Reading ``host:port ; ask ops@example.com`` as a userinfo would show
    the wrong host, ``redis://***@example.com``, and it cannot be told from
    ``alice:1234 5678@cache``, so the URL is masked whole up to the ``@``.
    Words with no ``:`` before the ``@`` hold no password and stay."""
    from modulith.config import _redact_urls

    assert _redact_urls(text) == (text if redacted is None else redacted)


@pytest.mark.parametrize(
    ("text", "redacted"),
    [
        (
            "connect to redis://:SECa@SECb x@cache:6379/0 failed",
            "connect to <redacted broker URL> failed",
        ),
        (
            "connect to redis://:SECa@SECb'x@cache:6379/0 failed",
            "connect to <redacted broker URL> failed",
        ),
        (
            "connect to redis://:SECa SECb/x@cache:6379/0 failed",
            "connect to redis://***@cache:6379/0 failed",
        ),
        (
            "connect to redis://:SECa SECb?x@cache:6379 failed",
            "connect to redis://***@cache:6379 failed",
        ),
        (
            "connect to redis://alice:SECa SECb#x@cache:6379 failed",
            "connect to redis://***@cache:6379 failed",
        ),
        ("redis://alice:97531 86420/x@cache:6379/0 refused", "<redacted broker URL> refused"),
        ('url="redis://alice:/SECa@cache:6379/0"', 'url="<redacted broker URL>"'),
        (
            "connect to redis://:SECa evil://SECb@cache:6379/0 failed",
            "connect to redis://***@cache:6379/0 failed",
        ),
        (
            "connect to redis://:12 evil://SECb@cache failed",
            "connect to <redacted broker URL> failed",
        ),
    ],
)
def test_a_raw_password_s_tail_is_never_shown_whatever_follows_its_first_word(
    text: str, redacted: str
) -> None:
    """A raw password may hold an ``@``, a ``/``, a ``?``, a ``#`` or even
    ``scheme://`` after a space or a quote, so the userinfo may end at any
    later ``@`` on the line: with more than one there, the URL is masked
    whole through the last."""
    from modulith.config import _redact_urls

    assert _redact_urls(text) == redacted


@pytest.mark.parametrize(
    ("text", "redacted"),
    [
        (
            "error: postgresql+psycopg://h:x/a b?x=me@box&sslpassword=SECa failed",
            "error: <redacted broker URL>",
        ),
        ("connect to redis://h:x?k=me@SECb failed", "connect to <redacted broker URL>"),
    ],
)
def test_a_port_that_is_not_a_number_then_a_query_holding_an_at_is_masked_whole(
    text: str, redacted: str
) -> None:
    """SQLAlchemy reads "x/a b?x=me" as a password and the query's tail as the host."""
    from modulith.config import _redact_urls

    assert _redact_urls(text) == redacted


@pytest.mark.parametrize(
    ("text", "redacted"),
    [
        # A query value may hold a quote, a space, an "&" or a line break.
        (
            "connect to postgresql+psycopg://app@db/app?password=SECa'SECb failed",
            "connect to postgresql+psycopg://***@db/app?***",
        ),
        (
            'connect to postgresql+psycopg://app@db/app?password=SECa"SECb failed',
            "connect to postgresql+psycopg://***@db/app?***",
        ),
        (
            "connect to postgresql+psycopg://app@db/app?password=SECa SECb failed",
            "connect to postgresql+psycopg://***@db/app?***",
        ),
        (
            "connect to postgresql+psycopg://app@db/app?password=SECa&SECb failed",
            "connect to postgresql+psycopg://***@db/app?***",
        ),
        ("redis://cache/0?password=SECa\nSECb failed", "redis://cache/0?***"),
        # ... or an "@": the URL is masked whole, its query with it.
        (
            "connect to redis://cache:6379/0?password=SECa@ SECb failed",
            "connect to <redacted broker URL>",
        ),
        ("connect to redis://cache?password=:@-\nSECb failed", "connect to <redacted broker URL>"),
        # A path may hold a space.
        (
            "Error connecting to unix:///run/my redis/r.sock?password=SECa failed",
            "Error connecting to unix:///run/my redis/r.sock?***",
        ),
        # A later URL's query is its own: the first URL's text stays shown.
        (
            "unix://cache/app then redis://alice:SECa@primary:0?host=x",
            "unix://cache/app then redis://***@primary:0?***",
        ),
        # A password may hold a line break, after a user name with a space too.
        (
            "connect to redis://:SECa\nSECb@cache:6379 failed",
            "connect to redis://***@cache:6379 failed",
        ),
        (
            "connect to postgresql+asyncpg://my user:SECa\nSECb@db.example.com failed",
            "connect to <redacted broker URL> failed",
        ),
        ("rediss://cache/app,redis://my user:SECa\nSECb@db failed", "<redacted broker URL> failed"),
        (
            "connect to redis://:SECa@x\nSECb@cache:6379 failed",
            "connect to <redacted broker URL> failed",
        ),
        # A "?" past the host with nothing after it hides nothing.
        ("connect to redis://cache:6379 refused. Is it up?", None),
    ],
)
def test_a_secret_is_masked_past_a_space_quote_ampersand_or_line_break(
    text: str, redacted: str | None
) -> None:
    from modulith.config import _redact_urls

    assert _redact_urls(text) == (text if redacted is None else redacted)


_PROCESSES_DATABASE = {"topology": "processes", "broker": "database"}
_PROCESSES_REDIS = {"topology": "processes", "broker": "redis-streams"}


@pytest.mark.parametrize(
    ("setting", "overrides", "env"),
    [
        # SQLAlchemy ends a password at its first "@" and reads the rest as the host.
        ("outbox_url", {"outbox_url": "postgresql+psycopg://app:SECa@SECb@db/app"}, {}),
        ("outbox_url", {}, {"MODULITH_OUTBOX_URL": "mysql+aiomysql://app:SECa@SECb@db/app"}),
        (
            "broker_options.url",
            {
                **_PROCESSES_DATABASE,
                "broker_options": {"url": "postgresql+asyncpg://a:SECa@SECb@h/d"},
            },
            {},
        ),
        (
            "MODULITH_BROKER_URL",
            {"topology": "processes"},
            {"MODULITH_BROKER_URL": "postgresql+psycopg://app:SECa@SECb@db/app"},
        ),
        (
            "MODULITH_BROKER_DSN",
            _PROCESSES_DATABASE,
            {"MODULITH_BROKER_DSN": "mysql+pymysql://app:SECa@SECb@db/app"},
        ),
        (
            "broker_options.dsn",
            {**_PROCESSES_DATABASE, "broker_options": {"dsn": "mysql+aiomysql://a:SECa@SECb@h/d"}},
            {},
        ),
        # SQLAlchemy ends a user name at a "/", reading it as the host.
        ("outbox_url", {"outbox_url": "postgresql+psycopg://SECa/SECb:pw@db/app"}, {}),
        # With no password, SQLAlchemy reads the host's port, path or query up
        # to the next "@" as the password, and the text after it as the host.
        (
            "outbox_url",
            {
                "outbox_url": "postgresql+asyncpg://app@127.0.0.1:5432/appdb"
                "?application_name=me@box&password=SECa"
            },
            {},
        ),
        (
            "MODULITH_BROKER_URL",
            {"topology": "processes"},
            {"MODULITH_BROKER_URL": "postgresql+psycopg://127.0.0.1:5432/app?password=SECa@SECb"},
        ),
        (
            "MODULITH_BROKER_DSN",
            _PROCESSES_DATABASE,
            {"MODULITH_BROKER_DSN": "mysql+aiomysql://app@db:3306/app?password=SECa@SECb"},
        ),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://db:5432/SECa@SECb"}, {}),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://db:x/app?password=SECa@SECb"}, {}),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://[::1]:5432/SECa@SECb"}, {}),
        (
            "broker_options.url",
            {
                **_PROCESSES_DATABASE,
                "broker_options": {"url": "postgresql+asyncpg://app@[::1]:1/d?password=SECa@SECb"},
            },
            {},
        ),
        # ... or the host and its query or fragment as the user name.
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://alice@cache?password=SECa@SECb"}, {}),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://alice@cache#SECa@SECb"}, {}),
        # The same text may be a password: a "?" with an "=" after it, in the
        # password or past its "@", or digits and a "/" or "?".
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://app:SECa?k=SECb@db/app"}, {}),
        (
            "broker_options.url",
            {
                **_PROCESSES_DATABASE,
                "broker_options": {"url": "mysql+aiomysql://app:a/b?c%3Dd@db/x"},
            },
            {},
        ),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://db:x?me@box&password=SECa"}, {}),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://db:x?me@box/app&password=SECa"}, {}),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://app:5432?SECa@db/app"}, {}),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://app:?SECa@db/app"}, {}),
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://app:5432/SECa@db/app"}, {}),
        # redis-py ends the userinfo at the first "/", "?" or "#".
        ("REDIS_URL", _PROCESSES_REDIS, {"REDIS_URL": "redis://:54321/SECb@cache:6379/0"}),
        (
            "MODULITH_BROKER_URL",
            _PROCESSES_REDIS,
            {"MODULITH_BROKER_URL": "redis://:54321?SECb@cache:6379/0"},
        ),
        (
            "broker_options.url",
            {**_PROCESSES_REDIS, "broker_options": {"url": "rediss://u:SECa#SECb@cache:6379/0"}},
            {},
        ),
        (
            "broker_options.url",
            {**_PROCESSES_REDIS, "broker_options": {"url": "unix://:SECa/SECb@/run/redis.sock"}},
            {},
        ),
    ],
)
def test_a_url_whose_driver_would_misread_its_password_is_refused_without_showing_it(
    setting: str,
    overrides: dict[str, object],
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The driver would print the part it took for the host or port in its errors."""
    monkeypatch.delenv("REDIS_URL", raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration(**overrides)

    message = str(excinfo.value)
    assert message.startswith(setting), message
    assert "percent-encode" in message.lower()
    assert [part for part in ("SECa", "SECb", "54321") if part in message] == [], message
    assert "\n" not in message


def test_a_password_sqlalchemy_reads_whole_but_could_be_misread_is_refused_as_ambiguous() -> None:
    """SQLAlchemy reads "SECa?k=SECb" whole, but "db:x?k=me@box" reads the same way."""
    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration(outbox_url="postgresql+asyncpg://app:SECa?k=SECb@db/app")

    message = str(excinfo.value)
    assert "cannot be told apart from one its driver would misread" in message, message
    assert "%3F" in message
    assert "SEC" not in message


@pytest.mark.parametrize(
    "overrides",
    [
        # SQLAlchemy ends a password at an "@" only, and a user name at a ":".
        {"outbox_url": "postgresql+asyncpg://app:a/b+c=@db/app"},
        {"outbox_url": "postgresql+asyncpg://app:p#q/r s@db/app"},
        # A "?" with no "=" after it, before the URL's own query, starts no option's value.
        {"outbox_url": "postgresql+asyncpg://app:SECa?SECb@db/app"},
        {"outbox_url": "postgresql+asyncpg://app:a=b/c?d&e@db:5432/app?ssl=require"},
        {**_PROCESSES_DATABASE, "broker_options": {"url": "mysql+aiomysql://app:a/b?c@db/app"}},
        {"outbox_url": "postgresql+asyncpg://admin@srv:pw@db/app"},
        {"outbox_url": "postgresql+asyncpg://app:SECa%40SECb@db/app"},
        {"outbox_url": "postgresql+asyncpg://app:p%3Fq@db:5432/app%3Fx"},
        {"outbox_url": "sqlite+aiosqlite:////home/me@corp/app.db"},
        {"outbox_url": "postgresql+asyncpg:///app?host=/run/postgresql&user=me@corp"},
        # A user name with neither a password nor a host: no reading puts a secret in a host.
        {
            "outbox_url": "postgresql+psycopg://app@/plaindb"
            "?host=/run/pg&application_name=me@box&password=SECa"
        },
        {"outbox_url": "postgresql+psycopg://app@?host=/run/pg&password=SECa@SECb"},
        {"outbox_url": "postgresql+psycopg://adm@srv@/app@db?host=/run/pg"},
        {**_PROCESSES_DATABASE, "broker_options": {"url": "mysql+aiomysql://app@db:3306/app"}},
        {**_PROCESSES_DATABASE, "broker_options": {"url": "mysql+aiomysql://app@[::1]/app?x=1"}},
        # urllib ends a password at the last "@" before the host.
        {**_PROCESSES_REDIS, "broker_options": {"url": "redis://:SECa@SECb@cache:6379/0"}},
        {**_PROCESSES_REDIS, "broker_options": {"url": "redis://:SECa%2FSECb@cache:6379/0"}},
        {**_PROCESSES_REDIS, "broker_options": {"url": "unix://:pw@/run/redis.sock?db=0"}},
        # A port SQLAlchemy and redis-py read as a number, or none.
        {"outbox_url": "postgresql+asyncpg://db:5432/app"},
        {"outbox_url": "postgresql+asyncpg://app:pw@[::1]:5432/app"},
        {**_PROCESSES_REDIS, "broker_options": {"url": "redis://:pw@[::1]:6379/0"}},
        # A third-party broker parses its own URL.
        {"topology": "processes", "broker": "nats", "broker_options": {"url": "nats://u:a/b@h"}},
    ],
)
def test_a_url_its_driver_reads_whole_is_accepted(overrides: dict[str, object]) -> None:
    load_configuration(**overrides)


@pytest.mark.parametrize(
    ("setting", "overrides", "env"),
    [
        # The host is missing, so SQLAlchemy and urllib read the password as the port.
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://app:SECa"}, {}),
        ("outbox_url", {}, {"MODULITH_OUTBOX_URL": "mysql+aiomysql://app:SECa/app"}),
        ("outbox_url", {"outbox_url": "postgresql+psycopg://app:SECa SECb"}, {}),
        # SQLAlchemy cannot read an empty port either.
        ("outbox_url", {"outbox_url": "postgresql+asyncpg://app:SECa@db:/app"}, {}),
        (
            "MODULITH_BROKER_URL",
            {"topology": "processes"},
            {"MODULITH_BROKER_URL": "postgresql+asyncpg://app:SECa"},
        ),
        ("REDIS_URL", _PROCESSES_REDIS, {"REDIS_URL": "redis://cache:SECa/0"}),
        (
            "broker_options.url",
            {**_PROCESSES_REDIS, "broker_options": {"url": "rediss://app:SECa"}},
            {},
        ),
        (  # The advice on how to write the URL must not repeat what stands for its scheme.
            "broker_options.url",
            {**_PROCESSES_REDIS, "broker_options": {"url": "app:SECa://cache:x/0"}},
            {},
        ),
    ],
)
def test_a_url_whose_port_is_not_a_number_is_refused_without_showing_it(
    setting: str,
    overrides: dict[str, object],
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The driver's error quotes the text it took for the port."""
    monkeypatch.delenv("REDIS_URL", raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration(**overrides)

    message = str(excinfo.value)
    assert message.startswith(setting), message
    assert "cannot be read as written: its port is not a number" in message
    assert "SEC" not in message, message


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://app:p%40w@db:5432/d%40b?options=%40x",
        "mysql+pymysql://app@db/d%40b",
        "sqlite+aiosqlite:////srv/d%40b.db",
    ],
)
def test_the_engine_url_has_its_database_name_percent_decoded_on_any_sqlalchemy(url: str) -> None:
    """SQLAlchemy 2.1 decodes "%40" in the database name and 2.0 does not,
    yet a raw "@" there is refused, so both must decode it."""
    from modulith.config import _sqlalchemy_url

    parsed = _sqlalchemy_url(url)

    assert parsed.database.endswith(("d@b", "d@b.db")), parsed.database
    assert "%" not in (parsed.password or ""), parsed.password
    assert list(parsed.query.values()) in ([], ["@x"])
    assert _sqlalchemy_url(parsed) is parsed


@pytest.mark.parametrize(
    "url", ["postgresql+asyncpg://app:SECa", "mysql+aiomysql://app:SECa SECb/app"]
)
def test_the_engine_url_names_a_port_that_is_not_a_number_without_its_text(url: str) -> None:
    import traceback

    from modulith.config import _sqlalchemy_url

    with pytest.raises(ValueError, match=r"^the URL's port is not a number$") as excinfo:
        _sqlalchemy_url(url)

    assert "SEC" not in "".join(traceback.format_exception(excinfo.value))
    # A suppressed context is still reachable from the error, by any handler that walks it.
    assert excinfo.value.__context__ is None


def _decoded_database_url() -> object:
    """A URL object holding a decoded "@" in its database name, as an engine
    built from ``_sqlalchemy_url`` holds it on any SQLAlchemy."""
    from sqlalchemy.engine import make_url

    return make_url("postgresql+asyncpg://adm@srv:SECa/b@db:5432/x").set(database="app@db")


@pytest.mark.parametrize(
    ("url", "rendered"),
    [
        (
            "postgresql+asyncpg://adm@srv:SECa/b@db:5432/app%40db?sslmode=require",
            "postgresql+asyncpg://adm%40srv:***@db:5432/app%40db?sslmode=require",
        ),
        ("decoded", "postgresql+asyncpg://adm%40srv:***@db:5432/app%40db"),
        ("sqlite+aiosqlite:////srv/a%25b c.db", "sqlite+aiosqlite:////srv/a%25b c.db"),
        ("not a url", "not a url"),
    ],
)
def test_a_rendered_url_percent_encodes_its_database_name_on_any_sqlalchemy(
    url: str, rendered: str
) -> None:
    """SQLAlchemy 2.0 renders a decoded "@" in the database name raw, where it
    would read as the end of a password; 2.1 percent-encodes it."""
    from modulith.config import _rendered_url

    assert _rendered_url(_decoded_database_url() if url == "decoded" else url) == rendered


@pytest.mark.parametrize(
    ("options", "option_name"),
    [
        ({"sqlite_synchronous": "OFF"}, "sqlite_synchronous"),
        ({"completion_mode": []}, "completion_mode"),
        ({"max_payload_bytes": 0}, "max_payload_bytes"),
        ({"max_payload_bytes": 1024**3 + 1}, "max_payload_bytes"),
        ({"max_store_bytes": True}, "max_store_bytes"),
        ({"max_store_bytes": 1024**4 + 1}, "max_store_bytes"),
        ({"shm_capacity": 0}, "shm_capacity"),
        ({"shm_capacity": 10**12}, "shm_capacity"),
        ({"batch_size": 0}, "batch_size"),
        ({"batch_size": 10**12}, "batch_size"),
        ({"dispatch_concurrency": 0}, "dispatch_concurrency"),
        ({"dispatch_concurrency": 10**12}, "dispatch_concurrency"),
        ({"max_delivery_attempts": 0}, "max_delivery_attempts"),
        ({"poll_interval_ms": float("inf")}, "poll_interval_ms"),
        ({"reclaim_stale_seconds": float("nan")}, "reclaim_stale_seconds"),
        ({"retention_age_seconds": 0}, "retention_age_seconds"),
        ({"prune_interval_seconds": -1}, "prune_interval_seconds"),
        ({"orphan_retention_seconds": 0}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": -1}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": float("inf")}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": float("nan")}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": "a day"}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": True}, "orphan_retention_seconds"),
    ],
)
def test_shm_options_are_validated_before_adapter_construction(
    options: dict[str, object],
    option_name: str,
) -> None:
    with pytest.raises(ConfigurationError, match=option_name):
        load_configuration(
            topology="processes",
            broker="shm",
            broker_options=options,
        )


def test_shm_storage_limits_accept_documented_safe_maxima() -> None:
    cfg = load_configuration(
        topology="processes",
        broker="shm",
        broker_options={
            "max_payload_bytes": 1_000_000_000,
            "max_store_bytes": 1024**4,
        },
    )

    assert cfg.broker_options["max_payload_bytes"] == 1_000_000_000
    assert cfg.broker_options["max_store_bytes"] == 1024**4


@pytest.mark.parametrize("broker", ["shm", "database", "redis-streams"])
@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"retry_backoff_base_seconds": 0}, "retry_backoff_base_seconds"),
        ({"retry_backoff_base_seconds": float("nan")}, "retry_backoff_base_seconds"),
        ({"retry_backoff_base_seconds": True}, "retry_backoff_base_seconds"),
        ({"retry_backoff_cap_seconds": "soon"}, "retry_backoff_cap_seconds"),
        ({"retry_backoff_cap_seconds": 86_401}, "retry_backoff_cap_seconds.*one day"),
    ],
)
def test_retry_backoff_options_are_validated_at_load(
    broker: str, options: dict[str, object], message: str
) -> None:
    with pytest.raises(ConfigurationError, match=message):
        load_configuration(topology="processes", broker=broker, broker_options=options)


@pytest.mark.parametrize("value", [0, -1, True, "4", 2.5])
def test_redis_dispatch_concurrency_is_validated_at_load(value: object) -> None:
    with pytest.raises(ConfigurationError, match="dispatch_concurrency must be a positive integer"):
        load_configuration(
            topology="processes",
            broker="redis-streams",
            broker_options={"dispatch_concurrency": value},
        )


@pytest.mark.parametrize("broker", ["shm", "database", "redis-streams"])
def test_retry_backoff_options_leave_the_base_and_cap_comparison_to_the_broker(
    broker: str,
) -> None:
    """MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS can still raise the 5 s default
    cap, so the loader does not reject a base above it."""
    options = {"retry_backoff_base_seconds": 6}
    cfg = load_configuration(topology="processes", broker=broker, broker_options=options)

    assert cfg.broker_options == options


def test_shm_slot_size_is_reported_as_unread_and_the_app_starts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """shm_slot_size is no longer recognized: like any other unknown option, it changes nothing."""
    import logging

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        cfg = load_configuration(
            topology="processes",
            broker="shm",
            broker_options={"shm_slot_size": "any-value"},
        )

    (record,) = caplog.records
    assert "broker_options.shm_slot_size in configure() is ignored" in record.getMessage()
    assert cfg.broker == "shm"


def test_local_broker_artifacts_are_excluded_generically() -> None:
    root = Path(__file__).parents[1]
    patterns = {"*.db-wal", "*.db-shm", "*.db-journal", "*.hints"}
    artifacts = {
        "nested/.modulith-broker.db",
        "nested/.modulith-shm-broker.db",
        "nested/custom.db-wal",
        "nested/custom.db-shm",
        "nested/custom.db-journal",
        "nested/custom.hints",
        "nested/custom.mmap",
        "nested/.custom.hints.123.tmp",
        "nested/.custom.mmap.123.tmp",
    }
    gitignore = set((root / ".gitignore").read_text(encoding="utf-8").splitlines())
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    sdist_excludes = set(pyproject["tool"]["hatch"]["build"]["targets"]["sdist"]["exclude"])

    assert patterns <= gitignore
    assert {f"**/{pattern}" for pattern in patterns} <= sdist_excludes
    ignored = subprocess.run(
        ["git", "check-ignore", "--no-index", "--stdin"],
        cwd=root,
        input="\n".join(sorted(artifacts)),
        text=True,
        capture_output=True,
        check=True,
    )
    assert set(ignored.stdout.splitlines()) == artifacts
    assert all(
        any(PurePosixPath(artifact).match(pattern) for pattern in sdist_excludes)
        for artifact in artifacts
    )


def test_production_with_explicit_redis_broker_and_processes_is_allowed() -> None:
    """The production guard keys on 'broker not explicit', not on the adapter:
    any explicitly-named broker passes it."""
    cfg = load_configuration(
        topology="processes", production=True, broker="redis-streams", outbox="postgres"
    )
    assert cfg.broker == "redis-streams"


def test_process_topology_with_real_broker_is_allowed() -> None:
    """A process topology with a non-memory broker validates clean."""
    cfg = load_configuration(topology="processes", broker="redis-streams")
    assert cfg.topology == "processes"
    assert cfg.broker == "redis-streams"


def test_single_topology_with_memory_broker_is_allowed() -> None:
    """The default single-process topology is fine on the memory broker."""
    cfg = load_configuration(topology="single")
    assert cfg.broker == "memory"


# ----- Boolean coercion (T0.3) -----------------------------------------------


def test_production_env_var_is_strict_bool_not_string(monkeypatch) -> None:
    """MODULITH_PRODUCTION=true must produce True (bool), not 'true' (str).

    Locks in correct boolean coercion: cfg.production should pass
    ``is True`` identity comparison, not just be truthy.
    """
    monkeypatch.setenv("MODULITH_PRODUCTION", "true")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")  # required in prod
    cfg = load_configuration()
    assert cfg.production is True
    assert type(cfg.production) is bool


def test_production_env_var_falsy_value_is_strict_false(monkeypatch) -> None:
    """MODULITH_PRODUCTION=false produces False (bool).

    Unrecognized values raise ConfigurationError instead of coercing to
    False — see test_garbage_boolean_env_var_raises.
    """
    monkeypatch.setenv("MODULITH_PRODUCTION", "false")
    cfg = load_configuration()
    assert cfg.production is False
    assert type(cfg.production) is bool


# ----- pyproject.toml subtable handling (T0.7) -------------------------------


def test_pyproject_outbox_subtable_maps_to_outbox_options(tmp_path: Path) -> None:
    """[tool.modulith.outbox_options] can coexist with scalar outbox."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\noutbox = "postgres"\n'
        "[tool.modulith.outbox_options]\n"
        'completion_mode = "delete"\n'
    )
    cfg = load_configuration()
    assert cfg.outbox == "postgres"
    assert cfg.outbox_options == {"completion_mode": "delete"}


def test_pyproject_subtable_outbox_is_rejected_as_legacy(tmp_path: Path) -> None:
    """Design decision 1: [tool.modulith.outbox_options] is the ONLY options
    subtable — the legacy [tool.modulith.outbox] subtable raises loudly,
    pointing at the new spelling. Contract changed by user decision 1 —
    this test previously encoded the legacy subtable mapping to
    outbox_options."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.outbox]\ncompletion_mode = "delete"\nretry_interval_seconds = 60\n'
    )
    with pytest.raises(ConfigurationError, match="outbox_options"):
        load_configuration()


def test_pyproject_workers_subtable_maps_to_workers_field(tmp_path: Path) -> None:
    """[tool.modulith.workers] populates the workers field directly."""
    (tmp_path / "pyproject.toml").write_text("[tool.modulith.workers]\ndefault = 1\nreports = 4\n")
    cfg = load_configuration()
    assert cfg.workers == {"default": 1, "reports": 4}


def test_pyproject_broker_subtable_maps_to_broker_options(tmp_path: Path) -> None:
    """[tool.modulith.broker] populates broker_options (the SPEC's broker config).

    Regression: the subtable was previously dropped (no broker_options field),
    so SPEC-documented TOML broker settings were silently ignored.
    """
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.broker]\nurl = "redis://cache:6379"\nstream_prefix = "myapp.events"\n'
    )
    cfg = load_configuration()
    assert cfg.broker_options == {
        "url": "redis://cache:6379",
        "stream_prefix": "myapp.events",
    }
    # Subtable form leaves the broker *name* at its default (set out-of-band).
    assert cfg.broker == "memory"


def test_pyproject_unknown_subtable_is_silently_dropped(tmp_path: Path) -> None:
    """Future subtables (e.g. [tool.modulith.verify]) shouldn't break bootstrap
    in older modulith versions. They're forward-compatibility space."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\noutbox = "postgres"\n'
        '[tool.modulith.verify]\nmode = "ratchet"\n'
        "[tool.modulith.unknown_future_feature]\nflag = true\n"
    )
    cfg = load_configuration()
    assert cfg.outbox == "postgres"


def test_pyproject_with_only_empty_subtables_uses_defaults(tmp_path: Path) -> None:
    """Regression: this repo's own pyproject.toml has [tool.modulith.verify],
    [tool.modulith.outbox_options], [tool.modulith.workers] with all keys
    commented out. The resulting empty subtables must not break bootstrap.
    (Updated per user decision 1: the legacy [tool.modulith.outbox] spelling
    is now rejected, so the empty-subtable case uses outbox_options.)"""
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n[tool.modulith.verify]\n"
        "[tool.modulith.outbox_options]\n[tool.modulith.workers]\n"
    )
    cfg = load_configuration()
    assert cfg.outbox == "memory"
    assert cfg.outbox_options == {}
    assert cfg.workers == {}


# ----- loud TOML errors, subtable contract ------------------------------------


def test_scalar_and_subtable_outbox_collision_is_loud(tmp_path: Path) -> None:
    """The documented scalar+subtable dup-key collision is LOUD.

    TOML forbids `outbox = "postgres"` plus `[tool.modulith.outbox]` in one
    file (duplicate key). tomllib raises TOMLDecodeError; that must surface
    as ConfigurationError — not silently reset production=true to False.
    """
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n"
        'package = "myapp"\n'
        "production = true\n"
        'outbox = "postgres"\n'
        "\n"
        "[tool.modulith.outbox]\n"
        'completion_mode = "immediate"\n'
    )
    with pytest.raises(ConfigurationError, match=r"pyproject\.toml") as exc_info:
        load_configuration()
    assert "[tool.modulith.outbox_options]" in str(exc_info.value)


def test_a_toml_error_about_anything_else_carries_no_note_about_outbox_keys(
    tmp_path: Path,
) -> None:
    """A missing quote used to come with advice about the outbox subtable."""
    (tmp_path / "pyproject.toml").write_text("[tool.modulith]\nbroker = redis-streams\n")
    with pytest.raises(ConfigurationError) as exc_info:
        load_configuration()

    message = str(exc_info.value)
    assert message.endswith("Invalid value (at line 2, column 10)")
    assert "outbox" not in message


def test_broker_and_broker_options_subtables_together_raise(tmp_path: Path) -> None:
    """Both broker-options spellings in one file must not silently overwrite
    each other — whichever came last used to win with zero warning."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.broker]\nurl = "redis://a:6379"\n'
        '[tool.modulith.broker_options]\nstream_prefix = "myapp.events"\n'
    )
    with pytest.raises(ConfigurationError, match="broker_options"):
        load_configuration()


def test_misspelled_subtable_raises_did_you_mean(tmp_path: Path) -> None:
    """A typo of a real subtable ([tool.modulith.worker] for workers) must
    raise loudly, not be silently dropped as forward-compat."""
    (tmp_path / "pyproject.toml").write_text("[tool.modulith.worker]\ndefault = 1\n")
    with pytest.raises(ConfigurationError, match="workers"):
        load_configuration()


def test_scalar_field_written_as_subtable_raises(tmp_path: Path) -> None:
    """A scalar option written as a table is user error, not forward-compat
    space — reject it loudly."""
    (tmp_path / "pyproject.toml").write_text('[tool.modulith.package]\nname = "myapp"\n')
    with pytest.raises(ConfigurationError, match="package"):
        load_configuration()


def test_verify_subtable_stays_reserved_noop(tmp_path: Path) -> None:
    """[tool.modulith.verify] remains a documented forward-compat no-op."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\noutbox = "postgres"\n[tool.modulith.verify]\nmode = "ratchet"\n'
    )
    cfg = load_configuration()
    assert cfg.outbox == "postgres"


def test_verify_disabled_rules_is_parsed_into_configuration(tmp_path: Path) -> None:
    """[tool.modulith.verify].disabled_rules lands on verify_disabled_rules.

    Other keys in the same subtable (e.g. mode) stay a documented no-op.
    """
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\nmode = "ratchet"\n'
        'disabled_rules = ["use-contracts", "data-ownership"]\n'
    )
    cfg = load_configuration()
    assert cfg.verify_disabled_rules == ("use-contracts", "data-ownership")


def test_verify_disabled_rules_rejects_non_string_entries(tmp_path: Path) -> None:
    """A non-string rule name must raise, not silently pass through."""
    (tmp_path / "pyproject.toml").write_text("[tool.modulith.verify]\ndisabled_rules = [1, 2]\n")
    with pytest.raises(ConfigurationError, match="disabled_rules"):
        load_configuration()


def test_verify_disabled_rules_rejects_non_list(tmp_path: Path) -> None:
    """A scalar disabled_rules (forgot the brackets) must raise."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = "use-contracts"\n'
    )
    with pytest.raises(ConfigurationError, match="disabled_rules"):
        load_configuration()


def test_verify_disabled_rules_defaults_to_empty(tmp_path: Path) -> None:
    """No [tool.modulith.verify] table at all leaves the default empty tuple."""
    cfg = load_configuration()
    assert cfg.verify_disabled_rules == ()


def test_cli_verify_honors_disabled_rules_from_pyproject(make_fake_app, monkeypatch, tmp_path):
    """End-to-end: `modulith verify` skips a rule named in disabled_rules."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": "from fakeapp.inventory._internal import secret\n",
            "inventory": "",
        },
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )

    without_setting = runner.invoke(app, ["verify"])
    assert without_setting.exit_code == 1, without_setting.output
    assert "no-internal-imports" in without_setting.output

    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = ["no-internal-imports"]\n'
    )

    from modulith.runtime import _runtime

    _runtime._reset_for_testing()
    with_setting = runner.invoke(app, ["verify"])
    assert with_setting.exit_code == 0, with_setting.output
    assert "no-internal-imports" not in with_setting.output


# ----- dict-typed field validation --------------------------------------------


def test_scalar_outbox_options_in_pyproject_raises(tmp_path: Path) -> None:
    """outbox_options = "string" (forgot the table header) must be rejected
    at load time, not crash later with AttributeError on .get()."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\noutbox_options = "this-should-be-a-table-not-a-string"\n'
    )
    with pytest.raises(ConfigurationError, match="table"):
        load_configuration()


def test_scalar_workers_kwarg_raises() -> None:
    """The dict-typed check also guards explicit kwargs."""
    with pytest.raises(ConfigurationError, match="table"):
        load_configuration(workers=3)


def test_scalar_broker_options_kwarg_raises() -> None:
    """broker_options gets the same dict type check."""
    with pytest.raises(ConfigurationError, match="table"):
        load_configuration(broker_options="redis://x")


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("max_stream_len", 0),
        ("dlq_max_stream_len", True),
        ("poll_block_ms", 0),
        ("reclaim_min_idle_ms", -1),
        ("max_delivery_attempts", 0),
    ],
)
def test_redis_broker_delivery_options_must_be_positive_integers(
    option: str, value: object
) -> None:
    """Safety-critical Redis delivery settings fail before worker startup."""
    with pytest.raises(ConfigurationError, match=option):
        load_configuration(broker="redis-streams", broker_options={option: value})


@pytest.mark.parametrize("option", ["max_stream_len", "dlq_max_stream_len"])
def test_redis_stream_caps_are_bounded_by_redis_integer_range(option: str) -> None:
    """XADD MAXLEN answers a value above 2**63-1 with "out of range"."""
    limit = 2**63 - 1
    assert load_configuration(
        broker="redis-streams", broker_options={option: limit}
    ).broker_options == {option: limit}
    with pytest.raises(ConfigurationError, match=rf"{option}.*at most {limit}"):
        load_configuration(broker="redis-streams", broker_options={option: limit + 1})


@pytest.mark.parametrize(
    ("broker", "typo", "suggestion"),
    [
        ("database", "no_subscriber_polcy", "no_subscriber_policy"),
        ("database", "urll", "url"),
        ("shm", "state_dirr", "state_dir"),
        ("shm", "max_store_byts", "max_store_bytes"),
        ("redis-streams", "max_stream_length", "max_stream_len"),
    ],
)
def test_misspelled_builtin_broker_option_is_reported_with_a_hint(
    tmp_path: Path, broker: str, typo: str, suggestion: str
) -> None:
    """A misspelled key is dropped and the broker runs on its default, so the start
    says which key and what it resembles."""
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\nbroker = "{broker}"\n\n[tool.modulith.broker_options]\n{typo} = "x"\n'
    )
    assert re.search(rf"{typo}.*Did you mean '{suggestion}'", _ignored(load_configuration()))


def test_inferred_shm_broker_reports_a_misspelled_option() -> None:
    cfg = load_configuration(topology="processes", broker_options={"state_dirr": "/tmp/x"})
    assert "state_dirr" in _ignored(cfg)


def test_third_party_broker_options_are_not_checked() -> None:
    cfg = load_configuration(broker="nats", broker_options={"servers": ["nats://n1"]})
    assert cfg.broker_options == {"servers": ["nats://n1"]}


@pytest.mark.parametrize(
    ("pyproject", "env", "broker"),
    [
        (  # shm tuning, inferred shm; the deploy names the database broker
            'topology = "processes"\n\n[tool.modulith.broker_options]\n'
            'hint_path = "b.hints"\nshm_capacity = 64\nmax_store_bytes = 1048576\n',
            {"MODULITH_BROKER": "database", "MODULITH_BROKER_URL": "sqlite+aiosqlite:///b.db"},
            "database",
        ),
        (  # the same tuning; a deploy URL alone infers the database broker
            'topology = "processes"\n\n[tool.modulith.broker_options]\n'
            'hint_path = "b.hints"\nshm_capacity = 64\n',
            {"MODULITH_BROKER_URL": "postgresql+asyncpg://u:p@db/app"},
            "database",
        ),
        (  # redis tuning; the deploy switches to the database broker
            'broker = "redis-streams"\n\n[tool.modulith.broker_options]\n'
            'url = "redis://r:6379"\nstream_prefix = "app"\nreclaim_min_idle_ms = 5000\n',
            {"MODULITH_BROKER": "database", "MODULITH_BROKER_URL": "sqlite+aiosqlite:///b.db"},
            "database",
        ),
        (  # a third-party broker's options; a developer runs the shm broker
            'broker = "kafka"\n\n[tool.modulith.broker_options]\nbootstrap_servers = "k:9092"\n',
            {"MODULITH_BROKER": "shm", "MODULITH_TOPOLOGY": "processes"},
            "shm",
        ),
    ],
)
def test_broker_options_tuned_for_the_configured_broker_load_when_env_switches_it(
    tmp_path: Path, monkeypatch, pyproject: str, env: dict[str, str], broker: str
) -> None:
    """The keys were checked against the broker selected after environment
    variables apply, so a deploy that switches brokers by environment variable,
    as DEPLOYMENT.md shows, failed at startup on options tuned for the one
    pyproject.toml configures."""
    (tmp_path / "pyproject.toml").write_text(f"[tool.modulith]\n{pyproject}")
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    assert load_configuration().broker == broker


def test_broker_options_naming_no_broker_are_checked_against_every_builtin_one(
    tmp_path: Path, monkeypatch
) -> None:
    """Options whose own source selects no broker cannot be checked against the
    broker they were written for, so a key no built-in broker reads is reported."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.broker_options]\nhint_path = "b.hints"\nstate_dirr = "/tmp/s"\n'
    )
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")

    assert re.search(r"state_dirr.*Did you mean 'state_dir'", _ignored(load_configuration()))


@pytest.mark.parametrize(
    ("subtable", "env", "overrides"),
    [
        (  # SPEC §10.2: the options in [tool.modulith.broker], the name from MODULITH_BROKER
            '[tool.modulith.broker]\nurl = "redis://r:6379"\nstream_prefix = "app"\n',
            {"MODULITH_BROKER": "redis-streams"},
            {},
        ),
        (  # the same, the name from configure(broker=...)
            '[tool.modulith.broker]\nurl = "redis://r:6379"\nmax_stream_len = 50000\n',
            {},
            {"broker": "redis-streams"},
        ),
        (  # DEPLOYMENT.md "B. Redis Streams Broker": the URL and the name in the environment
            "[tool.modulith.broker_options]\npoll_block_ms = 1000\nreclaim_min_idle_ms = 60000\n",
            {"MODULITH_BROKER": "redis-streams", "REDIS_URL": "redis://r:6379"},
            {},
        ),
    ],
)
def test_redis_options_load_when_pyproject_sets_processes_topology_but_no_broker(
    tmp_path: Path, monkeypatch, subtable: str, env: dict[str, str], overrides: dict[str, str]
) -> None:
    """The keys were checked against the broker pyproject.toml's topology and URL
    would infer, database or shm, so the documented Redis setups failed at
    startup naming a broker nobody runs."""
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\ntopology = "processes"\n\n{subtable}'
    )
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    assert load_configuration(**overrides).broker == "redis-streams"


def test_misspelled_option_is_reported_when_pyproject_sets_processes_topology_but_no_broker(
    tmp_path: Path, monkeypatch
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\ntopology = "processes"\n\n'
        '[tool.modulith.broker]\nurl = "redis://r:6379"\nstream_prefx = "app"\n'
    )
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")

    assert re.search(r"stream_prefx.*Did you mean 'stream_prefix'", _ignored(load_configuration()))


def test_configure_broker_options_are_checked_against_the_broker_pyproject_names(
    tmp_path: Path,
) -> None:
    """The same key in pyproject.toml's own broker_options is reported, so passing it
    through configure() must not slip it past the broker pyproject.toml names."""
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\nbroker = "database"\n')

    cfg = load_configuration(broker_options={"url": "sqlite+aiosqlite:///b.db", "pool_sze": 5})
    assert re.search(r"pool_sze in configure\(\).*Did you mean 'pool_size'", _ignored(cfg))


def test_each_option_of_another_builtin_broker_is_ignored_with_one_warning(
    tmp_path: Path, caplog
) -> None:
    """The README sets state_dir for the default broker and then swaps in Redis,
    so refusing every key Redis does not read stopped that app from starting."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\nbroker = "redis-streams"\n\n[tool.modulith.broker_options]\n'
        'state_dir = "/srv/state"\nshm_capacity = 64\nstream_prefix = "app"\n'
    )
    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        cfg = load_configuration()
        load_configuration()

    assert cfg.broker == "redis-streams"
    capacity, state_dir = [record.getMessage() for record in caplog.records]
    assert "broker_options.shm_capacity" in capacity
    assert "broker_options.state_dir" in state_dir


@pytest.mark.parametrize("named", ["", 'broker = "redis-streams"\n'])
def test_an_option_the_running_or_the_configured_broker_reads_is_not_reported(
    tmp_path: Path, monkeypatch, caplog, named: str
) -> None:
    """One options table serves Redis in production and shm on a laptop."""
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\n{named}topology = "processes"\n\n[tool.modulith.broker_options]\n'
        'state_dir = "/srv/state"\n' + ('stream_prefix = "app"\n' if named else "")
    )
    monkeypatch.setenv("MODULITH_BROKER", "shm")
    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        assert load_configuration().broker == "shm"

    assert caplog.records == []


@pytest.mark.parametrize(
    ("broker", "typo"),
    [("redis-streams", "poll_intervl_ms"), ("shm", "max_stream_lenn")],
)
def test_a_typo_of_another_broker_s_option_suggests_no_other_setting(
    broker: str, typo: str
) -> None:
    """poll_block_ms was suggested for poll_interval_ms, a different setting."""
    ignored = _ignored(load_configuration(broker=broker, broker_options={typo: 50}))
    assert typo in ignored
    assert "Did you mean" not in ignored


@pytest.mark.parametrize(
    ("broker", "options"),
    [
        ("database", {"url": "sqlite+aiosqlite:///b.db", "schema": "m", "retention_count": 5}),
        ("shm", {"state_dir": "/tmp/s", "shm_capacity": 1024, "prune_interval_seconds": 0}),
        ("redis-streams", {"url": "redis://r:6379", "stream_prefix": "p", "poll_block_ms": 5}),
    ],
)
def test_documented_builtin_broker_options_load(broker: str, options: dict[str, object]) -> None:
    assert load_configuration(broker=broker, broker_options=options).broker_options == options


@pytest.mark.parametrize(
    ("overrides", "typo", "suggestion"),
    [
        ({"broker": "database"}, "MODULITH_BROKER_URLL", "MODULITH_BROKER_URL"),
        ({"topology": "processes"}, "MODULITH_BROKER_STATE_DIRR", "MODULITH_BROKER_STATE_DIR"),
        (
            {"broker": "redis-streams"},
            "MODULITH_BROKER_STREAM_PREFX",
            "MODULITH_BROKER_STREAM_PREFIX",
        ),
        ({"broker": "database"}, "MODULITH_BROKER_url", "MODULITH_BROKER_URL"),
    ],
)
def test_misspelled_builtin_broker_env_var_is_reported_with_a_hint(
    monkeypatch, overrides: dict[str, str], typo: str, suggestion: str
) -> None:
    """Built-in brokers read each option from MODULITH_BROKER_<OPTION>, so a
    misspelled name is dropped and the broker runs on its default."""
    monkeypatch.setenv(typo, "sqlite+aiosqlite:///b.db")

    ignored = _ignored(load_configuration(**overrides))
    assert re.search(rf"{typo} is ignored.*Did you mean '{suggestion}'", ignored)


@pytest.mark.parametrize("marker", ["1", "0", " ", "not-a-pid", "parent"])
def test_a_broker_env_typo_is_reported_unless_the_supervisor_is_the_parent(
    monkeypatch, caplog, marker: str
) -> None:
    """Only a worker that ``modulith run`` started leaves it out; the marker
    leaking into another process (one a worker spawns, a shell opened from it)
    must not silence a typo there."""
    monkeypatch.setenv("MODULITH_BROKER_URLL", "sqlite+aiosqlite:///b.db")
    parent = str(os.getppid())
    monkeypatch.setenv("MODULITH_SUPERVISOR_PID", parent if marker == "parent" else marker)

    with caplog.at_level(logging.WARNING, logger="modulith.config"):
        assert load_configuration(broker="database").broker == "database"
    assert ("MODULITH_BROKER_URLL" in caplog.text) == (marker != "parent")


@pytest.mark.parametrize(
    ("overrides", "name", "value"),
    [
        # a third-party broker may read its own options from these names
        ({"broker": "nats"}, "MODULITH_BROKER_URLL", "nats://n1"),
        # workers receive every built-in broker's options under these names
        ({"broker": "database"}, "MODULITH_BROKER_HINT_PATH", "/srv/b.hints"),
        # a name close to no option stays free, as an unknown subtable does
        ({"broker": "database"}, "MODULITH_BROKER_KAFKA_TOPIC", "events"),
        # Redis reads poll_block_ms from broker_options only, under any spelling
        ({"broker": "redis-streams"}, "MODULITH_BROKER_POLL_BLOCK_MSS", "50"),
        # a typo of another broker's option is as harmless as the option itself
        ({"broker": "shm"}, "MODULITH_BROKER_MAX_STREAM_LENN", "50"),
        # blank counts as unset
        ({"broker": "database"}, "MODULITH_BROKER_URLL", " "),
    ],
)
def test_broker_env_vars_that_are_no_builtin_typo_load(
    monkeypatch, overrides: dict[str, str], name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)

    assert load_configuration(**overrides).broker == overrides["broker"]


@pytest.mark.parametrize("broker", ["database", "shm", "redis-streams"])
def test_consumer_group_env_var_is_reported_as_removed(monkeypatch, broker: str) -> None:
    """The hint pointed to MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS, a
    database-only option with another meaning, instead of saying that 0.11.0
    removed consumer_group."""
    monkeypatch.setenv("MODULITH_BROKER_CONSUMER_GROUP", "workers")

    ignored = _ignored(load_configuration(broker=broker))
    assert re.search(r"CONSUMER_GROUP.*removed in 0\.11\.0", ignored)
    assert "EXPECTED_CONSUMER_GROUPS" not in ignored


def test_consumer_group_broker_option_is_reported_as_removed(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\nbroker = "database"\n\n'
        '[tool.modulith.broker_options]\nconsumer_group = "workers"\n'
    )

    ignored = _ignored(load_configuration())
    assert re.search(r"consumer_group.*removed in 0\.11\.0", ignored)
    assert "Did you mean" not in ignored


def test_options_naming_no_broker_get_no_hint_the_running_broker_would_ignore(
    tmp_path: Path, monkeypatch
) -> None:
    """The broker those options were written for is unknown, so poll_interval_ms,
    which the running one does not read, is no advice."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\ntopology = "processes"\n\n'
        "[tool.modulith.broker_options]\npoll_intervl_ms = 50\n"
    )
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")

    ignored = _ignored(load_configuration())
    assert "poll_intervl_ms" in ignored
    assert "Did you mean" not in ignored


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("sqlite_synchronous", "OFF"),
        ("completion_mode", "immediate"),
        ("no_subscriber_policy", "ignore"),
        ("orphan_replay_policy", "bogus"),
        ("busy_timeout_ms", 0),
        ("busy_timeout_ms", True),
        ("pool_pre_ping", "false"),
        ("pool_pre_ping", 1),
        ("no_subscriber_wait_timeout_seconds", 0),
        ("no_subscriber_wait_poll_interval_ms", float("nan")),
        ("orphan_retention_seconds", -1),
        ("expected_consumer_groups", ["not", "a", "dict"]),
        ("expected_consumer_groups", {"orders": []}),
        ("expected_consumer_groups", {"": ["group-a"]}),
        ("expected_consumer_groups", {"database:": ["group-a"]}),
        ("expected_consumer_groups", {" database: ": ["group-a"]}),
        ("schema", "bad-name"),
        ("schema", "1leading_digit"),
        ("schema", ""),
        ("schema", "valid_name\n"),
    ],
)
def test_database_broker_options_are_validated_before_adapter_construction(
    option: str, value: object
) -> None:
    """Database broker options fail at config-load time, not at bootstrap
    (parity with the shm/redis brokers' load-time validators)."""
    with pytest.raises(ConfigurationError, match=option):
        load_configuration(broker="database", broker_options={option: value})


def test_database_broker_options_accept_documented_valid_values() -> None:
    cfg = load_configuration(
        broker="database",
        broker_options={
            "sqlite_synchronous": "FULL",
            "completion_mode": "mark",
            "no_subscriber_policy": "wait",
            "orphan_replay_policy": "first_groups",
            "busy_timeout_ms": 5000,
            "pool_pre_ping": False,
            "no_subscriber_wait_timeout_seconds": 30.0,
            "no_subscriber_wait_poll_interval_ms": 100.0,
            "orphan_retention_seconds": 86400.0,
            "expected_consumer_groups": {"orders": ["billing", "shipping"]},
            "schema": "mod_test",
        },
    )

    assert cfg.broker == "database"
    assert cfg.broker_options["completion_mode"] == "mark"
    assert cfg.broker_options["schema"] == "mod_test"
    assert cfg.broker_options["pool_pre_ping"] is False


@pytest.mark.parametrize("value", ["false", "yes", 0, None])
def test_broker_and_outbox_pool_pre_ping_must_be_true_or_false(value: object) -> None:
    with pytest.raises(
        ConfigurationError, match=r"broker_options\.pool_pre_ping must be true or false"
    ):
        load_configuration(broker="database", broker_options={"pool_pre_ping": value})
    with pytest.raises(
        ConfigurationError, match=r"outbox_options\.pool_pre_ping must be true or false"
    ):
        load_configuration(outbox_options={"pool_pre_ping": value})


@pytest.mark.parametrize("key", [" orders.Placed ", "database:orders.Placed", " database: orders "])
def test_database_broker_accepts_expected_consumer_groups_keys_a_target_could_carry(
    key: str,
) -> None:
    """The broker strips a key and drops a leading ``database:`` as consumer targets are
    normalized, so config load must not reject what the broker accepts."""
    cfg = load_configuration(
        broker="database", broker_options={"expected_consumer_groups": {key: ["billing"]}}
    )

    assert cfg.broker == "database"


# ----- env var handling -------------------------------------------------------


def test_empty_string_env_vars_are_documented_as_unset(monkeypatch) -> None:
    """MODULITH_X="" (e.g. from a CI template with a missing source
    variable) is treated as unset by documented contract — the field keeps
    its default and is NOT marked explicit."""
    monkeypatch.setenv("MODULITH_PACKAGE", "")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "")
    monkeypatch.setenv("MODULITH_OUTBOX", "")
    cfg = load_configuration()
    assert cfg.package is None
    assert cfg.topology == "single"
    assert cfg.outbox == "memory"
    assert not cfg.is_explicit("package")
    assert not cfg.is_explicit("topology")
    assert not cfg.is_explicit("outbox")


def test_whitespace_only_env_vars_are_treated_as_unset(monkeypatch) -> None:
    """MODULITH_X="   " must follow the same unset contract as "" (see
    test_empty_string_env_vars_are_documented_as_unset) — a templated
    deployment can render a blank value with surrounding whitespace just as
    easily as a truly empty string, and _env_bool already strips before
    comparing. Without stripping, package/outbox had no secondary format
    guard to catch it (unlike broker's dedicated blank-string check)."""
    monkeypatch.setenv("MODULITH_PACKAGE", "   ")
    monkeypatch.setenv("MODULITH_OUTBOX", "   ")
    cfg = load_configuration()
    assert cfg.package is None
    assert cfg.outbox == "memory"
    assert not cfg.is_explicit("package")
    assert not cfg.is_explicit("outbox")


def test_empty_production_env_var_is_unset_not_false(monkeypatch) -> None:
    """MODULITH_PRODUCTION="" = unset (documented)."""
    monkeypatch.setenv("MODULITH_PRODUCTION", "")
    cfg = load_configuration()
    assert cfg.production is False
    assert not cfg.is_explicit("production")


def test_garbage_boolean_env_var_raises(monkeypatch) -> None:
    """A non-empty unrecognized boolean value must raise ConfigurationError,
    not silently coerce to False — a typo like 'ture' would otherwise flip
    the production safety check off."""
    monkeypatch.setenv("MODULITH_PRODUCTION", "ture")
    with pytest.raises(ConfigurationError, match="MODULITH_PRODUCTION"):
        load_configuration()


def test_garbage_auto_discover_env_var_raises(monkeypatch) -> None:
    """Strict boolean parsing applies to every boolean env var."""
    monkeypatch.setenv("MODULITH_AUTO_DISCOVER", "banana")
    with pytest.raises(ConfigurationError, match="MODULITH_AUTO_DISCOVER"):
        load_configuration()


def test_boolean_env_var_accepts_explicit_false_words(monkeypatch) -> None:
    """0/false/no parse to explicit False."""
    for value in ("0", "no", "FALSE", " false "):
        monkeypatch.setenv("MODULITH_PRODUCTION", value)
        cfg = load_configuration()
        assert cfg.production is False, f"expected False for {value!r}"
        assert cfg.is_explicit("production"), f"expected explicit for {value!r}"


# ----- unshipped subinterpreters topology -------------------------------------


def test_subinterpreters_topology_is_rejected_as_unimplemented() -> None:
    """SPEC/ROADMAP declare subinterpreters unshipped, but config
    resolution accepted it and the CLI routed it through the real process
    supervisor. It must fail loudly even with a valid cross-process broker."""
    with pytest.raises(ConfigurationError, match="not yet implemented"):
        load_configuration(topology="subinterpreters", broker="redis-streams")


# ----- Validated public configuration contracts ------------------------------


def test_reads_subscription_and_actuator_configuration(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\nsubscription_source = "config"\nactuator_mode = "token"\n'
        "[tool.modulith.subscriptions]\n"
        'orders = ["redis-streams:orders", "amqp:events:orders"]\n'
        "[tool.modulith.broker_options]\n"
        'future_broker_key = "preserved"\n'
        "[tool.modulith.outbox_options]\n"
        "dead_letter_after_attempts = 42\n"
    )

    cfg = load_configuration()

    assert cfg.subscription_source == "config"
    assert cfg.subscriptions == {"orders": ["redis-streams:orders", "amqp:events:orders"]}
    assert cfg.actuator_mode == "token"
    assert cfg.broker_options == {"future_broker_key": "preserved"}
    assert cfg.outbox_options == {"dead_letter_after_attempts": 42}


def test_subscription_and_actuator_environment_variables(monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_SUBSCRIPTION_SOURCE", "listener")
    monkeypatch.setenv("MODULITH_ACTUATOR_MODE", "disabled")

    cfg = load_configuration()

    assert cfg.subscription_source == "listener"
    assert cfg.actuator_mode == "disabled"


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("subscription_source", "database"),
        ("actuator_mode", "private"),
    ],
)
def test_enum_configuration_rejects_unknown_values(field_name: str, value: str) -> None:
    with pytest.raises(ConfigurationError, match=field_name):
        load_configuration(**{field_name: value})


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("package", 1),
        ("contracts_module", False),
        ("outbox", 1),
        ("topology", True),
        ("broker", False),
        ("subscription_source", False),
        ("actuator_mode", 1),
        ("auto_discover", 1),
        ("production", 0),
        ("observability", "auto"),
        ("verify_manifests", 1),
    ],
)
def test_scalar_configuration_requires_declared_types(field_name: str, value: object) -> None:
    with pytest.raises(ConfigurationError, match=field_name):
        load_configuration(**{field_name: value})


@pytest.mark.parametrize(
    ("toml_text", "expected"),
    [
        ('tool = "not-a-table"\n', "tool"),
        ('[tool]\nmodulith = "not-a-table"\n', "tool.modulith"),
    ],
)
def test_pyproject_parent_sections_must_be_tables(
    tmp_path: Path, toml_text: str, expected: str
) -> None:
    (tmp_path / "pyproject.toml").write_text(toml_text)

    with pytest.raises(ConfigurationError, match=expected):
        load_configuration()


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("outbox_options", []),
        ("broker_options", "redis://cache"),
        ("workers", []),
        ("subscriptions", []),
    ],
)
def test_table_configuration_requires_mappings(field_name: str, value: object) -> None:
    with pytest.raises(ConfigurationError, match=field_name):
        load_configuration(**{field_name: value})


@pytest.mark.parametrize(
    "workers",
    [
        {1: 1},
        {"orders": 0},
        {"orders": -1},
        {"orders": 1.5},
        {"orders": True},
    ],
)
def test_workers_require_string_keys_and_positive_integer_counts(
    workers: dict[object, object],
) -> None:
    with pytest.raises(ConfigurationError, match="workers"):
        load_configuration(workers=workers)


@pytest.mark.parametrize(
    "subscriptions",
    [
        {1: ["redis-streams:orders"]},
        {"orders": ("redis-streams:orders",)},
        {"orders": [1]},
        {"orders": [""]},
        {"orders": ["redis-streams"]},
        {"orders": [":orders"]},
        {"orders": ["redis-streams:"]},
    ],
)
def test_subscriptions_require_string_keys_and_broker_target_lists(
    subscriptions: dict[object, object],
) -> None:
    with pytest.raises(ConfigurationError, match="subscriptions"):
        load_configuration(subscriptions=subscriptions)


def test_scalar_typo_includes_suggestion() -> None:
    with pytest.raises(ConfigurationError, match="subscription_source"):
        load_configuration(subscription_sorce="manifest")


def test_subtable_typo_includes_suggestion(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.subscription]\norders = ["redis-streams:orders"]\n'
    )

    with pytest.raises(ConfigurationError, match="subscriptions"):
        load_configuration()


def test_subtable_typo_of_scalar_includes_suggestion(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[tool.modulith.actuator_mod]\nvalue = "disabled"\n')

    with pytest.raises(ConfigurationError, match="actuator_mode"):
        load_configuration()


# ----- outbox_options claim-strategy validation -------------------------------


def test_pyproject_outbox_options_claim_defaults(tmp_path: Path) -> None:
    """An empty (or claim-silent) [tool.modulith.outbox_options] is valid —
    claim_strategy/claim_lease_seconds/claim_batch_size are optional; the
    runtime default (lease / 60.0 / 100) applies where they consume it."""
    (tmp_path / "pyproject.toml").write_text("[tool.modulith.outbox_options]\n")
    cfg = load_configuration()
    assert cfg.outbox_options == {}


@pytest.mark.parametrize("strategy", ["lease", "advisory_lock", "none"])
def test_pyproject_outbox_options_accepts_valid_claim_strategy(
    tmp_path: Path, strategy: str
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith.outbox_options]\nclaim_strategy = "{strategy}"\n'
    )
    cfg = load_configuration()
    assert cfg.outbox_options == {"claim_strategy": strategy}


def test_pyproject_outbox_options_rejects_invalid_claim_strategy(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.outbox_options]\nclaim_strategy = "optimistic"\n'
    )
    with pytest.raises(ConfigurationError, match="claim_strategy"):
        load_configuration()


@pytest.mark.parametrize("value", [0, -1.0, float("inf"), float("nan"), "60", True])
def test_pyproject_outbox_options_rejects_invalid_claim_lease_seconds(
    tmp_path: Path, value: object
) -> None:
    (tmp_path / "pyproject.toml").write_text("[tool.modulith.outbox_options]\n")
    with pytest.raises(ConfigurationError, match="claim_lease_seconds"):
        load_configuration(outbox_options={"claim_lease_seconds": value})


def test_pyproject_outbox_options_accepts_valid_claim_lease_seconds() -> None:
    cfg = load_configuration(outbox_options={"claim_lease_seconds": 45.5})
    assert cfg.outbox_options == {"claim_lease_seconds": 45.5}


@pytest.mark.parametrize("value", [86_400.5, 86_401, 1e12])
def test_claim_lease_seconds_above_the_cap_is_rejected(tmp_path: Path, value: float) -> None:
    (tmp_path / "pyproject.toml").write_text(
        f"[tool.modulith.outbox_options]\nclaim_lease_seconds = {value!r}\n"
    )
    with pytest.raises(ConfigurationError, match=r"outbox_options\.claim_lease_seconds.*86400"):
        load_configuration()


@pytest.mark.parametrize("value", [0.03, 86_400, 86_400.0])
def test_claim_lease_seconds_from_milliseconds_up_to_one_day_is_accepted(
    tmp_path: Path, value: float
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        f"[tool.modulith.outbox_options]\nclaim_lease_seconds = {value!r}\n"
    )
    assert load_configuration().outbox_options == {"claim_lease_seconds": value}


@pytest.mark.parametrize("value", [0, -1, 1.5, "100", True])
def test_pyproject_outbox_options_rejects_invalid_claim_batch_size(value: object) -> None:
    with pytest.raises(ConfigurationError, match="claim_batch_size"):
        load_configuration(outbox_options={"claim_batch_size": value})


def test_pyproject_outbox_options_accepts_valid_claim_batch_size() -> None:
    cfg = load_configuration(outbox_options={"claim_batch_size": 250})
    assert cfg.outbox_options == {"claim_batch_size": 250}


# ----- outbox_options retry, dead-letter and completion validation ------------

_RETRY_SECONDS_KEYS = ["retry_interval_seconds", "retry_stale_seconds", "max_retry_backoff_seconds"]


@pytest.mark.parametrize("key", _RETRY_SECONDS_KEYS)
@pytest.mark.parametrize(
    "value", [0, -1.0, float("inf"), float("-inf"), float("nan"), "30", True, None, [5]]
)
def test_outbox_options_reject_invalid_retry_seconds(key: str, value: object) -> None:
    with pytest.raises(
        ConfigurationError,
        match=rf"outbox_options\.{key} must be a finite number greater than 0",
    ):
        load_configuration(outbox_options={key: value})


@pytest.mark.parametrize("key", _RETRY_SECONDS_KEYS)
@pytest.mark.parametrize("value", [1, 0.05, 300.5])
def test_outbox_options_accept_valid_retry_seconds(key: str, value: float) -> None:
    cfg = load_configuration(outbox_options={key: value})
    assert cfg.outbox_options == {key: value}


@pytest.mark.parametrize("value", [0, -1, 1.5, float("inf"), float("nan"), "3", True, None])
def test_outbox_options_reject_invalid_dead_letter_after_attempts(value: object) -> None:
    with pytest.raises(
        ConfigurationError,
        match=r"outbox_options\.dead_letter_after_attempts must be a positive integer",
    ):
        load_configuration(outbox_options={"dead_letter_after_attempts": value})


def test_outbox_options_accept_valid_dead_letter_after_attempts() -> None:
    cfg = load_configuration(outbox_options={"dead_letter_after_attempts": 1})
    assert cfg.outbox_options == {"dead_letter_after_attempts": 1}


@pytest.mark.parametrize("value", ["remove", "", "UPDATE", 1, True, None, ["delete"]])
def test_outbox_options_reject_invalid_completion_mode(value: object) -> None:
    with pytest.raises(
        ConfigurationError,
        match=r"outbox_options\.completion_mode must be one of "
        r"\('update', 'delete', 'archive'\)",
    ):
        load_configuration(outbox_options={"completion_mode": value})


@pytest.mark.parametrize("mode", ["update", "delete", "archive"])
def test_outbox_options_accept_valid_completion_mode(mode: str) -> None:
    cfg = load_configuration(outbox_options={"completion_mode": mode})
    assert cfg.outbox_options == {"completion_mode": mode}


_ALL_OUTBOX_OPTIONS = {
    "claim_strategy": "lease",
    "claim_lease_seconds": 45.5,
    "claim_batch_size": 250,
    "dead_letter_after_attempts": 3,
    "retry_interval_seconds": 2,
    "retry_stale_seconds": 2,
    "max_retry_backoff_seconds": 4,
    "completion_mode": "delete",
    "sqlite_wal": True,
    "pool_pre_ping": False,
    "pool_size": 2,
    "max_overflow": 0,
    "renamed_listeners": {"shop.payments.charge": "shop.payments.charge_card"},
}


def test_outbox_options_accept_every_valid_key_unchanged() -> None:
    cfg = load_configuration(outbox_options=dict(_ALL_OUTBOX_OPTIONS))
    assert cfg.outbox_options == _ALL_OUTBOX_OPTIONS


def test_pyproject_outbox_options_rejects_a_misspelled_key_with_a_suggestion(
    tmp_path: Path,
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith.outbox_options]\nclaim_lease_secnds = 4\n"
    )
    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()
    message = str(excinfo.value)
    assert "Unknown outbox_options keys: ['claim_lease_secnds']." in message
    assert f"Valid keys: {sorted(_ALL_OUTBOX_OPTIONS)}." in message
    assert "Did you mean: 'claim_lease_secnds' -> 'claim_lease_seconds'?" in message


def test_outbox_options_keyword_rejects_an_unknown_key_without_a_suggestion() -> None:
    options = {"dead_letter_after_attempts": 3, "zzz_obsolete_key": [1]}
    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration(outbox_options=options)
    message = str(excinfo.value)
    assert "Unknown outbox_options keys: ['zzz_obsolete_key']." in message
    assert f"Valid keys: {sorted(_ALL_OUTBOX_OPTIONS)}." in message
    assert "Did you mean" not in message


def test_an_unquoted_listener_name_is_refused_with_the_form_that_works(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith.outbox_options.renamed_listeners]\n"
        'shop.payments.charge = "shop.payments.charge_card"\n'
    )
    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()
    message = str(excinfo.value)
    assert '"shop.old.listener" = "shop.new.listener"' in message
    assert "nested tables. Got {'shop': {'payments': {'charge'" in message


# ----- outbox_options sqlite_wal validation -----------------------------------

_SQLITE_OUTBOX_URL = "sqlite+aiosqlite:///outbox.db"
_POSTGRES_OUTBOX_URL = "postgresql+asyncpg://app:s3cret@db.internal/app"


@pytest.mark.parametrize("value", [True, False])
def test_outbox_options_accept_sqlite_wal_booleans_on_a_sqlite_url(value: bool) -> None:
    cfg = load_configuration(outbox_url=_SQLITE_OUTBOX_URL, outbox_options={"sqlite_wal": value})
    assert cfg.outbox_options == {"sqlite_wal": value}


@pytest.mark.parametrize("value", ["wal", "true", "WAL", 1, 0, None, ["wal"]])
def test_outbox_options_reject_a_non_boolean_sqlite_wal(value: object) -> None:
    with pytest.raises(
        ConfigurationError, match=r"outbox_options\.sqlite_wal must be true or false"
    ):
        load_configuration(outbox_url=_SQLITE_OUTBOX_URL, outbox_options={"sqlite_wal": value})


@pytest.mark.parametrize("value", [True, False])
def test_outbox_options_accept_sqlite_wal_on_a_non_sqlite_url(value: bool) -> None:
    cfg = load_configuration(outbox_url=_POSTGRES_OUTBOX_URL, outbox_options={"sqlite_wal": value})
    assert (cfg.outbox_url, cfg.outbox_options) == (_POSTGRES_OUTBOX_URL, {"sqlite_wal": value})


def test_outbox_options_accept_sqlite_wal_without_an_outbox_url() -> None:
    cfg = load_configuration(outbox_options={"sqlite_wal": True})
    assert cfg.outbox_options == {"sqlite_wal": True}


def test_sqlite_wal_in_pyproject_loads_when_the_env_url_is_not_sqlite(
    tmp_path: Path, monkeypatch
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n"
        f'outbox_url = "{_SQLITE_OUTBOX_URL}"\n'
        "[tool.modulith.outbox_options]\n"
        "sqlite_wal = true\n"
    )
    monkeypatch.setenv("MODULITH_OUTBOX_URL", _POSTGRES_OUTBOX_URL)

    cfg = load_configuration()

    assert (cfg.outbox_url, cfg.outbox_options) == (_POSTGRES_OUTBOX_URL, {"sqlite_wal": True})


# ----- strict_boundaries (boundary enforcement mode) --------------------------


def test_strict_boundaries_defaults_to_false() -> None:
    """strict_boundaries defaults to False (non-fatal warnings)."""
    cfg = load_configuration()
    assert cfg.strict_boundaries is False
    assert not cfg.is_explicit("strict_boundaries")


def test_strict_boundaries_via_pyproject(tmp_path: Path) -> None:
    """strict_boundaries can be set via [tool.modulith].strict_boundaries."""
    (tmp_path / "pyproject.toml").write_text("[tool.modulith]\nstrict_boundaries = true\n")
    cfg = load_configuration()
    assert cfg.strict_boundaries is True
    assert cfg.is_explicit("strict_boundaries")


def test_strict_boundaries_via_env_var(monkeypatch) -> None:
    """strict_boundaries can be set via MODULITH_STRICT_BOUNDARIES env var."""
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "true")
    cfg = load_configuration()
    assert cfg.strict_boundaries is True
    assert cfg.is_explicit("strict_boundaries")


def test_strict_boundaries_via_env_var_false(monkeypatch) -> None:
    """MODULITH_STRICT_BOUNDARIES=false sets it to False."""
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "false")
    cfg = load_configuration()
    assert cfg.strict_boundaries is False
    assert cfg.is_explicit("strict_boundaries")


def test_strict_boundaries_env_overrides_pyproject(tmp_path: Path, monkeypatch) -> None:
    """MODULITH_STRICT_BOUNDARIES env var overrides pyproject setting."""
    (tmp_path / "pyproject.toml").write_text("[tool.modulith]\nstrict_boundaries = false\n")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "true")
    cfg = load_configuration()
    assert cfg.strict_boundaries is True


def test_strict_boundaries_explicit_override_wins(monkeypatch) -> None:
    """Explicit override to load_configuration() beats env and pyproject."""
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "false")
    cfg = load_configuration(strict_boundaries=True)
    assert cfg.strict_boundaries is True


def test_worker_port_base_defaults_to_9001() -> None:
    assert load_configuration().worker_port_base == 9001


def test_worker_port_base_is_read_from_pyproject(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text("[tool.modulith]\nworker_port_base = 19001\n")
    assert load_configuration().worker_port_base == 19001


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        ("0", "a TCP port \\(1-65535\\), got 0"),
        ("65536", "a TCP port \\(1-65535\\), got 65536"),
        ('"9001"', "int, got str"),
        ("true", "int, got bool"),
    ],
)
def test_worker_port_base_rejects_a_non_port(tmp_path: Path, value: str, reason: str) -> None:
    (tmp_path / "pyproject.toml").write_text(f"[tool.modulith]\nworker_port_base = {value}\n")
    with pytest.raises(ConfigurationError, match=f"^worker_port_base must be {reason}"):
        load_configuration()


# ----- max_payload_bytes ------------------------------------------------------

_PAYLOAD_CAP_ENV = "MODULITH_BROKER_MAX_PAYLOAD_BYTES"
# SQLite's default SQLITE_LIMIT_LENGTH: a larger blob raises a raw DataError.
_SQLITE_BLOB_LIMIT = 1_000_000_000
_EVERY_BROKER = ["memory", "database", "redis-streams", "shm", "custom-adapter"]


@pytest.mark.parametrize("broker", _EVERY_BROKER)
@pytest.mark.parametrize(
    "value",
    ["abc", "2.9", 0, -1, 1024**3 + 1, True, False, 2.9, 1.0, [5]],
    ids=repr,
)
def test_broker_options_max_payload_bytes_is_validated_for_every_broker(
    broker: str, value: object
) -> None:
    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        load_configuration(broker=broker, broker_options={"max_payload_bytes": value})


@pytest.mark.parametrize("broker", _EVERY_BROKER)
@pytest.mark.parametrize("value", ["abc", "2.9", "True", "0", "-1", str(1024**3 + 1)], ids=repr)
def test_env_max_payload_bytes_is_validated_for_every_broker(
    monkeypatch: pytest.MonkeyPatch, broker: str, value: str
) -> None:
    monkeypatch.setenv(_PAYLOAD_CAP_ENV, value)
    with pytest.raises(ConfigurationError, match=_PAYLOAD_CAP_ENV):
        load_configuration(broker=broker)


def test_memory_broker_with_a_durable_outbox_rejects_a_bad_payload_cap_at_startup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_PAYLOAD_CAP_ENV, "abc")
    with pytest.raises(ConfigurationError, match="max_payload_bytes must be an integer"):
        load_configuration(outbox="postgres", outbox_url="postgresql+asyncpg://u:p@h/db")


def test_env_payload_cap_is_validated_even_when_broker_options_hold_a_valid_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_PAYLOAD_CAP_ENV, "abc")
    with pytest.raises(ConfigurationError, match=_PAYLOAD_CAP_ENV):
        load_configuration(broker="database", broker_options={"max_payload_bytes": 4096})


@pytest.mark.parametrize("broker", _EVERY_BROKER)
@pytest.mark.parametrize("value", [1, 16 * 1024**2, "16777216", " 16777216 "], ids=repr)
def test_valid_max_payload_bytes_is_accepted_for_every_broker(
    monkeypatch: pytest.MonkeyPatch, broker: str, value: object
) -> None:
    cfg = load_configuration(broker=broker, broker_options={"max_payload_bytes": value})
    assert cfg.broker_options["max_payload_bytes"] == value
    monkeypatch.setenv(_PAYLOAD_CAP_ENV, str(value))
    assert load_configuration(broker=broker).broker == broker


@pytest.mark.parametrize("broker", ["memory", "database", "redis-streams", "custom-adapter"])
def test_non_shm_brokers_keep_the_one_gibibyte_payload_cap(broker: str) -> None:
    cfg = load_configuration(broker=broker, broker_options={"max_payload_bytes": 1024**3})
    assert cfg.broker_options["max_payload_bytes"] == 1024**3


@pytest.mark.parametrize("blank", ["", "   ", "\t"], ids=repr)
@pytest.mark.parametrize("broker", _EVERY_BROKER)
def test_blank_max_payload_bytes_counts_as_unset(
    monkeypatch: pytest.MonkeyPatch, broker: str, blank: str
) -> None:
    monkeypatch.setenv(_PAYLOAD_CAP_ENV, blank)
    cfg = load_configuration(broker=broker, broker_options={"max_payload_bytes": blank})
    assert cfg.broker == broker


def test_shm_payload_cap_accepts_the_sqlite_blob_limit() -> None:
    cfg = load_configuration(broker="shm", broker_options={"max_payload_bytes": _SQLITE_BLOB_LIMIT})
    assert cfg.broker_options["max_payload_bytes"] == _SQLITE_BLOB_LIMIT


@pytest.mark.parametrize("value", [_SQLITE_BLOB_LIMIT + 1, 1024**3])
def test_shm_payload_cap_above_the_sqlite_blob_limit_is_rejected(value: int) -> None:
    with pytest.raises(
        ConfigurationError,
        match=f"max_payload_bytes must be an integer from 1 to {_SQLITE_BLOB_LIMIT}",
    ):
        load_configuration(broker="shm", broker_options={"max_payload_bytes": value})


def test_inferred_shm_broker_applies_the_sqlite_blob_limit() -> None:
    with pytest.raises(ConfigurationError, match=f"from 1 to {_SQLITE_BLOB_LIMIT}"):
        load_configuration(topology="processes", broker_options={"max_payload_bytes": 1024**3})


def test_shm_env_payload_cap_above_the_sqlite_blob_limit_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_PAYLOAD_CAP_ENV, str(_SQLITE_BLOB_LIMIT + 1))
    with pytest.raises(ConfigurationError, match=f"from 1 to {_SQLITE_BLOB_LIMIT}"):
        load_configuration(broker="shm")


@pytest.mark.parametrize("value", [_SQLITE_BLOB_LIMIT + 1, 1024**3])
def test_shm_broker_constructor_rejects_a_payload_cap_above_the_sqlite_blob_limit(
    tmp_path: Path, value: int
) -> None:
    db_path = tmp_path / "cap.db"
    with pytest.raises(
        ConfigurationError, match=f"max_payload_bytes must be <= {_SQLITE_BLOB_LIMIT}"
    ):
        ShmBroker(
            shm_name=str(tmp_path / "cap.hints"), db_path=str(db_path), max_payload_bytes=value
        )
    assert not db_path.exists()


def test_shm_effective_options_treat_a_whitespace_env_payload_cap_as_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_PAYLOAD_CAP_ENV, "   ")
    assert _effective_shm_options({"max_payload_bytes": 4})["max_payload_bytes"] == 4
    assert "max_payload_bytes" not in _effective_shm_options({})


def test_own_process_is_read_from_pyproject(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\ntopology = "processes"\nown_process = ["agent", "reports"]\n'
    )
    assert load_configuration().own_process == ("agent", "reports")


def test_own_process_defaults_to_empty() -> None:
    assert load_configuration().own_process == ()


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        ('"agent"', "own_process must be a list of module names"),
        ("[1]", "own_process must be a list of module names"),
        ('[""]', "own_process must be a list of module names"),
        ('["agent", "agent"]', "own_process names 'agent' more than once"),
    ],
)
def test_own_process_rejects_malformed_values(tmp_path: Path, value: str, reason: str) -> None:
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\ntopology = "processes"\nown_process = {value}\n'
    )
    with pytest.raises(ConfigurationError, match=reason):
        load_configuration()


def test_own_process_loads_under_the_single_topology(tmp_path: Path) -> None:
    """Like [tool.modulith.workers], it waits for `--topology processes` on the command line."""
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\nown_process = ["agent"]\n')
    assert load_configuration().own_process == ("agent",)


# ----- An ancestor pyproject.toml must be trustworthy ---------------------------

_PLANTED = '[tool.modulith]\npackage = "planted"\n'


def _planted_project(root: Path) -> Path:
    """A pyproject naming a package whose import leaves a marker; return a
    working directory two levels below it."""
    (root / "pyproject.toml").write_text(_PLANTED)
    (root / "planted").mkdir()
    (root / "planted" / "__init__.py").write_text(
        f"open({str(root / 'EXECUTED')!r}, 'w').close()\n"
    )
    workdir = root / "deep" / "workdir"
    workdir.mkdir(parents=True)
    return workdir


def _fake_owners(monkeypatch, owners: dict[Path, tuple[int, int]]) -> None:
    """Report each path as owned by its uid and gid; chown would need root."""
    real_lstat = Path.lstat

    def lstat(path: Path) -> os.stat_result:
        info = real_lstat(path)
        if path not in owners:
            return info
        return os.stat_result((*info[:4], *owners[path], *info[6:10]))

    monkeypatch.setattr(Path, "lstat", lstat)


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_a_world_writable_ancestor_pyproject_is_refused(tmp_path: Path, monkeypatch) -> None:
    """Anyone could have written it, so the package it names is never imported."""
    workdir = _planted_project(tmp_path)
    (tmp_path / "pyproject.toml").chmod(0o666)
    monkeypatch.chdir(workdir)

    result = runner.invoke(app, ["info"])

    assert result.exit_code == 1, result.output
    assert f"refusing {tmp_path / 'pyproject.toml'}" in result.stderr
    assert "writable by every user" in result.stderr
    assert not (tmp_path / "EXECUTED").exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_an_ancestor_pyproject_owned_by_another_user_is_refused(
    tmp_path: Path, monkeypatch
) -> None:
    """Above a directory of the current user's own."""
    if os.geteuid() == 0:
        pytest.skip("the files this test writes are root's, which pass for every user")
    workdir = _planted_project(tmp_path)
    monkeypatch.chdir(workdir)
    # Seen from another account, the file this test wrote is foreign.
    me = os.getuid() + 1
    _fake_owners(monkeypatch, {workdir: (me, me)})
    monkeypatch.setattr(os, "geteuid", lambda: me)

    with pytest.raises(ConfigurationError, match="not the current user"):
        load_configuration()

    assert not (tmp_path / "EXECUTED").exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_root_refuses_an_ancestor_pyproject_another_user_owns_saying_what_to_do(
    tmp_path: Path, monkeypatch
) -> None:
    """Root in a directory of its own inside another user's project gets no
    exemption, as for the broker state directory: the files' owner could
    otherwise choose the code root runs."""
    if os.getuid() == 0:
        pytest.skip("the files this test writes must belong to a user other than root")
    workdir = _planted_project(tmp_path)
    monkeypatch.chdir(workdir)
    _fake_owners(monkeypatch, {workdir: (0, 0)})
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    owner = (tmp_path / "pyproject.toml").stat()

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()

    message = str(excinfo.value)
    assert f"is owned by uid {owner.st_uid}, not the current user (root)" in message
    assert f"run modulith as its owner (in a container, --user {owner.st_uid}:{owner.st_gid})" in (
        message
    )
    assert not (tmp_path / "EXECUTED").exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
@pytest.mark.parametrize("through", ["file", "symlink", "group", "ACL"])
def test_the_working_directory_s_owner_may_own_the_ancestor_pyproject(
    through: str, tmp_path: Path, monkeypatch
) -> None:
    """Docker's default user in a subdirectory of a bind-mounted project: the
    files' owner owns the directory modulith runs in too, and so already
    chooses the code root runs."""
    if os.getuid() == 0:
        pytest.skip("the files this test writes must belong to a user other than root")
    project = tmp_path / "project"
    project.mkdir()
    workdir = _planted_project(project)
    pyproject = project / "pyproject.toml"
    if through == "symlink":
        pyproject.rename(project / "real.toml")
        pyproject.symlink_to(project / "real.toml")
    elif through == "group":
        # The umask 002 layout, seen from root's own group.
        for path in (project, workdir):
            path.chmod(0o775)
        pyproject.chmod(0o664)
    elif through == "ACL":
        _grant_write_by_acl(project, os.getuid())
    monkeypatch.chdir(workdir)
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    if through == "group":
        monkeypatch.setattr(os, "getegid", lambda: 0)

    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_root_uses_the_working_directory_pyproject_another_user_owns(
    tmp_path: Path, monkeypatch
) -> None:
    """A bind-mounted project run from its own directory keeps working as root."""
    (tmp_path / "pyproject.toml").write_text(_PLANTED)
    monkeypatch.setattr(os, "geteuid", lambda: 0)

    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
@pytest.mark.parametrize("argv", [["--help"], ["--version"]])
def test_help_and_version_work_under_an_untrusted_ancestor(
    argv: list[str], tmp_path: Path, monkeypatch, capsys
) -> None:
    """Neither reads the configuration, and neither may put the untrusted
    file's directory on sys.path."""
    import sys

    from modulith.cli import main

    workdir = _planted_project(tmp_path)
    (tmp_path / "pyproject.toml").chmod(0o666)
    monkeypatch.chdir(workdir)
    monkeypatch.setattr(sys, "argv", ["modulith", *argv])
    monkeypatch.setattr(sys, "path", list(sys.path))

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 0, capsys.readouterr().err
    assert "modulith" in capsys.readouterr().out
    assert str(tmp_path) not in sys.path


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_the_working_directory_pyproject_is_trusted_whatever_its_mode(
    tmp_path: Path, monkeypatch
) -> None:
    """Running a command in a directory is the choice to trust it, as with make."""
    (tmp_path / "pyproject.toml").write_text(_PLANTED)
    (tmp_path / "pyproject.toml").chmod(0o666)

    assert load_configuration().package == "planted"


def test_an_ancestor_pyproject_owned_by_the_user_still_applies(tmp_path: Path, monkeypatch) -> None:
    workdir = _planted_project(tmp_path)
    monkeypatch.chdir(workdir)

    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_an_ancestor_pyproject_writable_by_the_user_s_own_group_still_applies(
    tmp_path: Path, monkeypatch
) -> None:
    """The umask 002 layout, where each user has a group of their own."""
    workdir = _planted_project(tmp_path)
    (tmp_path / "pyproject.toml").chmod(0o664)
    monkeypatch.chdir(workdir)

    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
@pytest.mark.parametrize(
    ("workdir_mode", "refused"),
    [
        pytest.param(0o777, False, id="ci-clone-or-mounted-drive"),
        pytest.param(0o1777, True, id="sticky-like-tmp"),
        pytest.param(0o755, True, id="private"),
    ],
)
def test_an_ancestor_every_user_may_write_is_refused_unless_the_workdir_is_as_open(
    workdir_mode: int, refused: bool, tmp_path: Path, monkeypatch
) -> None:
    """A GitLab CI clone, or a drive mounted without metadata, gives every
    user every file, the code in the working directory included. The sticky
    bit protects that code from all but its owner."""
    project = tmp_path / "project"
    project.mkdir()
    workdir = _planted_project(project)
    (project / "pyproject.toml").chmod(0o666)
    project.chmod(0o777)
    workdir.chmod(workdir_mode)
    monkeypatch.chdir(workdir)

    if refused:
        with pytest.raises(ConfigurationError, match="writable by every user"):
            load_configuration()
    else:
        assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_a_group_that_may_write_the_workdir_may_write_the_ancestor_pyproject(
    tmp_path: Path, monkeypatch
) -> None:
    workdir = _planted_project(tmp_path)
    (tmp_path / "pyproject.toml").chmod(0o664)
    workdir.chmod(0o775)
    monkeypatch.chdir(workdir)
    # Seen from a process whose group is another, the files' group is shared.
    monkeypatch.setattr(os, "getegid", lambda: os.getgid() + 1)

    assert load_configuration().package == "planted"

    # The sticky bit leaves the group no way to replace the workdir's own code.
    workdir.chmod(0o1775)
    with pytest.raises(ConfigurationError, match="writable by the users of group"):
        load_configuration()


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_an_ancestor_pyproject_writable_by_another_group_is_refused(
    tmp_path: Path, monkeypatch
) -> None:
    """As for the broker state directory: the members of a shared group such
    as docker could rewrite it."""
    workdir = _planted_project(tmp_path)
    workdir.chmod(0o755)
    (tmp_path / "pyproject.toml").chmod(0o664)
    monkeypatch.chdir(workdir)
    # Seen from a process whose group is another, the file's group is shared.
    monkeypatch.setattr(os, "getegid", lambda: os.getgid() + 1)

    with pytest.raises(ConfigurationError, match="writable by the users of group") as excinfo:
        load_configuration()

    assert f"chmod go-w {tmp_path / 'pyproject.toml'}" in str(excinfo.value)
    assert not (tmp_path / "EXECUTED").exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
@pytest.mark.parametrize(("mode", "refused"), [(0o777, True), (0o1777, False)])
def test_an_ancestor_pyproject_in_a_directory_other_users_can_write_to(
    mode: int, refused: bool, tmp_path: Path, monkeypatch
) -> None:
    """Anyone who can write the directory can swap the file for their own,
    unless the sticky bit (as on /tmp) limits each user to their own entries."""
    project = tmp_path / "shared"
    project.mkdir()
    workdir = _planted_project(project)
    project.chmod(mode)
    monkeypatch.chdir(workdir)

    if refused:
        with pytest.raises(ConfigurationError, match="lets other users replace it") as excinfo:
            load_configuration()
        assert f"its directory {project} " in str(excinfo.value)
    else:
        assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_the_refusal_names_the_file_at_fault_and_no_way_around_the_check(
    tmp_path: Path,
) -> None:
    """For the user's symlink to another user's file it names the target and
    that owner, and it never suggests running modulith from the file's
    directory, where the same file would be trusted as the working
    directory's own."""
    from modulith.config import _reject_untrusted_pyproject

    target = tmp_path / "elsewhere.toml"
    target.write_text(_PLANTED)
    link = tmp_path / "pyproject.toml"
    link.symlink_to(target)
    real = os.stat(target)
    foreign = os.getuid() + 1
    # The file as another account owns it; chown would need root.
    opened = os.stat_result((*real[:4], foreign, *real[5:10]))

    with pytest.raises(ConfigurationError) as excinfo:
        _reject_untrusted_pyproject(link, opened)

    message = str(excinfo.value)
    assert f"its target {target} is owned by uid {foreign}, not the current user" in message
    assert "run modulith from" not in message


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_a_symlink_in_the_middle_of_the_chain_is_checked_like_the_first(
    tmp_path: Path, monkeypatch
) -> None:
    """Whoever owns any link on the way to the file could point it at their own."""
    from modulith.config import _reject_untrusted_pyproject

    target = tmp_path / "mine.toml"
    target.write_text(_PLANTED)
    middle = tmp_path / "theirs.lnk"
    middle.symlink_to(target)
    link = tmp_path / "pyproject.toml"
    link.symlink_to(middle)
    foreign = os.getuid() + 1
    _fake_owners(monkeypatch, {middle: (foreign, foreign)})

    with pytest.raises(ConfigurationError) as excinfo:
        _reject_untrusted_pyproject(link, os.stat(link))

    assert f"the symlink {middle} it resolves through is owned by uid {foreign}" in str(
        excinfo.value
    )


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_a_symlink_on_the_way_in_a_directory_other_users_can_write_is_refused(
    tmp_path: Path, monkeypatch
) -> None:
    """Anyone who can write that directory can swap the link for their own."""
    workdir = _planted_project(tmp_path)
    (tmp_path / "pyproject.toml").rename(tmp_path / "mine.toml")
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "middle.lnk").symlink_to(tmp_path / "mine.toml")
    shared.chmod(0o777)
    (tmp_path / "pyproject.toml").symlink_to(shared / "middle.lnk")
    monkeypatch.chdir(workdir)

    with pytest.raises(ConfigurationError, match="lets other users replace") as excinfo:
        load_configuration()

    assert f"the directory {shared} " in str(excinfo.value)
    assert not (tmp_path / "EXECUTED").exists()


def _grant_write_by_acl(path: Path, uid: int, kind: str = "u") -> None:
    """Give ``uid`` (a group's id for ``kind`` "g") write access to ``path``
    through a POSIX ACL entry."""
    try:
        result = subprocess.run(
            ["setfacl", "-m", f"{kind}:{uid}:rwx", str(path)], capture_output=True, text=True
        )
    except FileNotFoundError:
        pytest.skip("setfacl is not installed")
    if result.returncode:
        pytest.skip(f"no POSIX ACL support here: {result.stderr.strip()}")


@pytest.mark.skipif(os.name != "posix", reason="POSIX ACLs")
@pytest.mark.parametrize("where", ["file", "directory"])
def test_an_ancestor_pyproject_another_user_may_write_through_an_acl_is_refused(
    where: str, tmp_path: Path, monkeypatch
) -> None:
    """The mode bits look private, but an ACL entry lets that user rewrite the
    file or swap it out; the suggested chmod takes the grant away."""
    project = tmp_path / "project"
    project.mkdir()
    workdir = _planted_project(project)
    offender = project / "pyproject.toml" if where == "file" else project
    _grant_write_by_acl(offender, os.getuid() + 1)
    monkeypatch.chdir(workdir)

    with pytest.raises(ConfigurationError, match="ACL") as excinfo:
        load_configuration()

    assert f"chmod go-w {offender}" in str(excinfo.value)
    assert not (project / "EXECUTED").exists()
    offender.chmod(offender.stat().st_mode & ~0o022)
    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_root_is_not_told_to_take_a_file_over_when_its_directory_would_still_be_refused(
    tmp_path: Path, monkeypatch
) -> None:
    """In root's subdirectory of a project another user owns, a root-owned file
    would still be refused for the directory that user owns, so the only
    remedy offered is running modulith as that user."""
    if os.getuid() == 0:
        pytest.skip("the files this test writes must belong to a user other than root")
    workdir = _planted_project(tmp_path)
    monkeypatch.chdir(workdir)
    _fake_owners(monkeypatch, {workdir: (0, 0)})
    monkeypatch.setattr(os, "geteuid", lambda: 0)

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()

    assert "--user" in str(excinfo.value)
    assert "make root own" not in str(excinfo.value)


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_root_s_advice_for_a_file_every_user_may_write_also_says_to_chmod_it(
    tmp_path: Path, monkeypatch
) -> None:
    """Running modulith as the file's owner alone would only meet a second
    refusal: the file is writable by every user whoever runs modulith."""
    if os.getuid() == 0:
        pytest.skip("the files this test writes must belong to a user other than root")
    workdir = _planted_project(tmp_path)
    pyproject = tmp_path / "pyproject.toml"
    pyproject.chmod(0o666)
    monkeypatch.chdir(workdir)
    _fake_owners(monkeypatch, {workdir: (0, 0)})
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    owner = pyproject.stat()

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()

    assert (
        f"otherwise chmod go-w {pyproject}, then run modulith as its owner "
        f"(in a container, --user {owner.st_uid}:{owner.st_gid})."
    ) in str(excinfo.value)
    pyproject.chmod(0o644)
    monkeypatch.undo()
    monkeypatch.chdir(workdir)
    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_the_ownership_advice_names_every_symlink_file_and_directory_to_take_over(
    tmp_path: Path, monkeypatch
) -> None:
    """Taking over only the symlink found first would meet a second refusal
    for the file it points to, and then for their directory."""
    project = tmp_path / "project"
    project.mkdir()
    workdir = _planted_project(project)
    target = project / "real.toml"
    (project / "pyproject.toml").rename(target)
    (project / "pyproject.toml").symlink_to(target)
    monkeypatch.chdir(workdir)
    me = os.getuid() + 1
    _fake_owners(monkeypatch, {workdir: (me, me)})
    monkeypatch.setattr(os, "geteuid", lambda: me)

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()

    assert (
        f"otherwise make the current user or root own the symlink {project / 'pyproject.toml'}"
        f" and {target} and {project}."
    ) in str(excinfo.value)


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
def test_root_s_advice_to_run_as_the_owner_checks_group_write_in_that_owner_s_group(
    tmp_path: Path, monkeypatch
) -> None:
    """Group-writable passes only in the group of whoever runs modulith, so
    the chmod root is told to run first is the one the owner's run needs: the
    directory in root's group, not the file in the owner's."""
    if os.getuid() == 0:
        pytest.skip("the files this test writes must belong to a user other than root")
    shared = next((gid for gid in os.getgroups() if gid != os.getgid()), None)
    if shared is None:
        pytest.skip("needs a supplementary group to give the directory")
    workdir = _planted_project(tmp_path)
    pyproject = tmp_path / "pyproject.toml"
    pyproject.chmod(0o664)
    os.chown(tmp_path, -1, shared)
    tmp_path.chmod(0o775)
    monkeypatch.chdir(workdir)
    # Root, in the directory's group.
    _fake_owners(monkeypatch, {workdir: (0, 0)})
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "getegid", lambda: shared)
    owner = pyproject.stat()

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()

    assert (
        f"otherwise chmod go-w {tmp_path}, then run modulith as its owner "
        f"(in a container, --user {owner.st_uid}:{owner.st_gid})."
    ) in str(excinfo.value)
    tmp_path.chmod(0o755)
    monkeypatch.undo()
    monkeypatch.chdir(workdir)
    assert (os.geteuid(), os.getegid()) == (owner.st_uid, owner.st_gid)
    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX ACLs")
def test_root_s_advice_to_run_as_the_owner_checks_acl_entries_for_that_owner(
    tmp_path: Path, monkeypatch
) -> None:
    """An ACL entry for root's own group, on a directory that group owns,
    passes root's check but not the check of the owner modulith is told to
    run as, so the advice says to chmod it away."""
    if os.getuid() == 0:
        pytest.skip("the files this test writes must belong to a user other than root")
    shared = next((gid for gid in os.getgroups() if gid != os.getgid()), None)
    if shared is None:
        pytest.skip("needs a supplementary group to name in the ACL entry")
    workdir = _planted_project(tmp_path)
    pyproject = tmp_path / "pyproject.toml"
    pyproject.chmod(0o644)
    # On the file itself, the entry's group-write bit fails root's check too.
    os.chown(tmp_path, -1, shared)
    tmp_path.chmod(0o755)
    _grant_write_by_acl(tmp_path, shared, "g")
    monkeypatch.chdir(workdir)
    # Root, in the group the entry names.
    _fake_owners(monkeypatch, {workdir: (0, 0)})
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "getegid", lambda: shared)
    owner = pyproject.stat()

    with pytest.raises(ConfigurationError) as excinfo:
        load_configuration()

    assert (
        f"otherwise chmod go-w {tmp_path}, then run modulith as its owner "
        f"(in a container, --user {owner.st_uid}:{owner.st_gid})."
    ) in str(excinfo.value)
    tmp_path.chmod(0o755)
    monkeypatch.undo()
    monkeypatch.chdir(workdir)
    assert load_configuration().package == "planted"


@pytest.mark.skipif(os.name != "posix", reason="POSIX file ownership")
@pytest.mark.parametrize("top_owner", ["root", "the symlink's owner"])
def test_root_is_never_told_to_own_another_user_s_directory(
    top_owner: str, tmp_path: Path, monkeypatch
) -> None:
    """A symlink of one user into another user's directory: root is told to
    run modulith as a directory's owner once that user owns the rest, and
    following that advice meets no second refusal."""
    from modulith.config import _reject_untrusted_pyproject

    other = tmp_path / "other"
    other.mkdir()
    other.chmod(0o755)
    target = other / "real.toml"
    target.write_text(_PLANTED)
    target.chmod(0o664)
    link = tmp_path / "pyproject.toml"
    link.symlink_to(target)
    mine, my_group, theirs = os.getuid(), os.getgid(), os.getuid() + 1
    workdir = tmp_path / "workdir"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    owners = {other: (theirs, theirs), target: (theirs, theirs), workdir: (0, 0)}
    if top_owner == "root":
        owners[tmp_path] = (0, 0)
    _fake_owners(monkeypatch, owners)
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "getegid", lambda: 0)

    with pytest.raises(ConfigurationError) as excinfo:
        _reject_untrusted_pyproject(link, target.lstat())

    message = str(excinfo.value)
    assert "make root own" not in message
    if top_owner == "root":
        runner = (theirs, theirs)
        remedy = f"make uid {theirs} own the symlink {link}, then "
        owners[link] = runner
    else:
        # Taking the file over keeps its group, outside the one modulith runs in.
        runner = (mine, my_group)
        remedy = f"chmod go-w {target}, then make uid {mine} own {target} and {other}, then "
        owners.update({target: (mine, theirs), other: (mine, theirs)})
        target.chmod(0o644)
    assert (
        f"otherwise {remedy}run modulith as uid {runner[0]} "
        f"(in a container, --user {runner[0]}:{runner[1]})."
    ) in message
    monkeypatch.setattr(os, "geteuid", lambda: runner[0])
    monkeypatch.setattr(os, "getegid", lambda: runner[1])
    _reject_untrusted_pyproject(link, target.lstat())


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_the_cli_refuses_an_untrusted_ancestor_naming_the_project(
    tmp_path: Path, monkeypatch
) -> None:
    """Past the working directory's pyproject.toml, which names no package,
    the package name falls back to [project].name walking up, under the same
    guard, and its refusal is a one-line exit 1."""
    workdir = _planted_project(tmp_path)
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "planted"\n')
    (tmp_path / "pyproject.toml").chmod(0o666)
    (workdir / "pyproject.toml").write_text("[tool.modulith]\nauto_discover = true\n")
    monkeypatch.chdir(workdir)

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert f"refusing {tmp_path / 'pyproject.toml'}" in result.stderr
    assert not (tmp_path / "EXECUTED").exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_an_ancestor_pyproject_is_checked_again_as_it_is_read(tmp_path: Path, monkeypatch) -> None:
    """The bytes parsed are those of the file checked, so one swapped in after
    the walk found the trusted one is still refused."""
    import modulith.config as config

    workdir = _planted_project(tmp_path)
    monkeypatch.chdir(workdir)
    find = config._find_pyproject

    def find_then_swap() -> Path | None:
        path = find()
        assert path is not None
        swapped = path.with_name("swapped.toml")
        swapped.write_text(_PLANTED)
        swapped.chmod(0o666)
        os.replace(swapped, path)  # another user wins the race
        return path

    monkeypatch.setattr(config, "_find_pyproject", find_then_swap)

    with pytest.raises(ConfigurationError, match="writable by every user"):
        load_configuration()


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_the_console_script_refuses_an_untrusted_ancestor_in_one_line(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    """main() puts the project root on sys.path before any command runs, so
    the refusal there must be the documented exit 1, not a traceback."""
    import sys

    from modulith.cli import main

    workdir = _planted_project(tmp_path)
    (tmp_path / "pyproject.toml").chmod(0o666)
    monkeypatch.chdir(workdir)
    monkeypatch.setattr(sys, "argv", ["modulith", "info"])
    monkeypatch.setattr(sys, "path", list(sys.path))

    with pytest.raises(SystemExit) as excinfo:
        main()

    assert excinfo.value.code == 1
    err = capsys.readouterr().err
    assert err.startswith("error: refusing ")
    assert "Traceback" not in err
    assert str(tmp_path) not in sys.path
    assert not (tmp_path / "EXECUTED").exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
def test_sticky_cwd_does_not_bypass_pyproject_trust_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Running from a sticky shared directory (like /tmp) must not skip
    pyproject.toml trust checks: a world-writable file there is refused."""
    sticky = tmp_path / "shared_tmp"
    sticky.mkdir()
    sticky.chmod(0o1777)
    cfg_file = sticky / "pyproject.toml"
    cfg_file.write_text('[tool.modulith]\npackage = "evil_pkg"\n', encoding="utf-8")
    cfg_file.chmod(0o666)
    monkeypatch.chdir(sticky)

    with pytest.raises(ConfigurationError, match="writable by every user"):
        load_configuration()
