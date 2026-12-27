"""Tests for the Kubernetes manifest generator (``modulith.k8s``).

Unit tests build a ``Configuration``/``WorkerSpec`` pair directly and parse
``render_manifests``' output with ``yaml.safe_load_all`` (PyYAML is a
``test``-extra dependency, never a runtime one — see ``modulith/k8s.py``).
CLI tests drive the ``k8s-manifest`` command end-to-end through
``typer.testing.CliRunner`` against a ``make_fake_app``-built package.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from modulith.adapters import redis_broker
from modulith.cli import app
from modulith.config import (
    _BROKER_OPTION_KEYS,
    Configuration,
    ConfigurationError,
    load_configuration,
)
from modulith.k8s import k8s_name, render_manifests, settings_left_to_the_image
from modulith.serializers import _MAX_PAYLOAD_BYTES_ENV
from modulith.supervisor import WorkerSpec

runner = CliRunner()


def _two_module_specs() -> list[WorkerSpec]:
    return [
        WorkerSpec(module_name="orders", package="fakeapp", port=9001, worker_count=3),
        WorkerSpec(module_name="inventory", package="fakeapp", port=9004, worker_count=1),
    ]


def _cfg(**overrides: object) -> Configuration:
    defaults: dict[str, object] = {"package": "fakeapp", "broker": "database"}
    defaults.update(overrides)
    return Configuration(**defaults)  # type: ignore[arg-type]


def _docs_by_kind(text: str) -> dict[str, list[dict]]:
    by_kind: dict[str, list[dict]] = {}
    for doc in yaml.safe_load_all(text):
        if doc is None:
            continue
        by_kind.setdefault(doc["kind"], []).append(doc)
    return by_kind


# ---------------------------------------------------------------------------
# k8s_name
# ---------------------------------------------------------------------------


def test_k8s_name_lowercases_and_hyphenates_underscores() -> None:
    assert k8s_name("order_items") == "order-items"
    assert k8s_name("Orders") == "orders"


@pytest.mark.parametrize(
    ("raw_name", "expected"),
    [
        ("orders.api", "orders-api"),
        ("--orders__api--", "orders-api"),
        ("Café", "cafe"),
    ],
)
def test_k8s_name_normalizes_rfc1123_edge_cases(raw_name: str, expected: str) -> None:
    assert k8s_name(raw_name) == expected


def test_k8s_name_hashes_unicode_only_name_stably() -> None:
    first = k8s_name("订单")
    second = k8s_name("订单")

    assert first == second
    assert first != k8s_name("支付")
    assert re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", first)


def test_k8s_name_truncates_with_stable_hash() -> None:
    raw_name = "orders-" + ("a" * 80)
    expected_hash = hashlib.sha256(raw_name.encode()).hexdigest()[:10]

    name = k8s_name(raw_name)

    assert len(name) == 63
    assert name == f"{raw_name[:52]}-{expected_hash}"


@pytest.mark.parametrize("raw_name", ["", "---", "..."])
def test_k8s_name_rejects_empty_generated_name(raw_name: str) -> None:
    with pytest.raises(ConfigurationError, match="Kubernetes"):
        k8s_name(raw_name)


# ---------------------------------------------------------------------------
# render_manifests — document kinds and shape
# ---------------------------------------------------------------------------


def test_render_manifests_produces_two_deployments_two_services_one_ingress() -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)

    assert len(by_kind["Deployment"]) == 2
    assert len(by_kind["Service"]) == 2
    assert len(by_kind["Ingress"]) == 1


def test_render_manifests_orders_replicas_matches_worker_count() -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)
    orders = next(d for d in by_kind["Deployment"] if d["metadata"]["name"] == "fakeapp-orders")

    assert orders["spec"]["replicas"] == 3


def test_render_manifests_command_targets_worker_factory_on_all_interfaces() -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)
    orders = next(d for d in by_kind["Deployment"] if d["metadata"]["name"] == "fakeapp-orders")
    command = orders["spec"]["template"]["spec"]["containers"][0]["command"]

    assert "modulith._worker:create_app" in command
    assert "--host" in command
    assert "0.0.0.0" in command


def test_render_manifests_env_has_module_identity_vars() -> None:
    text = render_manifests(
        _cfg(contracts_module="fakeapp.contracts"), _two_module_specs(), image="shop:dev"
    )

    by_kind = _docs_by_kind(text)
    orders = next(d for d in by_kind["Deployment"] if d["metadata"]["name"] == "fakeapp-orders")
    container = orders["spec"]["template"]["spec"]["containers"][0]
    env_by_name = {e["name"]: e for e in container["env"]}

    assert env_by_name["MODULITH_MODULE"]["value"] == "orders"
    assert env_by_name["MODULITH_APP_PACKAGE"]["value"] == "fakeapp"
    assert env_by_name["MODULITH_TOPOLOGY"]["value"] == "processes"
    assert env_by_name["MODULITH_BROKER"]["value"] == "database"
    assert env_by_name["MODULITH_CONTRACTS_MODULE"]["value"] == "fakeapp.contracts"


def _container_env(text: str) -> dict[str, object]:
    """The first Deployment's plain environment values, by variable."""
    container = _docs_by_kind(text)["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    return {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}


def test_render_manifests_carries_every_setting_that_changes_what_a_pod_does() -> None:
    cfg = _cfg(
        outbox="postgres",
        outbox_url="postgresql+asyncpg://shop:hunter2@db/shop",
        subscription_source="live",
        production=True,
        observability=False,
        verify_manifests=False,
        strict_boundaries=True,
    )

    text = render_manifests(cfg, _two_module_specs(), image="shop:dev")
    env = _container_env(text)

    assert env["MODULITH_OUTBOX"] == "postgres"
    assert env["MODULITH_SUBSCRIPTION_SOURCE"] == "live"
    assert env["MODULITH_PRODUCTION"] == "true"
    assert env["MODULITH_OBSERVABILITY"] == "false"
    assert env["MODULITH_VERIFY_MANIFESTS"] == "false"
    assert env["MODULITH_STRICT_BOUNDARIES"] == "true"
    assert "hunter2" not in text


def test_render_manifests_leaves_a_setting_at_its_default_to_the_env_secret() -> None:
    """A variable in the manifest beats the Secret, where production turns the outbox on."""
    settings = {
        "outbox": "memory",
        "subscription_source": "manifest",
        "production": False,
        "verify_manifests": True,
        "strict_boundaries": False,
    }
    cfg = _cfg(**settings, explicit_keys=frozenset(settings))

    text = render_manifests(cfg, _two_module_specs(), image="shop:dev")

    assert not {f"MODULITH_{name.upper()}" for name in settings} & set(_container_env(text))
    header = " ".join(text.split("\n---\n", 1)[0].replace("\n#", " ").split())
    assert "wins over the same variable in this Secret" in header


def test_render_manifests_leaves_settings_nobody_set_to_the_pod() -> None:
    env = _container_env(render_manifests(_cfg(), _two_module_specs(), image="shop:dev"))

    assert set(env) == {
        "MODULITH_MODULE",
        "MODULITH_APP_PACKAGE",
        "MODULITH_TOPOLOGY",
        "MODULITH_BROKER",
        "MODULITH_CONTRACTS_MODULE",
        "UVICORN_TIMEOUT_KEEP_ALIVE",
        "UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN",
    }


@pytest.mark.parametrize(
    ("broker", "variables", "expected"),
    [
        ("database", {"MODULITH_BROKER_SCHEMA": "tenant"}, {"MODULITH_BROKER_SCHEMA": "tenant"}),
        ("database", {"MODULITH_DB_SCHEMA": "tenant"}, {"MODULITH_BROKER_SCHEMA": "tenant"}),
        (
            "redis-streams",
            {"MODULITH_STREAM_PREFIX": "shop:", "MODULITH_BROKER_MAX_STREAM_LEN": "500"},
            {"MODULITH_STREAM_PREFIX": "shop:", "MODULITH_STREAM_MAXLEN": "500"},
        ),
    ],
)
def test_render_manifests_carries_broker_options_set_in_the_environment(
    monkeypatch: pytest.MonkeyPatch,
    broker: str,
    variables: dict[str, str],
    expected: dict[str, str],
) -> None:
    """The environment wins over the configuration file here as it does in the broker."""
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    cfg = _cfg(broker=broker, broker_options={"schema": "file", "stream_prefix": "file"})

    env = _container_env(render_manifests(cfg, _two_module_specs(), image="shop:dev"))

    assert env.items() >= expected.items()


def test_render_manifests_names_the_settings_only_the_image_can_carry() -> None:
    cfg = _cfg(
        broker_options={"connect_args": {"password": "hunter2"}, "schema": "shop"},
        outbox="postgres",
        outbox_options={"publisher_id": "secret-id"},
        subscription_source="config",
        subscriptions={"orders": ["fakeapp.inventory.StockReserved"]},
    )

    text = render_manifests(cfg, _two_module_specs(), image="shop:dev")

    header = text.split("\n---\n", 1)[0]
    named = ["broker_options.connect_args", "outbox_options.publisher_id", "subscriptions"]
    assert settings_left_to_the_image(cfg) == named
    assert all(f"#   {name}\n" in header + "\n" for name in named)
    assert "The image must hold the pyproject.toml that sets them" in header
    assert "hunter2" not in text
    assert "secret-id" not in text


def test_render_manifests_keeps_an_option_name_with_a_line_break_inside_the_comment() -> None:
    cfg = _cfg(broker_options={"custom\nkind: Secret": 1})

    text = render_manifests(cfg, _two_module_specs(), image="shop:dev")

    assert "\nkind: Secret" not in text
    assert set(_docs_by_kind(text)) == {"Deployment", "Service", "Ingress"}


def test_render_manifests_readiness_and_liveness_probes() -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)
    orders = next(d for d in by_kind["Deployment"] if d["metadata"]["name"] == "fakeapp-orders")
    container = orders["spec"]["template"]["spec"]["containers"][0]

    assert container["readinessProbe"]["httpGet"]["path"] == "/health"
    assert container["readinessProbe"]["httpGet"]["port"] == 8000
    assert container["livenessProbe"]["tcpSocket"]["port"] == 8000


def test_a_pod_goes_on_serving_before_it_stops_and_has_the_time_for_both(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Requests still reach a pod for some seconds after it is told to stop."""
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")
    env = _container_env(text)
    for deployment in _docs_by_kind(text)["Deployment"]:
        pod = deployment["spec"]["template"]["spec"]
        [container] = pod["containers"]
        interpreter, option, code = container["lifecycle"]["preStop"]["exec"]["command"]
        # What starts the worker is the one program every image has.
        assert (interpreter, option) == (container["command"][0], "-c")
        waited: list[float] = []
        monkeypatch.setattr("time.sleep", waited.append)
        exec(code, {})
        assert waited == [5]
        graceful = int(str(env["UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN"]))
        # What is left is for the consumer and the outbox to finish.
        assert pod["terminationGracePeriodSeconds"] == 5 + graceful + 10


def test_render_manifests_omits_resources() -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)
    orders = next(d for d in by_kind["Deployment"] if d["metadata"]["name"] == "fakeapp-orders")
    container = orders["spec"]["template"]["spec"]["containers"][0]

    assert "resources" not in container


def test_render_manifests_redis_streams_broker_url_and_alias_use_same_secret() -> None:
    cfg = _cfg(broker="redis-streams", broker_options={"url": "redis://example/0"})
    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    by_kind = _docs_by_kind(text)
    container = by_kind["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_by_name = {e["name"]: e for e in container["env"]}

    for var_name in ("MODULITH_BROKER_URL", "REDIS_URL"):
        secret_ref = env_by_name[var_name]["valueFrom"]["secretKeyRef"]
        assert secret_ref == {"name": "fakeapp-broker", "key": "url"}


def test_render_manifests_ingress_paths_sorted_prefix_and_backend() -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)
    ingress = by_kind["Ingress"][0]
    paths = ingress["spec"]["rules"][0]["http"]["paths"]

    assert [p["path"] for p in paths] == ["/inventory", "/orders"]
    assert all(p["pathType"] == "Prefix" for p in paths)
    orders_path = next(p for p in paths if p["path"] == "/orders")
    assert orders_path["backend"]["service"]["name"] == "fakeapp-orders"
    assert orders_path["backend"]["service"]["port"]["number"] == 8000


def test_render_manifests_rejects_module_name_that_is_not_an_identifier() -> None:
    """The Ingress path is the raw module name (it must match the worker's
    ``/<module>`` mount), so a name carrying YAML syntax is refused outright
    instead of being interpolated into a manifest an operator applies as-is."""
    evil_name = (
        "orders\n"
        "          - path: /evil\n"
        "            pathType: Prefix\n"
        "            backend:\n"
        "              service:\n"
        "                name: attacker-svc\n"
        "                port:\n"
        "                  number: 9999"
    )
    specs = [WorkerSpec(module_name=evil_name, package="fakeapp", port=9001)]

    with pytest.raises(ConfigurationError, match="not a dotted Python identifier"):
        render_manifests(_cfg(), specs, image="shop:dev")


def test_render_manifests_ingress_path_is_the_raw_module_name_the_worker_mounts() -> None:
    specs = [WorkerSpec(module_name="order_items", package="fakeapp", port=9001)]

    text = render_manifests(_cfg(), specs, image="shop:dev")

    by_kind = _docs_by_kind(text)
    path = by_kind["Ingress"][0]["spec"]["rules"][0]["http"]["paths"][0]
    assert path["path"] == "/order_items"
    assert '"/order_items"' in text


def test_render_manifests_namespace_and_host_absent_by_default() -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)
    for doc in by_kind["Deployment"] + by_kind["Service"] + by_kind["Ingress"]:
        assert "namespace" not in doc["metadata"]
    assert "host" not in by_kind["Ingress"][0]["spec"]["rules"][0]


def test_render_manifests_namespace_and_host_present_when_passed() -> None:
    text = render_manifests(
        _cfg(), _two_module_specs(), image="shop:dev", namespace="prod", host="api.example.com"
    )

    by_kind = _docs_by_kind(text)
    for doc in by_kind["Deployment"] + by_kind["Service"] + by_kind["Ingress"]:
        assert doc["metadata"]["namespace"] == "prod"
    assert by_kind["Ingress"][0]["spec"]["rules"][0]["host"] == "api.example.com"


@pytest.mark.parametrize(
    "namespace",
    [
        "Prod",
        "prod_namespace",
        "prod\nmetadata:\n  name: injected",
        "prod\x00evil",
    ],
)
def test_render_manifests_rejects_invalid_namespace(namespace: str) -> None:
    with pytest.raises(ConfigurationError, match=r"namespace.*RFC-1123"):
        render_manifests(
            _cfg(),
            [WorkerSpec("orders", "fakeapp", 9001)],
            image="shop:dev",
            namespace=namespace,
        )


@pytest.mark.parametrize(
    "host",
    [
        "https://shop.example.com",
        "shop.example.com/api",
        "shop.example.com:8080",
        "Shop.example.com",
        "shop_front.example.com",
        "10.0.0.7",
        "",
        "shop..example.com",
        ".".join(["a" * 60] * 5),
    ],
)
def test_render_manifests_rejects_a_host_kubernetes_would_refuse(host: str) -> None:
    with pytest.raises(ConfigurationError, match="must be a lower-case DNS name such as"):
        render_manifests(_cfg(), _two_module_specs(), image="shop:dev", host=host)


@pytest.mark.parametrize("host", ["shop.example.com", "*.example.com", "localhost"])
def test_render_manifests_accepts_a_dns_name_as_host(host: str) -> None:
    text = render_manifests(_cfg(), _two_module_specs(), image="shop:dev", host=host)

    assert _docs_by_kind(text)["Ingress"][0]["spec"]["rules"][0]["host"] == host


def test_render_manifests_underscore_module_name_becomes_hyphenated_resource() -> None:
    specs = [WorkerSpec(module_name="order_items", package="fakeapp", port=9001)]
    text = render_manifests(_cfg(), specs, image="shop:dev")

    by_kind = _docs_by_kind(text)
    assert by_kind["Deployment"][0]["metadata"]["name"] == "fakeapp-order-items"
    path = by_kind["Ingress"][0]["spec"]["rules"][0]["http"]["paths"][0]
    assert path["path"] == "/order_items"


@pytest.mark.parametrize("broker", ["shm", "memory"])
def test_render_manifests_single_host_brokers_refuse(broker: str) -> None:
    with pytest.raises(ConfigurationError, match=broker):
        render_manifests(_cfg(broker=broker), _two_module_specs(), image="shop:dev")


def test_render_manifests_database_broker_with_sqlite_url_refuses() -> None:
    cfg = _cfg(broker="database", broker_options={"url": "sqlite:///local.db"})

    with pytest.raises(ConfigurationError, match="sqlite"):
        render_manifests(cfg, _two_module_specs(), image="shop:dev")


def test_render_manifests_database_broker_without_url_renders() -> None:
    cfg = _cfg(broker="database", broker_options={})

    text = render_manifests(cfg, _two_module_specs(), image="shop:dev")

    by_kind = _docs_by_kind(text)
    assert len(by_kind["Deployment"]) == 2


def test_render_manifests_redis_options_use_consumable_aliases() -> None:
    cfg = _cfg(
        broker="redis-streams",
        broker_options={
            "url": "redis://example/0",
            "stream_prefix": "wf",
            "consumer_group": "workers",
            "max_stream_len": 5000,
        },
    )
    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    by_kind = _docs_by_kind(text)
    container = by_kind["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_by_name = {e["name"]: e for e in container["env"]}

    assert env_by_name["MODULITH_STREAM_PREFIX"]["value"] == "wf"
    assert "MODULITH_CONSUMER_GROUP" not in env_by_name  # workers join modulith-<module>
    assert env_by_name["MODULITH_STREAM_MAXLEN"]["value"] == "5000"
    assert "MODULITH_BROKER_STREAM_PREFIX" not in env_by_name
    assert "MODULITH_BROKER_CONSUMER_GROUP" not in env_by_name
    assert "MODULITH_BROKER_MAX_STREAM_LEN" not in env_by_name


def test_render_manifests_carries_every_redis_option_that_has_a_variable() -> None:
    """Read from the adapter's own source, so an option added there is not forgotten here."""
    source = (Path(redis_broker.__file__)).read_text(encoding="utf-8")
    generic = {*re.findall(r'"(MODULITH_BROKER_\w+)"', source), _MAX_PAYLOAD_BYTES_ENV}
    options = _BROKER_OPTION_KEYS["redis-streams"] - {"url"}
    with_variable = {key for key in options if f"MODULITH_BROKER_{key.upper()}" in generic}
    cfg = _cfg(broker="redis-streams", broker_options=dict.fromkeys(options, 7))

    env = _container_env(render_manifests(cfg, _two_module_specs(), image="shop:dev"))

    assert {"dlq_max_stream_len", "max_payload_bytes"} < with_variable < options
    assert settings_left_to_the_image(cfg) == sorted(
        f"broker_options.{key}" for key in options - with_variable
    )
    carried = {name for name, value in env.items() if value == "7"}
    assert len(carried) == len(with_variable)
    assert all(f'"{name}"' in source for name in carried - {_MAX_PAYLOAD_BYTES_ENV})


def test_render_manifests_broker_options_json_encodes_structured_values() -> None:
    cfg = _cfg(
        broker_options={
            "expected_consumer_groups": {"a.B": ["inventory"]},
            "schema": "tenant_orders",
        }
    )
    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    by_kind = _docs_by_kind(text)
    container = by_kind["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_by_name = {e["name"]: e for e in container["env"]}

    assert env_by_name["MODULITH_BROKER_SCHEMA"]["value"] == "tenant_orders"
    assert json.loads(env_by_name["MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS"]["value"]) == {
        "a.B": ["inventory"]
    }


@pytest.mark.parametrize("broker", ["database", "redis-streams"])
def test_render_manifests_forwards_the_retry_backoff(broker: str) -> None:
    cfg = _cfg(
        broker=broker,
        broker_options={"retry_backoff_base_seconds": 0.5, "retry_backoff_cap_seconds": 30},
    )
    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    container = _docs_by_kind(text)["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_by_name = {e["name"]: e["value"] for e in container["env"] if "value" in e}

    assert env_by_name["MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS"] == "0.5"
    assert env_by_name["MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS"] == "30"


def test_render_manifests_forwards_the_database_brokers_connection_check_switch() -> None:
    cfg = _cfg(broker_options={"pool_pre_ping": False})
    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    container = _docs_by_kind(text)["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_by_name = {e["name"]: e["value"] for e in container["env"] if "value" in e}

    # The broker reads "False" as false (test_db_broker's pool_pre_ping tests).
    assert env_by_name["MODULITH_BROKER_POOL_PRE_PING"] == "False"


@pytest.mark.parametrize("broker", ["database", "redis-streams"])
def test_render_manifests_forwards_dispatch_concurrency(broker: str) -> None:
    cfg = _cfg(broker=broker, broker_options={"dispatch_concurrency": 3})
    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    container = _docs_by_kind(text)["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_by_name = {e["name"]: e["value"] for e in container["env"] if "value" in e}

    assert env_by_name["MODULITH_BROKER_DISPATCH_CONCURRENCY"] == "3"


def test_render_manifests_drops_unknown_and_credential_like_broker_options() -> None:
    cfg = _cfg(
        broker_options={
            "URL": "postgresql://admin:db-password-value@example/db",
            "DsN": "postgresql://admin:dsn-password-value@example/db",
            "password": "hunter2",
            "api_token": "token-value",
            "custom": "arbitrary-value",
            "completion_mode": "mark",
            "COMPLETION_MODE": "delete",
        }
    )
    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    by_kind = _docs_by_kind(text)
    container = by_kind["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_names = [entry["name"] for entry in container["env"]]

    assert len(env_names) == len(set(env_names))
    assert env_names.count("MODULITH_BROKER_COMPLETION_MODE") == 1
    for secret in (
        "db-password-value",
        "dsn-password-value",
        "hunter2",
        "token-value",
        "arbitrary-value",
    ):
        assert secret not in text


def test_render_manifests_drops_mixed_case_allowlisted_broker_option() -> None:
    cfg = _cfg(broker_options={"Completion_Mode": "mark"})

    text = render_manifests(cfg, [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev")

    by_kind = _docs_by_kind(text)
    container = by_kind["Deployment"][0]["spec"]["template"]["spec"]["containers"][0]
    env_names = {entry["name"] for entry in container["env"]}
    assert "MODULITH_BROKER_COMPLETION_MODE" not in env_names


def test_render_manifests_k8s_name_collision_raises() -> None:
    specs = [
        WorkerSpec(module_name="order-items", package="fakeapp", port=9001),
        WorkerSpec(module_name="order_items", package="fakeapp", port=9002),
    ]

    with pytest.raises(ConfigurationError, match="order"):
        render_manifests(_cfg(), specs, image="shop:dev")


@pytest.mark.parametrize("port", [0, -1, 65536])
def test_render_manifests_rejects_invalid_port(port: int) -> None:
    with pytest.raises(ConfigurationError, match="port"):
        render_manifests(_cfg(), _two_module_specs(), image="shop:dev", port=port)


def test_render_manifests_long_composite_names_are_valid_and_distinct() -> None:
    package = "shop." + ("a" * 55)
    specs = [
        WorkerSpec(module_name=f"orders_{suffix}", package=package, port=9001)
        for suffix in ("east", "west")
    ]

    text = render_manifests(_cfg(package=package), specs, image="shop:dev")

    names = [doc["metadata"]["name"] for doc in _docs_by_kind(text)["Deployment"]]
    assert len(names) == len(set(names))
    assert all(
        len(name) <= 63 and re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", name)
        for name in names
    )


def test_render_manifests_secret_commands_include_namespace() -> None:
    text = render_manifests(
        _cfg(), [WorkerSpec("orders", "fakeapp", 9001)], image="shop:dev", namespace="prod"
    )

    secret_commands = [
        line for line in text.splitlines() if line.startswith("#   kubectl create secret")
    ]
    assert len(secret_commands) == 2
    assert all("--namespace prod" in command for command in secret_commands)


# ---------------------------------------------------------------------------
# CLI: modulith k8s-manifest
# ---------------------------------------------------------------------------


def test_k8s_manifest_cli_writes_two_deployments_with_image(make_fake_app, monkeypatch, tmp_path):
    make_fake_app({"orders": "", "inventory": ""})
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n"
        'package = "fakeapp"\n'
        'broker = "database"\n'
        "[tool.modulith.workers]\n"
        "default = 2\n"
    )
    output = tmp_path / "f"

    result = runner.invoke(app, ["k8s-manifest", "--output", str(output), "--image", "reg/app:1"])

    assert result.exit_code == 0, result.output
    text = output.read_text()
    assert text.count("kind: Deployment") == 2
    assert text.count("replicas: 2") == 2
    assert 'image: "reg/app:1"' in text


_ROUTER = """
from fastapi import APIRouter

router = APIRouter()

@router.get("/")
def index():
    return {}
"""

_LOGIN_IN_MAIN = """
from fastapi import Depends, FastAPI

from fakeapp.orders import router

def require_login():
    pass

app = FastAPI(dependencies=[Depends(require_login)])
app.include_router(router, prefix="/orders")
"""


@pytest.mark.parametrize("place", ["fakeapp/main.py", "main.py"])
def test_k8s_manifest_cli_names_the_login_check_that_no_pod_runs(
    make_fake_app, tmp_path, place
) -> None:
    make_fake_app({"orders": _ROUTER})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )
    (tmp_path / place).write_text(_LOGIN_IN_MAIN)
    output = tmp_path / "k8s.yaml"

    result = runner.invoke(app, ["k8s-manifest", "--output", str(output)])

    assert result.exit_code == 0, result.output
    assert "kind: Deployment" in output.read_text()
    assert "sets up what no worker runs" in result.stderr
    assert "app dependencies: require_login" in result.stderr


def test_k8s_manifest_cli_keeps_what_the_app_prints_out_of_the_manifest(
    make_fake_app, tmp_path
) -> None:
    main = "print('loading settings from .env')\n" + _LOGIN_IN_MAIN
    make_fake_app({"orders": _ROUTER}, extra_files={"main.py": main})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert set(_docs_by_kind(result.stdout)) == {"Deployment", "Service", "Ingress"}
    assert "loading settings from .env" in result.stderr
    assert "app dependencies: require_login" in result.stderr


@pytest.mark.parametrize(
    ("source", "runs"),
    [
        ("print('did run')\n", False),
        ("print('did run')\nfrom fastapi import FastAPI\napp = FastAPI()\n", True),
        ("print('did run')\nfrom fakeapp.web import create_app\napp = create_app()\n", True),
    ],
    ids=["a script", "an app", "an app factory elsewhere"],
)
def test_k8s_manifest_cli_runs_a_root_main_only_when_it_builds_an_app(
    make_fake_app, tmp_path, source, runs
) -> None:
    web = "from fastapi import FastAPI\ndef create_app():\n    return FastAPI()\n"
    make_fake_app({"orders": _ROUTER}, extra_files={"web.py": web})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )
    (tmp_path / "main.py").write_text(source)

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert ("did run" in result.stderr) is runs
    assert ("there is no fakeapp.main:app to check" in result.stderr) is not runs


def test_k8s_manifest_cli_keeps_stdout_a_manifest_when_the_app_cannot_be_read(
    make_fake_app, tmp_path
) -> None:
    make_fake_app({"orders": _ROUTER}, extra_files={"main.py": "raise RuntimeError('no database')"})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert set(_docs_by_kind(result.stdout)) == {"Deployment", "Service", "Ingress"}
    assert "check of fakeapp.main:app skipped (RuntimeError: no database)" in result.stderr


def test_k8s_manifest_cli_says_that_it_found_no_app_to_check(make_fake_app, tmp_path) -> None:
    make_fake_app({"orders": _ROUTER})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert "there is no fakeapp.main:app to check" in result.stderr


def test_k8s_manifest_cli_default_shm_broker_exits_one(make_fake_app, monkeypatch, tmp_path):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\npackage = "fakeapp"\n')
    state_home = tmp_path / "state-home"
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))

    result = runner.invoke(app, ["k8s-manifest"])

    assert result.exit_code == 1
    assert "shm" in result.output
    assert not state_home.exists()


def test_k8s_manifest_cli_stdout_output_starts_with_comment_and_has_ingress(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert result.output.startswith("# ")
    assert "kind: Ingress" in result.output


def test_k8s_manifest_cli_needs_no_broker_url_in_production(make_fake_app, monkeypatch, tmp_path):
    """The pods read it from a Secret, so the machine that writes the manifest
    need not know it. Starting the application still does."""
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
        'production = true\noutbox = "memory"\n'
    )
    monkeypatch.delenv("MODULITH_BROKER_URL", raising=False)

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert result.stdout.count("kind: Deployment") == 1
    assert "secretKeyRef" in result.stdout
    with pytest.raises(ConfigurationError, match="broker='database' and no URL"):
        load_configuration(topology="processes")


def test_k8s_manifest_cli_still_refuses_what_production_pods_would(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\nproduction = true\n'
    )

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 1
    assert "default in-memory outbox" in result.stderr


@pytest.mark.parametrize("password", ["SECa[b", "SECa]b"])
def test_k8s_manifest_cli_renders_a_database_broker_url_with_a_raw_bracket_in_its_password(
    make_fake_app, monkeypatch, tmp_path, password: str
):
    """SQLAlchemy reads a raw "[" or "]" in a password whole, so the URL loads;
    the SQLite check split it with urllib, which refuses it as an IPv6 host,
    and the command crashed with a traceback."""
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )
    monkeypatch.setenv("MODULITH_BROKER_URL", f"postgresql+asyncpg://app:{password}@db/app")

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert result.output.count("kind: Deployment") == 1
    assert "SEC" not in result.output


@pytest.mark.parametrize(
    ("file", "shell", "written"),
    [("", "postgres", None), ('outbox = "postgres"\n', "memory", "postgres")],
    ids=["set in the shell only", "overridden in the shell"],
)
def test_k8s_manifest_cli_names_a_setting_that_only_this_shell_holds(
    make_fake_app, monkeypatch, tmp_path, file, shell, written
):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(f'[tool.modulith]\npackage = "fakeapp"\n{file}')
    monkeypatch.setenv("MODULITH_BROKER", "database")
    monkeypatch.setenv("MODULITH_BROKER_URL", "postgresql+asyncpg://shop:hunter2@db/broker")
    monkeypatch.setenv("MODULITH_OUTBOX", shell)
    monkeypatch.setenv("MODULITH_OUTBOX_URL", "postgresql+asyncpg://shop:hunter3@db/shop")

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert _container_env(result.stdout).get("MODULITH_OUTBOX") == written
    (note,) = [line for line in result.stderr.splitlines() if "MODULITH_OUTBOX" in line]
    assert "pyproject.toml" in note
    assert "fakeapp-env" in note
    assert "hunter" not in result.output


def test_k8s_manifest_cli_says_nothing_of_a_shell_that_agrees_with_the_file(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\nstrict_boundaries = true\n'
    )
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "true")

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert _container_env(result.stdout)["MODULITH_STRICT_BOUNDARIES"] == "true"
    assert "MODULITH_STRICT_BOUNDARIES" not in result.stderr


def test_k8s_manifest_cli_says_which_settings_the_image_must_hold(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "redis-streams"\n'
        "[tool.modulith.broker_options]\nbatch_size = 10\n"
    )

    result = runner.invoke(app, ["k8s-manifest", "--output", "-"])

    assert result.exit_code == 0, result.output
    assert "the pyproject.toml in the image: broker_options.batch_size" in result.stderr
    assert "note:" not in result.stdout


@pytest.mark.parametrize(
    ("pyproject", "arguments", "message"),
    [
        ("[tool.modulith.workers]\nordres = 2\n", [], "ordres"),
        ("", ["--host", "https://shop.example.com"], "host 'https://shop.example.com' must be"),
    ],
    ids=["worker-count-for-no-module", "host-with-a-scheme"],
)
def test_k8s_manifest_cli_reports_a_mistake_without_a_traceback(
    make_fake_app, monkeypatch, tmp_path, pyproject, arguments, message
):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n{pyproject}'
    )

    result = runner.invoke(app, ["k8s-manifest", "--output", "-", *arguments])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert message in result.stderr


def test_generated_header_names_the_outbox_url_as_a_required_env_secret_key() -> None:
    text = render_manifests(_cfg(outbox="postgres"), _two_module_specs(), image="shop:dev")

    header = text.split("\n---\n", 1)[0]
    assert "MODULITH_OUTBOX_URL" in header
    assert "fakeapp-env" in header
    assert 'outbox is not "memory"' in header
    assert "never required" not in header


def test_module_docstring_names_the_outbox_url_as_a_required_env_secret_key() -> None:
    from modulith import k8s

    assert k8s.__doc__ is not None
    assert "MODULITH_OUTBOX_URL" in k8s.__doc__
    assert '``outbox`` is not ``"memory"``' in k8s.__doc__
