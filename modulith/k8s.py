"""Kubernetes manifest generator for the process-per-module topology.

Renders one Deployment + Service per discovered module plus a single
Ingress fanning out ``/<module>`` paths to each module's Service, matching
the process-per-module shape ``modulith.supervisor`` runs locally: one
``modulith._worker:create_app`` uvicorn process per module, health-checked
via the ``/health`` endpoint that worker exposes.

Stdlib-only by design: SQLAlchemy and PyYAML are both optional extras (see
``pyproject.toml``), so manifests are hand-assembled YAML text rather than
parsed/rendered through either library. The broker connection URL is never
embedded in the manifest — it is expected to live in a Kubernetes Secret,
created once per cluster/namespace outside of this generator::

    kubectl create secret generic <package>-broker \\
        --from-literal=url=<broker connection URL>

Every container also references a ``<package>-env`` Secret (``envFrom``,
``optional: true``, so applying never requires it) for any additional
environment variables an operator wants injected without editing the
generated manifest. Whenever ``outbox`` is not ``"memory"`` that Secret must
carry ``MODULITH_OUTBOX_URL`` — the business database's async SQLAlchemy URL —
unless the image's ``[tool.modulith]`` already sets ``outbox_url``; a worker
with a durable outbox and no store refuses to start::

    kubectl create secret generic <package>-env \\
        --from-literal=MODULITH_OUTBOX_URL=<async SQLAlchemy URL>
"""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import unicodedata

from ._uvicorn import CONTAINER_ENV
from .config import (
    Configuration,
    ConfigurationError,
    _configured_broker_url,
    _env_str,
    _read_env_vars,
    _read_pyproject,
)
from .supervisor import _REDIS_BROKER_ENV_ALIASES, WorkerSpec

# Generated manifests always read broker credentials from this Secret key.
_BROKER_SECRET_KEY = "url"

_URL_LIKE_OPTION_KEYS = frozenset({"url", "dsn"})

_SINGLE_HOST_BROKERS = frozenset({"memory", "shm"})

# Forward only documented database option env vars; credentials stay in a Secret.
_DATABASE_BROKER_OPTION_KEYS = frozenset(
    {
        "batch_size",
        "busy_timeout_ms",
        "completion_mode",
        "dispatch_concurrency",
        "expected_consumer_groups",
        "max_delivery_attempts",
        "max_overflow",
        "max_payload_bytes",
        "no_subscriber_policy",
        "no_subscriber_wait_poll_interval_ms",
        "no_subscriber_wait_timeout_seconds",
        "orphan_replay_policy",
        "orphan_retention_seconds",
        "poll_interval_ms",
        "pool_pre_ping",
        "pool_size",
        "prune_interval_seconds",
        "reclaim_stale_seconds",
        "retention_age_seconds",
        "retention_count",
        "retry_backoff_base_seconds",
        "retry_backoff_cap_seconds",
        "schema",
        "sqlite_synchronous",
        "state_dir",
    }
)

# Redis accepts these established names; its other options lack an environment contract.
_REDIS_OPTION_ENV_NAMES = {
    "max_stream_len": _REDIS_BROKER_ENV_ALIASES["MODULITH_BROKER_MAX_STREAM_LEN"],
    "stream_prefix": _REDIS_BROKER_ENV_ALIASES["MODULITH_BROKER_STREAM_PREFIX"],
    "retry_backoff_base_seconds": "MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS",
    "retry_backoff_cap_seconds": "MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS",
    "dispatch_concurrency": "MODULITH_BROKER_DISPATCH_CONCURRENCY",
}

# Read by a worker and settable from the environment. The others are the
# supervisor's, or are already in every pod's environment.
_POD_SETTINGS = (
    "outbox",
    "subscription_source",
    "production",
    "observability",
    "verify_manifests",
    "strict_boundaries",
)

# A pod that is told to stop still gets requests until every node has taken it off
# its list, which takes a few seconds, so it goes on serving for that long first. With
# Python, the one program the image surely has: a minimal image has no `sleep`, and
# Kubernetes knows a `sleep` of its own only from 1.30 on.
_PRE_STOP_S = 5
# That wait, the open requests' time, and 10 s for the consumer and the outbox.
_GRACE_PERIOD_S = _PRE_STOP_S + int(CONTAINER_ENV["UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN"]) + 10

_RFC1123_LABEL = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_K8S_NAME_MAX_LENGTH = 63
_K8S_HASH_LENGTH = 10


def k8s_name(name: str) -> str:
    """Normalize a package/module name into an RFC-1123 DNS label.

    Long names retain a readable prefix and a stable hash suffix so distinct
    inputs do not collapse merely because Kubernetes limits labels to 63 bytes.
    """
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:_K8S_HASH_LENGTH]
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    normalized = re.sub(r"[^a-z0-9]+", "-", ascii_name.lower()).strip("-")

    if not normalized:
        if any(character.isalnum() for character in name):
            normalized = f"x-{digest}"
        else:
            raise ConfigurationError(
                f"{name!r} cannot produce a non-empty Kubernetes RFC-1123 name"
            )

    if len(normalized) > _K8S_NAME_MAX_LENGTH:
        prefix_length = _K8S_NAME_MAX_LENGTH - _K8S_HASH_LENGTH - 1
        prefix = normalized[:prefix_length].rstrip("-")
        normalized = f"{prefix}-{digest}"

    if not _RFC1123_LABEL.fullmatch(normalized):
        raise ConfigurationError(f"{name!r} cannot produce a valid Kubernetes RFC-1123 name")
    return normalized


def _is_dns_name(host: str) -> bool:
    """Whether Kubernetes accepts ``host`` in an Ingress: a DNS name, not an address."""
    labels = host.split(".")
    return (
        len(host) <= 253
        and all(_RFC1123_LABEL.fullmatch(label) for label in labels)
        and not labels[-1].isdigit()
    )


def _is_sqlite_url(url: str) -> bool:
    """True when ``url`` names the SQLite backend (any driver).

    Mirrors ``adapters.db_broker._is_sqlite_url`` without importing
    SQLAlchemy (an optional extra this stdlib-only module must not depend
    on): the backend name is the URL scheme with any ``+driver`` suffix
    stripped, exactly as SQLAlchemy's ``make_url().get_backend_name()``
    computes it. Only the scheme is read: urllib refuses a raw "[" or "]" in
    a password, which SQLAlchemy reads whole.
    """
    scheme = url.partition(":")[0]
    return scheme.split("+", 1)[0].lower() == "sqlite"


def single_host_broker(cfg: Configuration) -> str | None:
    """The configured broker, when it cannot connect processes on two hosts."""
    if cfg.broker in _SINGLE_HOST_BROKERS:
        return f"the {cfg.broker!r} broker"
    if cfg.broker == "database":
        url = _configured_broker_url(cfg.broker_options)
        if url is not None and _is_sqlite_url(url):
            return "the 'database' broker on a SQLite file"
    return None


def require_shared_broker(cfg: Configuration) -> None:
    """Raise ``ConfigurationError`` for a broker that cannot be shared across pods."""
    if cfg.broker in _SINGLE_HOST_BROKERS:
        raise ConfigurationError(
            f"the {cfg.broker!r} broker only works within a single process/host and "
            "cannot back a Kubernetes deployment where each module runs in its own "
            'pod; set broker = "database" or broker = "redis-streams" under '
            "[tool.modulith] before generating manifests"
        )
    if single_host_broker(cfg) is not None:
        raise ConfigurationError(
            "the database broker is configured with a sqlite:// URL, which — "
            "like the shm broker — lives on a single host's filesystem and "
            "cannot be shared across Kubernetes pods; point "
            "[tool.modulith.broker_options].url at a networked database "
            "(postgresql://, mysql://) before generating manifests"
        )


def _broker_option_env(cfg: Configuration) -> dict[str, str]:
    """The broker options in effect here, by the environment variable a pod reads them from.

    The environment wins over the configuration file, as in the broker itself.
    """
    if cfg.broker == "database":
        names = {key: f"MODULITH_BROKER_{key.upper()}" for key in _DATABASE_BROKER_OPTION_KEYS}
    elif cfg.broker == "redis-streams":
        names = _REDIS_OPTION_ENV_NAMES
    else:
        return {}
    env: dict[str, str] = {}
    for key, name in sorted(names.items()):
        value: object = _env_str(name) or _env_str(f"MODULITH_BROKER_{key.upper()}")
        if value is None and key == "schema":
            value = _env_str("MODULITH_DB_SCHEMA")
        if value is None:
            value = cfg.broker_options.get(key)
        if value is not None:
            env[name] = json.dumps(value) if isinstance(value, (dict, list)) else str(value)
    return env


def _settings_env(cfg: Configuration) -> tuple[dict[str, str], list[str]]:
    """The settings besides the broker's that change what a pod does, by variable.

    Only those that differ from the default: a variable of the container wins over
    the ``<package>-env`` Secret, so a default written down would undo what the
    Secret sets. For the same reason a value that comes from this command's own
    environment is left out, and its variable is in the second item.
    """
    defaults, shell = Configuration(), _read_env_vars()
    env: dict[str, str] = {}
    left_out: list[str] = []
    for name in _POD_SETTINGS:
        variable = f"MODULITH_{name.upper()}"
        value, default = getattr(cfg, name), getattr(defaults, name)
        if name in shell and shell[name] == value:
            value = _read_pyproject().get(name, default)
            if value != shell[name]:
                left_out.append(variable)
        if value != default:
            env[variable] = str(value).lower() if isinstance(value, bool) else str(value)
    return env, left_out


def env_secret(package: str) -> str:
    """The name of the Secret that holds the pods' additional variables."""
    return k8s_name(f"{k8s_name(package)}-env")


def settings_of_this_shell(cfg: Configuration) -> list[str]:
    """The variables that change what a pod does and that only this environment sets."""
    return _settings_env(cfg)[1]


def settings_left_to_the_image(cfg: Configuration) -> list[str]:
    """Settings a pod needs that no environment variable can carry.

    They come from pyproject.toml, so the image has to hold that file.
    """
    carried = {*_DATABASE_BROKER_OPTION_KEYS} if cfg.broker == "database" else set()
    if cfg.broker == "redis-streams":
        carried = {*_REDIS_OPTION_ENV_NAMES}
    left = [
        f"broker_options.{key}"
        for key in cfg.broker_options
        if key not in carried | _URL_LIKE_OPTION_KEYS
    ]
    if cfg.outbox != "memory":
        left += [f"outbox_options.{key}" for key in cfg.outbox_options]
    if cfg.subscription_source == "config" and cfg.subscriptions:
        left.append("subscriptions")
    # A quoted TOML key can hold a line break, which would end the comment it goes into.
    return sorted(name if name.isprintable() else ascii(name) for name in left)


def render_manifests(
    cfg: Configuration,
    specs: list[WorkerSpec],
    *,
    image: str,
    port: int = 8000,
    namespace: str | None = None,
    host: str | None = None,
) -> str:
    """Render a multi-document YAML manifest for ``specs``.

    One Deployment + Service per spec, plus a single Ingress routing
    ``/<module_name>`` to each module's Service. Raises
    ``ConfigurationError`` for invalid ports or names, resource-name
    collisions, or brokers that cannot be shared across pods.
    """
    if type(port) is not int or not 1 <= port <= 65535:
        raise ConfigurationError(f"port must be an integer from 1 to 65535, got {port!r}")
    if namespace is not None and not _RFC1123_LABEL.fullmatch(namespace):
        raise ConfigurationError(
            f"namespace {namespace!r} must be an RFC-1123 DNS label of at most 63 characters"
        )
    if host is not None and not _is_dns_name(host.removeprefix("*.")):
        raise ConfigurationError(
            f"host {host!r} must be a lower-case DNS name such as shop.example.com or "
            "*.example.com, without a scheme, port or path"
        )
    require_shared_broker(cfg)

    package = cfg.package or ""
    pkg_name = k8s_name(package)
    resource_names: dict[str, str] = {}
    modules_by_resource_name: dict[str, str] = {}
    for spec in specs:
        if not all(part.isidentifier() for part in spec.module_name.split(".")):
            raise ConfigurationError(
                f"module name {spec.module_name!r} is not a dotted Python identifier; "
                "the worker imports it as a module and serves it under /<module_name>"
            )
        module_name = k8s_name(spec.module_name)
        name = k8s_name(f"{pkg_name}-{module_name}")
        if name in modules_by_resource_name:
            raise ConfigurationError(
                f"modules {modules_by_resource_name[name]!r} and {spec.module_name!r} "
                f"both normalize to the Kubernetes resource name {name!r} — rename one of them"
            )
        modules_by_resource_name[name] = spec.module_name
        resource_names[spec.module_name] = name

    broker_secret_name = k8s_name(f"{pkg_name}-broker")
    env_secret_name = env_secret(package)
    namespace_arg = f" --namespace {shlex.quote(namespace)}" if namespace is not None else ""
    header = (
        "# Generated by `modulith k8s-manifest`.\n"
        "#\n"
        f"# Before applying, create the broker connection Secret:\n"
        f"#   kubectl create secret generic {broker_secret_name} "
        f"--from-literal={_BROKER_SECRET_KEY}=<broker connection URL>{namespace_arg}\n"
        "#\n"
        "# Create an env Secret for any extra variables a module needs. It is\n"
        "# referenced with `optional: true`, so applying never requires it, but when\n"
        '# outbox is not "memory" it must carry MODULITH_OUTBOX_URL (the business\n'
        "# database's async SQLAlchemy URL): a pod refuses to start with no outbox\n"
        "# store, unless the image's [tool.modulith] already sets outbox_url:\n"
        f"#   kubectl create secret generic {env_secret_name} "
        f"--from-literal=MODULITH_OUTBOX_URL=<async SQLAlchemy URL>{namespace_arg}\n"
        "# A variable that a container below lists under `env` wins over the same variable\n"
        "# in this Secret.\n"
    )
    if left := settings_left_to_the_image(cfg):
        header += (
            "#\n"
            "# These settings have no environment variable, so they are not in this file.\n"
            "# The image must hold the pyproject.toml that sets them, in its working\n"
            "# directory or one above it:\n"
        )
        header += "".join(f"#   {name}\n" for name in left)

    documents = [header.rstrip("\n")]
    for spec in specs:
        name = resource_names[spec.module_name]
        documents.append(
            _deployment(
                cfg,
                spec,
                image=image,
                port=port,
                name=name,
                broker_secret_name=broker_secret_name,
                env_secret_name=env_secret_name,
                namespace=namespace,
            )
        )
        documents.append(_service(spec, port=port, name=name, namespace=namespace))
    documents.append(
        _ingress(
            specs,
            resource_names,
            port=port,
            pkg_name=pkg_name,
            namespace=namespace,
            host=host,
        )
    )
    return "\n---\n".join(documents) + "\n"


def _yaml_str(value: str) -> str:
    """A YAML-safe double-quoted scalar. JSON string escaping is a valid
    subset of YAML's double-quoted scalar escaping, so ``json.dumps`` is
    reused rather than duplicating an escaper."""
    return json.dumps(value)


def _metadata_lines(*, indent: str, name: str, namespace: str | None, extra: str = "") -> str:
    lines = [f"{indent}name: {_yaml_str(name)}"]
    if namespace is not None:
        lines.append(f"{indent}namespace: {_yaml_str(namespace)}")
    if extra:
        lines.append(extra)
    return "\n".join(lines)


def _env_lines(cfg: Configuration, spec: WorkerSpec, broker_secret_name: str) -> list[str]:
    """Build container env entries while keeping broker credentials in a Secret."""
    entries: dict[str, str] = {
        "MODULITH_MODULE": f"              value: {_yaml_str(spec.module_name)}",
        "MODULITH_APP_PACKAGE": f"              value: {_yaml_str(spec.package)}",
        "MODULITH_TOPOLOGY": '              value: "processes"',
        "MODULITH_BROKER": f"              value: {_yaml_str(cfg.broker)}",
        "MODULITH_CONTRACTS_MODULE": (f"              value: {_yaml_str(cfg.contracts_module)}"),
    }
    for name, value in (_settings_env(cfg)[0] | CONTAINER_ENV).items():
        entries[name] = f"              value: {_yaml_str(value)}"

    secret_ref = (
        "              valueFrom:\n"
        "                secretKeyRef:\n"
        f"                  name: {_yaml_str(broker_secret_name)}\n"
        f"                  key: {_yaml_str(_BROKER_SECRET_KEY)}"
    )
    url_vars = ["MODULITH_BROKER_URL"]
    if cfg.broker == "redis-streams":
        url_vars.append(_REDIS_BROKER_ENV_ALIASES["MODULITH_BROKER_URL"])
    for var_name in url_vars:
        entries[var_name] = secret_ref

    for name, value in _broker_option_env(cfg).items():
        entries[name] = f"              value: {_yaml_str(value)}"

    lines: list[str] = []
    for var_name, snippet in entries.items():
        lines.append(f"            - name: {_yaml_str(var_name)}")
        lines.append(snippet)
    return lines


def _deployment(
    cfg: Configuration,
    spec: WorkerSpec,
    *,
    image: str,
    port: int,
    name: str,
    broker_secret_name: str,
    env_secret_name: str,
    namespace: str | None,
) -> str:
    """Render one Deployment document."""
    env_block = "\n".join(_env_lines(cfg, spec, broker_secret_name))
    metadata = _metadata_lines(
        indent="  ",
        name=name,
        namespace=namespace,
        extra=f"  labels:\n    app: {_yaml_str(name)}",
    )
    return f"""apiVersion: apps/v1
kind: Deployment
metadata:
{metadata}
spec:
  replicas: {spec.worker_count}
  selector:
    matchLabels:
      app: {_yaml_str(name)}
  template:
    metadata:
      labels:
        app: {_yaml_str(name)}
    spec:
      terminationGracePeriodSeconds: {_GRACE_PERIOD_S}
      containers:
        - name: {_yaml_str(name)}
          image: {_yaml_str(image)}
          command:
            - "python"
            - "-m"
            - "uvicorn"
            - "modulith._worker:create_app"
            - "--factory"
            - "--host"
            - "0.0.0.0"
            - "--port"
            - {_yaml_str(str(port))}
          ports:
            - containerPort: {port}
          env:
{env_block}
          envFrom:
            - secretRef:
                name: {_yaml_str(env_secret_name)}
                optional: true
          lifecycle:
            preStop:
              exec:
                command: ["python", "-c", "import time; time.sleep({_PRE_STOP_S})"]
          readinessProbe:
            httpGet:
              path: /health
              port: {port}
          livenessProbe:
            tcpSocket:
              port: {port}
"""


def _service(spec: WorkerSpec, *, port: int, name: str, namespace: str | None) -> str:
    """Render one Service document."""
    metadata = _metadata_lines(indent="  ", name=name, namespace=namespace)
    return f"""apiVersion: v1
kind: Service
metadata:
{metadata}
spec:
  selector:
    app: {_yaml_str(name)}
  ports:
    - port: {port}
      targetPort: {port}
"""


def _ingress(
    specs: list[WorkerSpec],
    resource_names: dict[str, str],
    *,
    port: int,
    pkg_name: str,
    namespace: str | None,
    host: str | None,
) -> str:
    """Render the single Ingress document routing to every module's Service."""
    path_entries = []
    for spec in sorted(specs, key=lambda s: s.module_name):
        name = resource_names[spec.module_name]
        path = _yaml_str(f"/{spec.module_name}")
        path_entries.append(
            f"""          - path: {path}
            pathType: Prefix
            backend:
              service:
                name: {_yaml_str(name)}
                port:
                  number: {port}"""
        )
    paths_block = "\n".join(path_entries)
    rule_lines = []
    if host is not None:
        rule_lines.append(f"    - host: {_yaml_str(host)}")
        rule_lines.append("      http:")
    else:
        rule_lines.append("    - http:")
    rule_lines.append("        paths:")
    rule_lines.append(paths_block)
    rules_block = "\n".join(rule_lines)
    metadata = _metadata_lines(
        indent="  ", name=k8s_name(f"{pkg_name}-ingress"), namespace=namespace
    )
    return f"""apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
{metadata}
spec:
  rules:
{rules_block}
"""
