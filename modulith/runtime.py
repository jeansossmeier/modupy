"""The modulith runtime singleton.

Holds global state: configuration, plugin manager, event bus, modules.
Lazily initializes on first use — importing modulith does no work,
@listener registrations are queued, and the first publish() call triggers
bootstrap.

This pattern is what makes "just import and use" feel natural. The user
doesn't construct anything; the framework constructs itself when needed.
"""

from __future__ import annotations

import asyncio
import difflib
import importlib.machinery
import logging
import os
import pkgutil
import sys
import threading
from collections.abc import Callable, Collection
from contextvars import ContextVar
from dataclasses import fields, replace
from datetime import UTC, datetime
from types import ModuleType
from typing import Any
from uuid import uuid4

import modulith

from ._errors import exception_summary
from .brokers import BrokerRegistry, ConsumerRegistry, _split_broker_target
from .config import (
    Configuration,
    ConfigurationError,
    _redact_broker_url,
    _redact_urls,
    _sqlalchemy_url,
    _unknown_keys_message,
    load_configuration,
)
from .discovery import detect_application_package
from .event_bus import InMemoryEventBus, _require_async_handler
from .manager import create_plugin_manager
from .types import EventPublication, EventPublishReceipt, ModuleInfo

logger = logging.getLogger("modulith")


def _is_regular_package(module: Any) -> bool:
    """Whether ``module`` is a package with an ``__init__``, not a namespace folder.

    Reads the module's own namespace: ``getattr``/``hasattr`` would run a PEP 562
    ``__getattr__``, which can raise or answer ``__path__`` for a plain file. A
    package loaded without ``__file__`` (custom loader) still counts; a PEP 420
    namespace package is told apart by its loader.
    """
    if not isinstance(module, ModuleType):
        return False
    namespace = vars(module)
    spec = namespace.get("__spec__")
    return namespace.get("__path__") is not None and not isinstance(
        getattr(spec, "loader", None), importlib.machinery.NamespaceLoader
    )


def _broker_hint(scheme: str) -> str:
    """What to configure instead of ``scheme``, which no adapter serves."""
    close = difflib.get_close_matches(scheme, ("shm", "database", "redis-streams"), n=1, cutoff=0.5)
    meant = f"Did you mean {close[0]!r}? " if close and close[0] != scheme else ""
    return (
        f"{meant}modupy ships 'shm', 'database' and 'redis-streams'; a plugin registers any other."
    )


# Broker header naming the module packages whose process published the event,
# comma-separated, so a consumer can tell which listeners already ran at the
# publisher (see ``Runtime.publisher_modules`` for the co-hosted module whose
# listener failed there). Absent when the publisher hosts no module. The outbox
# stores the same name in the row's carrier
# (``builtin.outbox._dispatch_broker_route``), so keep one spelling.
_PUBLISHER_MODULE_HEADER = "publisher_module"


class _ModuleListeners:
    """The listeners one co-hosted module owns, read the way consumers read a bus.

    A worker hosting several modules runs one consumer per module, each in that
    module's own consumer group, so each one subscribes to, allow-lists and
    dispatches only its module's listeners.
    """

    def __init__(self, bus: Any, owns: Callable[[Callable[..., Any]], bool]) -> None:
        self._bus = bus
        self._owns = owns

    def listeners_for(self, event_type: type) -> list[Callable[..., Any]]:
        return [h for h in self._bus.listeners_for(event_type) if self._owns(h)]

    def registered_event_types(self) -> list[type]:
        return [t for t in self._bus.registered_event_types() if self.listeners_for(t)]


# Set only by the CLI inspection commands (see ``cli._bootstrap_or_exit``).
# While true, a bootstrap under ``strict_boundaries`` does not abort on
# boundary violations, because the command reports them under its own contract.
_inspection_bootstrap: ContextVar[bool] = ContextVar("modulith_inspection_bootstrap", default=False)

# Strong references for fire-and-forget background tasks (currently just the
# best-effort provisional-broker close below). asyncio only holds a weak
# reference to a scheduled task — without this, the task can be garbage
# collected before it runs.
_background_tasks: set[asyncio.Task[Any]] = set()

# The hooks that hand plugins an ``EventPublication``. None of modulith's own
# hookimpls reads the publication's ``payload`` — observability uses only
# ``id``, and the outbox's after-publish hookimpl is a no-op on the in-memory
# path — so when every registered implementation of all four lives inside
# modulith, the bytes are provably unobservable and need never be produced.
_PUBLICATION_HOOKS = (
    "modulith_after_event_published",
    "modulith_on_listener_dispatch",
    "modulith_on_listener_error",
    "modulith_on_listener_complete",
)

# Every top-level name in the ``modulith`` package, as a dotted prefix
# (``modulith.builtin``, ``modulith.adapters``, …). Used to tell a
# hookimpl shipped with this package from a third-party one: ``modulith``
# is a regular package, so its ``__path__`` is its own directory alone —
# no external code can ever become a real top-level subpackage of it.
# ``pkgutil.iter_modules`` lists without importing anything, so computing
# this has no import side effects (no SQLAlchemy, no adapters).
_BUILTIN_PLUGIN_PREFIXES = tuple(
    sorted(f"modulith.{m.name}" for m in pkgutil.iter_modules(modulith.__path__))
)


def _is_builtin_plugin_module(name: str) -> bool:
    """True when a hookimpl's ``__module__`` belongs to the modulith package.

    Matches the package itself and any module under a real top-level
    subpackage. A third-party plugin that merely *names* itself after the
    package (``modulith_extras.*``, or even ``modulith.plugins.custom``)
    is external by this test — its dotted path is not one of the
    package's own directories.
    """
    return name == "modulith" or name.startswith(_BUILTIN_PLUGIN_PREFIXES)


def _importing_module_names() -> tuple[str, ...]:
    """Names of the modules whose import is on the caller's stack, innermost first."""
    names: list[str] = []
    frame: Any = sys._getframe(1)
    while frame is not None:
        name = frame.f_globals.get("__name__")
        if frame.f_code.co_name == "<module>" and isinstance(name, str):
            names.append(name)
        frame = frame.f_back
    return tuple(names)


def _set_journal_mode_wal(dbapi_connection: Any, _record: Any) -> None:
    """``connect`` listener that runs ``PRAGMA journal_mode=WAL``.

    The pragma is the only change: unlike the database broker's
    ``_install_sqlite_pragmas``, it leaves ``busy_timeout`` and
    ``synchronous`` at SQLite's defaults, so the outbox keeps its durability.
    """
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("PRAGMA journal_mode=WAL")
    finally:
        cursor.close()


class Runtime:
    """The lazily-initialized modulith runtime.

    A single instance lives at module scope (`_runtime` below); decorators
    and publish() reach through it. Bootstrap happens once, the first
    time any operation requires it. Subsequent calls are fast — the
    bootstrapped flag short-circuits the lock.
    """

    def __init__(self) -> None:
        # Bootstrap state.
        self._bootstrapped = False
        # Lock around the bootstrap path so concurrent first-uses don't
        # race. After bootstrap, the flag is read without locking.
        # REENTRANT: bootstrap imports application code (discovery) and runs
        # plugin hooks while holding it; a module-level @listener decorator or
        # a plugin calling back into the runtime on the same thread re-enters
        # it, which a plain Lock would turn into a self-deadlock.
        self._lock = threading.RLock()
        # The thread currently running _bootstrap(), or None. Lets re-entrant
        # calls (configure()/ensure_bootstrapped()/publish_sync() reached from
        # code imported or hooked *during* bootstrap) fail fast with a clear
        # error instead of recursing into a second bootstrap or silently
        # mutating state the current bootstrap already consumed.
        self._bootstrapping_thread: int | None = None

        # Caller-supplied overrides via configure(). Applied during boot.
        self._config_overrides: dict[str, Any] = {}

        # Populated during _bootstrap().
        self._config: Configuration | None = None
        self._plugin_manager: Any = None
        self._event_bus: InMemoryEventBus | None = None
        self._broker_registry: BrokerRegistry | None = None
        self._consumer_registry: ConsumerRegistry | None = None
        self._modules: list[ModuleInfo] = []

        # Listeners registered before bootstrap go here, then flush
        # into the real event bus once it exists.
        self._pending_listeners: list[tuple[type, Callable[..., Any]]] = []

        # Module package whose import registered each listener (see
        # _owning_module_package), and the module packages a process-topology
        # worker hosts: the first, plus any others sharing its process. With a
        # hosted module set, only their own and untagged listeners (counted as
        # the first's) are consumed, dispatched or counted as local; with none
        # (single topology) every listener is local.
        self._listener_owners: dict[Callable[..., Any], str] = {}
        self._hosted_module: str | None = None
        self._cohosted_modules: tuple[str, ...] = ()
        # Event types a module in another process consumes, fully qualified,
        # as the supervisor gave them to a worker hosting several modules
        # (see host_module); None when it gave none.
        self._remote_event_types: frozenset[str] | None = None
        # Set once a worker's consumer subscriptions and serializer allow-list
        # are computed from the listeners then registered; later listeners
        # are local-only (see register_listener).
        self._consumer_built = False
        # Importing-module names of listeners registered before the
        # configuration (and so the application package) is known, such as
        # module packages an entry-point plugin imports while the plugin
        # manager loads. Resolved into _listener_owners at the commit point.
        self._unresolved_listener_modules: dict[Callable[..., Any], tuple[str, ...]] = {}

        # The (store, engine) pair bind_configured_outbox built from
        # ``outbox_url``; shutdown() disposes both.
        self._owned_outbox: tuple[Any, Any] | None = None
        self._warned_missing_outbox_store = False
        self._warned_unbound_session = False
        self._warned_unheard: set[str] = set()
        self._warned_unroutable: set[str] = set()

        # Plugins injected programmatically (not via entry points), registered
        # at bootstrap. Embedding contexts — most notably the pytest plugin's
        # event-capturing spy — append here before triggering bootstrap.
        self._extra_plugins: list[Any] = []

        # Plugin names to skip at bootstrap — forwarded to
        # create_plugin_manager(disable=...). Set via
        # configure(disable_plugins=[...]); the extra_plugins counterpart.
        # This is what makes the documented escape hatches (e.g.
        # disable=['modulith.observe-shield'], or replacing a built-in)
        # reachable from application configuration.
        self._disabled_plugins: list[str] = []

    # ----- Accessors (read-only views for plugins and tooling) -------------

    @property
    def broker_registry(self) -> BrokerRegistry | None:
        """The broker dispatch registry, or None before bootstrap."""
        return self._broker_registry

    @property
    def consumer_registry(self) -> ConsumerRegistry | None:
        """The consumer factory registry, or None before bootstrap."""
        return self._consumer_registry

    @property
    def plugin_manager(self) -> Any:
        """The pluggy PluginManager, or None before bootstrap."""
        return self._plugin_manager

    @property
    def event_bus(self) -> InMemoryEventBus | None:
        """The in-memory event bus, or None before bootstrap."""
        return self._event_bus

    @property
    def config(self) -> Configuration | None:
        """The resolved configuration, or None before bootstrap."""
        return self._config

    @property
    def modules(self) -> list[ModuleInfo]:
        """Discovered application modules (empty before bootstrap).

        A read-only snapshot for tooling (the CLI's ``info``/``verify``/
        ``docs`` commands) — mutating the returned list does not affect
        the runtime's own module set.
        """
        return list(self._modules)

    # ----- Public API -------------------------------------------------------

    def configure(self, **overrides: Any) -> None:
        """Set configuration overrides. Must be called before bootstrap.

        Holds the bootstrap lock while checking the flag and recording the
        override, mirroring ensure_bootstrapped's double-checked locking. Read
        the flag without the lock and a configure() racing a concurrent
        first-publish could pass the guard *after* _bootstrap already consumed
        _config_overrides — silently dropping the override instead of raising.

        Beyond Configuration fields, one runtime-level kwarg is accepted:
        ``disable_plugins`` — a list/tuple of plugin names to skip at
        bootstrap (built-in module paths, entry-point names, or the
        observe-shield's ``modulith.observe-shield``), forwarded to
        ``create_plugin_manager(disable=...)``.
        """
        with self._lock:
            if self._bootstrapping_thread == threading.get_ident():
                # Re-entered from code running *inside* bootstrap (a module
                # imported by discovery, or a plugin hook). The configuration
                # was already resolved in step 1, so the override would be
                # silently dropped — fail loudly instead. (The reentrant lock
                # lets us get here rather than deadlocking forever.)
                raise ConfigurationError(
                    "configure() called while modulith is bootstrapping (from "
                    "module import code or a plugin hook). Configuration is "
                    "already resolved at this point — call configure() at "
                    "application startup, before the first @listener "
                    "registration or publish() call."
                )
            if self._bootstrapped:
                raise ConfigurationError(
                    "configure() cannot be called after modulith has bootstrapped. "
                    "Call it at application startup, before any @listener "
                    "registration or publish() call."
                )
            known = {field.name for field in fields(Configuration)} - {"explicit_keys"}
            known.add("disable_plugins")
            if unknown := overrides.keys() - known:
                raise ConfigurationError(_unknown_keys_message("config keys", unknown, known))
            # Runtime-level (non-Configuration) override: plugin names to skip
            # at bootstrap. Validated here — a bare string would silently
            # iterate as characters, disabling nothing.
            if "disable_plugins" in overrides:
                disable = overrides.pop("disable_plugins")
                if (
                    isinstance(disable, str)
                    or not isinstance(disable, list | tuple)
                    or not all(isinstance(name, str) for name in disable)
                ):
                    raise ConfigurationError(
                        "disable_plugins must be a list/tuple of plugin-name "
                        "strings, e.g. configure(disable_plugins="
                        f"['modulith.observe-shield']); got {disable!r}"
                    )
                self._disabled_plugins = list(disable)
            self._config_overrides.update(overrides)

    def register_listener(self, event_type: type, handler: Callable[..., Any]) -> None:
        """Register a listener. Works before, during, and after bootstrap.

        Pre-bootstrap and mid-bootstrap (no *published* bus yet): queue for
        the single flush that runs near the end of bootstrap.
        Post-bootstrap: register directly on the live bus. In a worker whose
        consumer is already built, that listener is local-only: it is never
        subscribed or allow-listed, so a WARNING says so.

        The check-then-act runs under the runtime lock, so a registration
        racing _bootstrap()'s flush can never land in a pending list that
        has already been consumed (which would silently lose the listener
        forever): another thread's registration either arrives before the
        flush, or blocks until bootstrap finishes and registers directly.
        The lock is reentrant, so module-level @listener decorators firing
        during the discovery import phase (on the bootstrap thread itself)
        enter without deadlocking. A registration made on the bootstrap
        thread *after* the flush — from a ``modulith_verify_module`` or
        ``modulith_after_module_load`` hookimpl — cannot be covered by the
        lock at all; _bootstrap()'s commit point drains that tail before
        clearing the queue.
        """
        # Validate here — not only inside the bus — so a sync handler is
        # rejected at the registration call site instead of surfacing as a
        # confusing failure when the queued listener is flushed at bootstrap.
        _require_async_handler(event_type, handler)
        importing = _importing_module_names()
        with self._lock:
            if self._config is None:
                if importing:
                    self._unresolved_listener_modules[handler] = importing
            else:
                owner = self._owning_module_package(importing)
                if owner is not None:
                    self._listener_owners[handler] = owner
            if self._event_bus is not None:
                if self._consumer_built:
                    logger.warning(
                        "listener %s.%s for %s.%s was registered after this worker's "
                        "consumer was built: it receives only events published in this "
                        "process, not broker deliveries. Register it while the module is "
                        "imported to subscribe it.",
                        getattr(handler, "__module__", "?"),
                        getattr(handler, "__qualname__", repr(handler)),
                        event_type.__module__,
                        event_type.__qualname__,
                    )
                self._event_bus.register(event_type, handler)
                self._refresh_owned_outbox_allowlist()
            else:
                self._pending_listeners.append((event_type, handler))

    def _refresh_owned_outbox_allowlist(self) -> None:
        """Re-derive the deserialization allowlist of the outbox store
        ``bind_configured_outbox`` built from the live bus, so the durable rows
        of a listener registered after the bind are delivered, not refused."""
        from .builtin import outbox
        from .serializers import JsonEventSerializer

        owned = self._owned_outbox
        if owned is None or self._event_bus is None or outbox._store is not owned[0]:
            return
        outbox._serializer = JsonEventSerializer(
            allowed_event_types=self.local_event_types(self._event_bus)
        )

    def mark_consumer_built(self) -> None:
        """Record that a worker fixed its broker subscriptions from the current listeners."""
        self._consumer_built = True

    def _owning_module_package(self, importing: tuple[str, ...]) -> str | None:
        """The application module package among a listener's importing modules.

        ``importing`` lists the modules being imported when the listener
        registered, innermost first (see _importing_module_names). The owner
        is the first that belongs to an application module package: a public
        direct subpackage of the configured package with an ``__init__.py``,
        other than the contracts module. A listener in a plain file such as
        ``app/shared.py``, or in a namespace folder without ``__init__.py``
        such as ``app/common/``, runs its registration once per process, so
        it belongs to the module package whose import first loaded that file
        in this process: the innermost one on the import stack then. Each
        process decides this on its own, so when two modules each import the
        file directly, both of their workers run it. A worker whose own
        module imports the file after a sibling's import loaded it does not,
        because the cached import registers nothing. Module discovery never
        reports such a folder, so no worker hosts it.
        One registered outside any module import (plugin code, a hook, a
        test, or a file first loaded by the application package's own
        ``__init__.py`` or by the contracts package) gets None and stays local
        to every process.
        """
        cfg = self._config
        if cfg is None or not cfg.package:
            return None
        prefix = f"{cfg.package}."
        for name in importing:
            if not name.startswith(prefix):
                continue
            segment = name[len(prefix) :].partition(".")[0]
            package = f"{prefix}{segment}"
            if (
                not segment.startswith("_")
                and segment != cfg.contracts_module
                and _is_regular_package(sys.modules.get(package))
            ):
                return package
        return None

    def host_module(
        self,
        module_package: str,
        *cohosted: str,
        remote_event_types: Collection[str] | None = None,
    ) -> None:
        """Restrict this process's listeners to these module packages' own.

        Called by the process-topology worker with the module it hosts, or
        with every module sharing its process. Listeners registered while
        importing another module package (a sibling pulled in through its
        public API) are then ignored by consumer subscriptions, broker
        dispatch and local publish, so they run only in their owner's worker.

        ``remote_event_types`` names, fully qualified, the event types a module
        in another process consumes; a worker hosting several modules sends
        only those of its events with a local listener to the broker (see
        ``_broker_route_target``). None, the default, means unknown: it then
        sends every one.
        """
        self._hosted_module = module_package
        self._cohosted_modules = cohosted
        self._remote_event_types = (
            None if remote_event_types is None else frozenset(remote_event_types)
        )

    def local_listeners(self, handlers: list[Callable[..., Any]]) -> list[Callable[..., Any]]:
        """The subset of ``handlers`` this process owns."""
        hosted = self._hosted_module
        if hosted is None:
            return handlers
        owned = {hosted, *self._cohosted_modules}
        return [h for h in handlers if self._listener_owners.get(h, hosted) in owned]

    def module_bus(self, bus: Any, module_package: str) -> Any:
        """``bus`` narrowed to the listeners one hosted module package owns."""
        hosted = self._hosted_module
        return _ModuleListeners(
            bus, lambda h: self._listener_owners.get(h, hosted) == module_package
        )

    def publisher_modules(self, failed: Collection[str] = ()) -> str | None:
        """The ``publisher_module`` header value: the module packages this process hosts.

        ``failed`` names the hosted modules whose listener raised at an
        in-memory publish. A worker hosting several modules leaves them out, so
        each one's own consumer runs the broker copy as its retry, just as it
        would in a worker of its own. A worker hosting one module names it
        regardless: the failed listener is the publisher's own, which runs in
        its process only.
        """
        if self._hosted_module is None:
            return None
        hosted = (self._hosted_module, *self._cohosted_modules)
        if self._cohosted_modules:
            hosted = tuple(module for module in hosted if module not in failed)
        return ",".join(hosted) or None

    def bind_configured_outbox(self, bus: Any = None) -> None:
        """Bind a ``PostgresPublicationStore`` on ``outbox_url`` when none is bound.

        No-op for the memory outbox, without a URL, or when the application
        already called ``outbox.configure()``: an explicit store wins, and a
        WARNING names any ``outbox_options`` tuning keys it left unapplied. A
        ``configure()`` that raises leaves no store or engine behind. The
        serializer admits only the event types of this process's local
        listeners on ``bus`` (default: the installed bus), the only rows it
        may deserialize; a listener registered later adds its own. The claim, retry,
        dead-letter and completion settings of ``outbox_options`` are applied
        by the same ``configure()`` call that
        binds the store, so no after-commit dispatch runs without them. That
        call also starts the retry loop when an event loop is running
        (``modulith.bootstrap()`` from a lifespan); otherwise the loop starts on
        ``outbox.start()`` or the first transactional publish.
        ``outbox_options.sqlite_wal = true`` switches a SQLite ``outbox_url``
        database to WAL journal mode on every connection of the engine built
        here. Any other database ignores it, so one pyproject can serve a
        SQLite development setup and a Postgres deployment; unset, the
        database's journal mode is never touched. On PostgreSQL and MySQL the
        engine tests a pooled connection each time it takes one and replaces
        one the server has closed; ``outbox_options.pool_pre_ping = false``
        turns that off.
        ``outbox.shutdown()`` disposes the store and its engine: process-topology
        workers reach it through ``Runtime.shutdown``, a single-process app
        calls it directly.
        """
        from .builtin import outbox

        cfg = self._config
        if cfg is None or cfg.outbox == "memory" or not cfg.outbox_url:
            return
        tuning = {
            key: cfg.outbox_options[key]
            for key in (
                "claim_strategy",
                "claim_lease_seconds",
                "claim_batch_size",
                "dead_letter_after_attempts",
                "retry_interval_seconds",
                "retry_stale_seconds",
                "max_retry_backoff_seconds",
                "completion_mode",
            )
            if key in cfg.outbox_options
        }
        if outbox._store is not None:
            if tuning:
                logger.warning(
                    "outbox_options %s are ignored: an outbox store bound with "
                    "outbox.configure() before bootstrap keeps its own settings. "
                    "Every process on one outbox table must use the same "
                    "claim_strategy: lease and advisory_lock sweepers cannot see "
                    "each other's claims.",
                    ", ".join(sorted(tuning)),
                )
            return
        try:
            from sqlalchemy import event
        except ImportError as exc:
            raise ConfigurationError(
                "outbox_url is set, but SQLAlchemy is not installed. Install "
                "'modupy[postgres]', or 'modupy[database]' for MySQL and SQLite."
            ) from exc
        from sqlalchemy.exc import SQLAlchemyError
        from sqlalchemy.ext.asyncio import create_async_engine

        from .adapters.db_broker import _create_server_engine
        from .adapters.postgres_outbox import PostgresPublicationStore
        from .serializers import JsonEventSerializer

        if bus is None:
            bus = self._event_bus
        try:
            outbox_url = _sqlalchemy_url(cfg.outbox_url)
            # The advisory-lock pool copies this engine's pool class and check.
            engine = (
                create_async_engine(outbox_url)
                if outbox_url.get_backend_name() == "sqlite"
                else _create_server_engine(
                    outbox_url, cfg.outbox_options.get("pool_pre_ping", True)
                )
            )
        except (ImportError, ValueError, SQLAlchemyError) as exc:
            # An unknown dialect, an uninstalled driver or an unparsable URL.
            raise ConfigurationError(
                f"outbox_url {_redact_broker_url(cfg.outbox_url)} cannot be used "
                f"({type(exc).__name__}: {_redact_urls(str(exc))}). Set an async "
                "SQLAlchemy URL such as postgresql+asyncpg://... or "
                "sqlite+aiosqlite:///./app.db, and install its driver."
            ) from exc
        if cfg.outbox_options.get("sqlite_wal") and engine.dialect.name == "sqlite":
            event.listen(engine.sync_engine, "connect", _set_journal_mode_wal)
        store = PostgresPublicationStore(engine)
        try:
            event_types = self.local_event_types(bus) if bus is not None else []
            outbox.configure(store, JsonEventSerializer(allowed_event_types=event_types), **tuning)
        except BaseException:
            # A refused configure() must not strand the store on the live-store
            # stack or the engine's pool: each retried bootstrap would leak both.
            store._deactivate()
            engine.sync_engine.dispose()
            raise
        self._owned_outbox = outbox._owned_resources = (store, engine)

    def local_event_types(self, bus: Any) -> list[type]:
        """Registered event types with at least one listener this process owns."""
        event_types: list[type] = bus.registered_event_types()
        if self._hosted_module is None:
            return event_types
        return [t for t in event_types if self.local_listeners(bus.listeners_for(t))]

    async def publish(self, event: Any) -> None:
        """Publish an event. Triggers bootstrap if not yet done.

        Sequence:
          1. Run ``modulith_before_event_published`` — the outbox plugin
             persists the event here when a transaction session is bound;
             observability starts a publish span.
          2. If the durable path captured this publish (an outbox store is
             configured AND a session is bound), return now — dispatch
             happens after the business transaction commits, via the
             adapter's after-commit hook. Dispatching in-memory too would
             both double-fire listeners and run them before commit.
          3. Otherwise dispatch in-memory, firing the per-listener
             observability hooks around each listener invocation.

        Failure contract on the DIRECT (non-transactional) path: when the
        event routes to a cross-process broker, the broker send is awaited
        inline and a broker publish failure PROPAGATES to this caller —
        fail-loud by design, never swallowed: with no outbox
        row persisted, a swallowed send would lose the event for every
        remote consumer with zero trace. Callers that need publish() to be
        decoupled from broker availability should use the transactional
        outbox path (bind a session + durable store), where the send
        happens after commit with retry/dead-letter handling.
        """
        if isinstance(event, type):
            raise TypeError(
                f"publish() got the class {event.__qualname__}, not an event: "
                f"write publish({event.__qualname__}(...))"
            )
        self.ensure_bootstrapped()
        assert self._plugin_manager is not None  # for type-checker
        pm = self._plugin_manager
        if not getattr(type(event), "__modulith_event__", False):
            self._warn_once_if_unheard(type(event))

        pm.hook.modulith_before_event_published(event=event)

        if self._outbox_owns_dispatch():
            # Durable path: persist one record per listener inside the bound
            # transaction. Dispatch happens after commit via the adapter's
            # after-commit hook — never in-memory here (that would double-fire
            # local listeners and run them before the business commit).
            # Broker routing is commit-gated the same way: the route is
            # persisted as its own publication row in the bound session and
            # sent after commit. Sending synchronously here would hand the event
            # to remote consumers *before* the business transaction commits
            # — a rollback could not un-send it, the exact inconsistency the
            # outbox exists to prevent.
            from .builtin import outbox

            assert self._event_bus is not None
            handlers = self.local_listeners(self._event_bus.listeners_for(type(event)))
            try:
                records = list(await outbox.persist(event))
                route = self._broker_route_target(event, has_local_handler=bool(handlers))
                # The outbox retries a failed listener from its own row, so the
                # copy sent only to retry one is never needed here.
                if route is not None and not route[2]:
                    target, optional, _ = route
                    payload = self._wire_payload(event, self._encoded(event), optional=optional)
                    if payload is not None:
                        records.append(await outbox._persist_broker_payload(event, target, payload))
            except BaseException as exc:
                # The publish failed BETWEEN the paired publish hooks.
                # modulith_after_event_published is contractually scoped to
                # successful persistence, so it must NOT fire — but the
                # observability publish span started in the before hook would
                # then leak (never ended, stale ContextVar).
                # modulith_on_publish_error gives plugins (observability
                # included) a paired hook to close out whatever they opened.
                self._fire_publish_error(event, exc)
                raise
            # Fire the post-publish hook on the durable path too: the event is
            # now persisted, which is exactly what the hookspec documents
            # ("after an event has been persisted to the outbox"). Omitting it
            # here would make metrics/tracing plugins miss every transactional
            # publish — the production path the outbox exists for. Hand hook
            # consumers the records actually saved (EventPublishReceipt): a
            # fabricated EventPublication would match neither the persisted id
            # nor the configured storage serializer's bytes.
            receipt = EventPublishReceipt(records=tuple(records))
            pm.hook.modulith_after_event_published(event=event, publication=receipt)
            return

        self._warn_once_if_outbox_skipped(type(event))
        await self._dispatch_with_hooks(event)

    def _warn_once_if_unheard(self, event_type: type) -> None:
        """Warn once per type that an object of no ``@event`` class reached no listener.

        A dict or a wrong object is published by mistake. Only the single
        topology knows that no other process listens for it.
        """
        assert self._event_bus is not None
        name = f"{event_type.__module__}.{event_type.__qualname__}"
        if (
            name in self._warned_unheard
            or self._config is None
            or self._config.topology != "single"
            or self._event_bus.listeners_for(event_type)
        ):
            return
        self._warned_unheard.add(name)
        logger.warning(
            "publish() got a %s, which is not an @event class and has no listener, so "
            "nothing received it. Publish an instance of the class a listener annotates.",
            name,
        )

    def _warn_once_if_outbox_skipped(self, event_type: type) -> None:
        """Warn once per process and reason that a publish went past the outbox.

        The application set an outbox, but this event is dispatched in memory
        right away: either no session is bound, or one is and no store is
        (without an ``outbox_url``, or with ``auto_discover = false``, which
        skips binding it). Neither is refused: publishing outside a
        transaction is supported, and an application may still call
        ``outbox.configure()`` after bootstrap.
        """
        from .builtin import outbox

        cfg = self._config
        if cfg is None or (cfg.outbox == "memory" and outbox._store is None):
            return
        if outbox._bound_session() is None:
            if not self._warned_unbound_session:
                self._warned_unbound_session = True
                logger.warning(
                    "%s was published with no session bound: it is delivered in memory "
                    "and not saved to the outbox. To make it durable, call "
                    "outbox.bind_session(session) first and publish before the commit. "
                    "(Logged once per process.)",
                    event_type.__qualname__,
                )
        elif not self._warned_missing_outbox_store:
            self._warned_missing_outbox_store = True
            logger.warning(
                "outbox is %r but no outbox store is bound, so a publish with a "
                "transaction session bound is dispatched in memory: not durable, and "
                "before the transaction commits. %s",
                cfg.outbox,
                "Call outbox.configure(), or set auto_discover = true so outbox_url "
                "binds a store at bootstrap."
                if cfg.outbox_url
                else "Set outbox_url in [tool.modulith] (or MODULITH_OUTBOX_URL), or call "
                "outbox.configure().",
            )

    def _outbox_owns_dispatch(self) -> bool:
        """True when the durable outbox path will dispatch this publish.

        The runtime stays storage-agnostic: it consults the first-party
        outbox plugin's module state rather than knowing any adapter. The
        durable path owns dispatch only when a store is configured *and* a
        transaction session is bound to the current context.
        """
        from .builtin import outbox

        return outbox._store is not None and outbox._bound_session() is not None

    async def _route_to_broker_guarded(
        self,
        event: Any,
        *,
        has_local_handler: bool,
        failed_modules: Collection[str] = (),
        route: tuple[str, bytes | list[BaseException], bool] | None = None,
    ) -> None:
        """``_maybe_route_to_broker`` + publish-span cleanup on failure.

        The inline broker route runs between the paired publish hooks, so a
        route failure must close the observability publish span before it
        propagates — the direct-path leg of that pairing.
        """
        try:
            await self._maybe_route_to_broker(
                event,
                has_local_handler=has_local_handler,
                failed_modules=failed_modules,
                route=route,
            )
        except BaseException as exc:
            self._fire_publish_error(event, exc)
            raise

    def _fire_publish_error(self, event: Any, exc: BaseException) -> None:
        """Fire the observe-only publish-error hook for a failed publish.

        A publish that raises between ``modulith_before_event_published`` and
        ``modulith_after_event_published`` (outbox persist/serialize, inline
        broker route) fires no further hook — the hookspec scopes the after
        hook to success — so any cleanup a plugin started in the before hook
        (the built-in observability plugin's publish span, most notably)
        would leak: never ended, with a stale ContextVar mis-parenting the next
        dispatch span in the same context. Purely observational
        — the ``_ObserveContractShield`` in ``manager.py`` guarantees a
        raising hookimpl is logged and swallowed rather than masking the
        original publish failure, which the caller always re-raises
        unchanged right after this call.
        """
        if self._plugin_manager is None:
            return
        self._plugin_manager.hook.modulith_on_publish_error(event=event, exception=exc)

    def _payload_is_observed(self) -> bool:
        """True when a hookimpl defined outside modulith receives a publication.

        Every ``_PUBLICATION_HOOKS`` implementation shipped in this package
        ignores ``publication.payload``, so with only built-ins registered the
        serialized bytes can never be read by anyone.
        """
        pm = self._plugin_manager
        if pm is None:
            return False
        for hook_name in _PUBLICATION_HOOKS:
            for impl in getattr(pm.hook, hook_name).get_hookimpls():
                if not _is_builtin_plugin_module(impl.function.__module__ or ""):
                    return True
        return False

    def _serialized_payload(self, event: Any) -> bytes:
        """Best-effort serialized bytes for hook-facing EventPublications.

        The lifecycle/observability hooks (dead-letter handlers, audit logs)
        receive real payload bytes on the durable outbox path and, through
        this helper, on the in-memory path: a hardcoded ``b""`` would silently
        defeat those use cases. In-memory dispatch must not *require*
        serializability (only the durable outbox does), so failures degrade
        back to ``b""`` with a debug log instead of failing the publish: any
        error encoding raises, a ``BaseException`` or ``CancelledError`` user
        code raises included (encoding never awaits, so a cancel of the
        publishing task lands at its next await), except ``KeyboardInterrupt``
        and ``SystemExit``, which propagate. Serialization uses the default
        JSON serializer; these publications are observational only — they are
        never persisted or redelivered.

        Skipped — back to ``b""`` — when no hookimpl outside modulith is
        registered for any publication-carrying hook: a full recursive
        dataclass walk dominates the cost of an in-memory publish, and on the
        default plugin set not one byte of it is ever read.
        """
        if not self._payload_is_observed():
            return b""

        from .serializers import JsonEventSerializer

        try:
            return JsonEventSerializer().serialize(event)
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException:
            logger.debug(
                "could not serialize %s for hook publications; hooks receive "
                "an empty payload for this event",
                f"{type(event).__module__}.{type(event).__qualname__}",
                exc_info=True,
            )
            return b""

    async def _dispatch_with_hooks(self, event: Any) -> None:
        """Dispatch in-memory, wrapping each listener with lifecycle hooks.

        Behaviorally equivalent to ``InMemoryEventBus.publish`` (listeners
        run concurrently; every failure is logged; the first exception is
        re-raised after all complete) but additionally fires the
        per-listener observability hooks and the post-publish hook, and
        raises a listener's own ``CancelledError`` as a ``RuntimeError``
        from it, because nothing cancelled this publish.

        The one divergence: a fan-out broker route failing after the listeners
        ran propagates instead of the first listener error — the fail-loud
        broker contract in ``publish()``'s docstring outranks it. The listener
        failures are already logged by then, so they stay diagnosable.
        """
        assert self._event_bus is not None  # for type-checker
        assert self._plugin_manager is not None
        bus = self._event_bus
        pm = self._plugin_manager

        event_type = f"{type(event).__module__}.{type(event).__qualname__}"
        # Serialize once per publish; every hook-facing publication below
        # shares the same bytes (real data for dead-letter/audit hooks).
        try:
            payload = self._serialized_payload(event)
        except BaseException as exc:
            self._fire_publish_error(event, exc)
            raise
        publish_pub = EventPublication(
            id=uuid4(), payload=payload, event_type=event_type, published_at=datetime.now(UTC)
        )

        handlers = self.local_listeners(bus.listeners_for(type(event)))
        if not handlers:
            # No local listener. In process-per-module topology this is a
            # cross-module event bound for a worker in another process —
            # route it to the broker. In single topology it simply has no
            # consumers.
            await self._route_to_broker_guarded(event, has_local_handler=False)
            pm.hook.modulith_after_event_published(event=event, publication=publish_pub)
            return

        # Resolve the route and its wire payload before any listener runs, as
        # the transactional path does: a route the wire refuses, or a payload
        # over max_payload_bytes, then fails the publish before a listener's
        # side effect, which a retry would repeat, and every copy sent is the
        # event as published, whatever a listener changes in it.
        try:
            route = self._direct_route(event, has_local_handler=True)
        except BaseException as exc:
            self._fire_publish_error(event, exc)
            raise

        try:
            try:
                failures = await self._run_listeners(
                    event, handlers, payload=payload, event_type=event_type
                )
            except BaseException as exc:
                # Cancellation is the only way out of _run_listeners — listener
                # failures come back as a return value — and it lands BETWEEN the
                # paired publish hooks: modulith_after_event_published below never
                # fires, so the observability publish span opened in the before
                # hook would leak (never ended, stale ContextVar).
                # Same pairing as the durable branch in publish() and as
                # _route_to_broker_guarded.
                self._fire_publish_error(event, exc)
                raise

            # Fan-out: an externalized event also crosses to the broker even though
            # it has local listeners here — remote workers consume it too. Routing
            # is independent of local delivery, so a local listener failure (raised
            # below) must not suppress it. No-op unless the event resolves to a
            # remote target (see _maybe_route_to_broker).
            failed = {self._listener_owners.get(h, self._hosted_module) for h, _ in failures}
            failed_modules = {module for module in failed if module is not None}
            if route is not None:
                await self._route_to_broker_guarded(
                    event, has_local_handler=True, failed_modules=failed_modules, route=route
                )
        finally:
            # The encode error an unsent on-failure route still holds (see _encoded).
            if route is not None and not isinstance(route[1], bytes):
                route[1].clear()

        pm.hook.modulith_after_event_published(event=event, publication=publish_pub)

        if failures:
            handler, error = failures[0]
            if isinstance(error, asyncio.CancelledError):
                # The listener's own: a cancel of this task raises out of
                # _run_listeners. Re-raised, it would pass ``except Exception``
                # and a TaskGroup would drop it.
                raise RuntimeError(
                    f"listener {getattr(handler, '__qualname__', repr(handler))} raised "
                    "CancelledError: something it awaited was cancelled"
                ) from error
            raise error

    async def dispatch_local(
        self,
        event: Any,
        bus: Any,
        *,
        traceparent: str | None = None,
        tracestate: str | None = None,
        publisher_module: str | None = None,
    ) -> None:
        """Deliver an event received from another process to local listeners.

        ``traceparent`` / ``tracestate`` are the W3C headers the producer sent
        with the message; the dispatch hooks receive them as the publication's
        ``trace_context``, so a dispatch span joins the producer's trace.

        ``publisher_module`` is the message's ``publisher_module`` header: the
        module packages, comma-separated, whose process sent it. That process
        already ran their listeners at publish, so they are skipped here; every
        other listener runs. Without the header, every local listener runs.

        The cross-process consumers call this instead of ``bus.publish`` so a
        remotely-delivered event fires the same per-listener lifecycle hooks
        (``modulith_on_listener_dispatch`` / ``_error`` / ``_complete``) an
        in-memory publish does. Without it every listener invocation in a
        worker process is untraced and a plugin using
        ``modulith_on_listener_error`` for alerting never sees a cross-process
        listener failure, even though the hookspec scopes those hooks to every
        ``(event, listener)`` pair unconditionally.

        The *publish* hooks and broker routing stay out on purpose: this
        process did not publish the event, and re-routing a consumed event to
        the target it was consumed from is an infinite redelivery loop.
        """
        if self._plugin_manager is None:
            # No bootstrapped plugin manager (a consumer driven directly by a
            # test harness): there are no hookimpls to fire, so plain bus
            # delivery already is the whole contract.
            await bus.publish(event)
            return
        handlers = self.local_listeners(bus.listeners_for(type(event)))
        if publisher_module:
            publishers = set(publisher_module.split(","))
            handlers = [
                h
                for h in handlers
                if self._listener_owners.get(h, self._hosted_module) not in publishers
            ]
        if not handlers:
            return
        trace_context = {"traceparent": traceparent} if traceparent else None
        if trace_context is not None and tracestate:
            trace_context["tracestate"] = tracestate
        failures = await self._run_listeners(
            event,
            handlers,
            payload=self._serialized_payload(event),
            event_type=f"{type(event).__module__}.{type(event).__qualname__}",
            trace_context=trace_context,
        )
        if failures:
            raise failures[0][1]

    async def _run_listeners(
        self,
        event: Any,
        handlers: list[Callable[..., Any]],
        *,
        payload: bytes,
        event_type: str,
        trace_context: dict[str, str] | None = None,
    ) -> list[tuple[Callable[..., Any], BaseException]]:
        """Run every listener concurrently, wrapped in the per-listener hooks.

        Returns each failed listener with its exception, in handler order,
        rather than raising: the caller still has work to finish (broker
        fan-out, which needs to know whose listeners failed, and the
        post-publish hook) that a local listener failure must not skip, and it
        raises the first failure itself. Every failure is logged HERE,
        before returning, so a caller that goes on to raise for its own reasons
        — a broker route failing during an outage — can never swallow the
        listener diagnostics along with it.
        """
        from .builtin.outbox import _listener_id

        assert self._plugin_manager is not None
        pm = self._plugin_manager

        async def _run_one(handler: Callable[..., Any]) -> None:
            name = _listener_id(handler)
            pub = EventPublication(
                id=uuid4(),
                payload=payload,
                event_type=event_type,
                listener=name,
                published_at=datetime.now(UTC),
                trace_context=trace_context,
            )
            pm.hook.modulith_on_listener_dispatch(event=event, listener_name=name, publication=pub)
            try:
                await handler(event)
            except BaseException as exc:
                pm.hook.modulith_on_listener_error(
                    event=event, listener_name=name, publication=pub, exception=exc
                )
                pm.hook.modulith_on_listener_complete(
                    event=event, listener_name=name, publication=pub, exception=exc
                )
                raise
            pm.hook.modulith_on_listener_complete(
                event=event, listener_name=name, publication=pub, exception=None
            )

        results = await asyncio.gather(*(_run_one(h) for h in handlers), return_exceptions=True)

        failures: list[tuple[Callable[..., Any], BaseException]] = []
        for handler, result in zip(handlers, results, strict=False):
            if isinstance(result, BaseException):
                logger.error(
                    "listener %s failed for %s: %s",
                    getattr(handler, "__qualname__", repr(handler)),
                    type(event).__name__,
                    exception_summary(result),
                )
                failures.append((handler, result))
        return failures

    def _resolve_broker_target(self, event: Any) -> str | None:
        """Resolve an event's explicit broker target, or None for the default.

        Priority (highest first):
          1. ``modulith_resolve_event_target`` hook (firstresult) — dynamic
             routing: tenant-aware topics, A/B channels, feature-flag reroutes.
          2. ``@externalized(target="scheme:dest")`` — a static per-event
             override stored as ``__modulith_broker_target__``.
          3. ``@externalized`` (bare) — the event opts into the *default*
             scheme; returns ``{broker}:{fully-qualified-name}``.

        Returns None when the event carries no externalization signal at all —
        the caller decides whether the listener-less default still applies.
        """
        assert self._plugin_manager is not None
        cfg = self._config
        assert cfg is not None

        resolved = self._plugin_manager.hook.modulith_resolve_event_target(event=event)
        if resolved is not None:
            return str(resolved)

        cls = type(event)
        explicit = getattr(cls, "__modulith_broker_target__", None)
        if explicit is not None:
            return str(explicit)

        if getattr(cls, "__modulith_externalized__", False):
            fqn = f"{cls.__module__}.{cls.__qualname__}"
            return f"{cfg.broker}:{fqn}"

        return None

    def _broker_route_target(
        self, event: Any, *, has_local_handler: bool
    ) -> tuple[str, bool, bool] | None:
        """The broker target for this publish, whether the route is optional,
        and whether it is sent only when a listener fails, or None (in-process).

        Only resolves in non-``single`` topology. An event routes to the
        broker when EITHER:
          * it resolves to an explicit/dynamic target (the
            ``modulith_resolve_event_target`` hook or an ``@externalized``
            annotation) — routed *regardless* of local listeners, so a fan-out
            event consumed both locally and remotely still reaches remote
            workers; OR
          * it has no local listener — a cross-module event whose only consumer
            lives in another worker process — routed under the default scheme.

        An event with a local listener and no externalization signal stays
        in-process (no broker traffic), except in a worker hosting several
        modules. That worker cannot tell which of its modules published, so it
        routes such an event when a module in another process consumes it
        (``host_module``'s ``remote_event_types``; every event when that is
        unknown). Any other such event gets an on-failure route: sent only
        when a co-hosted listener raises at a non-transactional publish, whose
        module's consumer then retries it from the copy (see
        ``publisher_modules``). A route sent only because
        ``remote_event_types`` is unknown, and an on-failure route, are
        optional: an event with no JSON form stays in-process (see
        ``_wire_payload``), as it would in a worker hosting only the
        publisher. One a module in another process consumes is not, so such
        an event fails the publish instead of missing that module. The
        destination is the fully-qualified event name (module + qualname),
        matching the ``event_type`` header so a future consumer keys producer
        and consumer identically.

        Returns None when topology is ``single`` or when the event carries no
        cross-process signal. Every other target is validated and
        whitespace-normalized by ``_checked_target``, an on-failure route's
        only once a listener fails, as is its payload (``_encoded``), so a
        publish none fails cannot fail for it unless encoding it raised
        ``KeyboardInterrupt`` or ``SystemExit``.
        """
        cfg = self._config
        if cfg is None or cfg.topology == "single":
            return None
        if self._broker_registry is None:  # pre-bootstrap safety; publish() bootstraps first
            return None

        target = self._resolve_broker_target(event)
        optional = False
        if target is None:
            # No externalization signal. Route only a listener-less event, by
            # the default scheme; an in-process-only event isn't broker traffic.
            # A worker hosting several modules also routes the events above:
            # a local listener may be another module's than the publisher's,
            # whose peers elsewhere would miss it.
            if has_local_handler and not self._cohosted_modules:
                return None
            fqn = f"{type(event).__module__}.{type(event).__qualname__}"
            remote = self._remote_event_types
            consumed_elsewhere = remote is not None and fqn in remote
            optional = has_local_handler and not consumed_elsewhere
            target = f"{cfg.broker}:{fqn}"
            if optional and remote is not None:
                return target, True, True
        return self._checked_target(event, target), optional, False

    def _checked_target(self, event: Any, target: str) -> str:
        """``target`` whitespace-normalized, or ConfigurationError when its
        scheme or destination is empty (a hook returning ``"scheme:"``) or its
        scheme has no registered broker — uniformly for the default scheme and
        for explicit ``@externalized(target=...)`` overrides."""
        cfg = self._config
        registry = self._broker_registry
        assert cfg is not None and registry is not None  # _broker_route_target checked
        event_type = f"{type(event).__module__}.{type(event).__qualname__}"
        scheme, destination = _split_broker_target(target)
        if not scheme or not destination:
            raise ConfigurationError(
                f"cannot route event {event_type} to broker target {target!r}: "
                f"expected non-empty 'scheme:destination'. Fix the "
                f"modulith_resolve_event_target hook (or the @externalized "
                f"target) that produced it."
            )
        if scheme not in registry.schemes():
            raise ConfigurationError(
                f"cannot route event {event_type} to broker target {target!r}: "
                f"no broker adapter is registered for scheme {scheme!r} "
                f"(registered schemes: {registry.schemes() or 'none'}). In "
                f"topology={cfg.topology!r} this event crosses processes, so "
                f"dropping it silently would lose it for every remote "
                f"consumer. Install or register the broker adapter, or fix "
                f"the configured scheme. {_broker_hint(scheme)}"
            )
        return f"{scheme}:{destination}"

    @staticmethod
    def _encoded(event: Any) -> bytes | list[BaseException]:
        """``event`` in the broker's JSON wire format, or a list holding whatever
        error encoding it raised, which an on-failure route raises only once a
        listener fails. ``KeyboardInterrupt`` and ``SystemExit`` propagate at once.

        Encoding never awaits, so a ``CancelledError`` raised here is user code's,
        never a cancel of the publishing task, which lands at its next await. The
        error's traceback reaches the frames of this publish, so they hold only
        the list, which whoever settles the route empties: a frame holding the
        error itself would keep the event alive until a gc cycle."""
        from .serializers import JsonEventSerializer

        try:
            return JsonEventSerializer().serialize(event)
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as exc:
            return [exc]

    def _wire_payload(
        self, event: Any, encoded: bytes | list[BaseException], *, optional: bool
    ) -> bytes | None:
        """The ``_encoded`` payload to send, raising its error, or None when an
        optional route cannot carry it (the wire refuses it with ``TypeError`` or
        ``ValueError``); the event then reaches only this worker's listeners.
        """
        if isinstance(encoded, bytes):
            return encoded
        if not optional or not isinstance(encoded[0], (TypeError, ValueError)):
            raise encoded.pop()
        error = encoded.pop()
        event_type = f"{type(event).__module__}.{type(event).__qualname__}"
        if event_type not in self._warned_unroutable:
            self._warned_unroutable.add(event_type)
            logger.warning(
                "%s cannot be sent to the broker (%s), so only its listeners in "
                "this worker receive it. A worker hosting several modules sends "
                "an event across processes when a module in another process may "
                "listen to it, or to retry a listener here that failed, since it "
                "cannot tell which module published one; give the event a JSON form.",
                event_type,
                error,
            )
        return None

    def _direct_payload(
        self, event: Any, encoded: bytes | list[BaseException], *, optional: bool
    ) -> bytes | None:
        """``_wire_payload`` for a direct send, refusing a payload over the
        configured ``max_payload_bytes`` as the outbox does before saving a row,
        since every consumer refuses one."""
        from .serializers import JsonEventSerializer, _resolve_max_payload_bytes

        payload = self._wire_payload(event, encoded, optional=optional)
        if payload is not None:
            options = self._config.broker_options if self._config is not None else None
            cap = _resolve_max_payload_bytes(options)
            JsonEventSerializer(max_payload_bytes=cap).check_payload_size(payload, "publish")
        return payload

    def _direct_route(
        self, event: Any, *, has_local_handler: bool
    ) -> tuple[str, bytes | list[BaseException], bool] | None:
        """The broker target of a direct publish, its wire payload, and whether
        it is sent only when a listener fails, or None when the event stays
        in-process (``_broker_route_target``).

        The event is encoded once, here, and every copy sent is those bytes. A
        route sent regardless is settled here (``_direct_payload``); an
        on-failure route keeps its target unchecked and its payload, or
        whatever error encoding it raised, for ``_maybe_route_to_broker`` to
        settle once a listener fails."""
        route = self._broker_route_target(event, has_local_handler=has_local_handler)
        if route is None:
            return None
        target, optional, on_failure = route
        encoded = self._encoded(event)
        if on_failure:
            return target, encoded, True
        payload = self._direct_payload(event, encoded, optional=optional)
        return None if payload is None else (target, payload, False)

    async def _maybe_route_to_broker(
        self,
        event: Any,
        *,
        has_local_handler: bool,
        failed_modules: Collection[str] = (),
        route: tuple[str, bytes | list[BaseException], bool] | None = None,
    ) -> None:
        """Send an event to the broker when it crosses processes (direct path).

        Routing rules and failure modes live in ``_broker_route_target``.
        Used ONLY by the non-durable dispatch path — inside a transaction the
        runtime persists the route via ``outbox.persist_broker_route`` instead
        and the send happens after commit (see ``publish``). ``failed_modules``
        are the hosted modules whose listener just raised (see
        ``publisher_modules``); an on-failure route is sent only when there
        are some. ``route`` is what ``_direct_route`` resolved before the
        listeners ran; without one it is resolved here.
        """
        if route is None:
            route = self._direct_route(event, has_local_handler=has_local_handler)
            if route is None:
                return
        target, payload, on_failure = route
        if on_failure:
            if not failed_modules:
                return
            target = self._checked_target(event, target)
            sent = self._direct_payload(event, payload, optional=True)
            if sent is None:
                return
            payload = sent
        assert isinstance(payload, bytes)  # _direct_route settled a route sent regardless
        registry = self._broker_registry
        assert registry is not None  # _broker_route_target resolved a target

        from .builtin.observability import _publish_trace_context, trace_headers

        event_type = f"{type(event).__module__}.{type(event).__qualname__}"
        headers = {"event_type": event_type, **trace_headers(_publish_trace_context())}
        publishers = self.publisher_modules(failed_modules)
        if publishers is not None:
            headers[_PUBLISHER_MODULE_HEADER] = publishers
        await registry.publish(target, payload, headers)
        logger.debug("routed %s to broker target %s", event_type, target)

    def ensure_bootstrapped(self) -> None:
        """Run bootstrap if not yet done. Safe to call repeatedly.

        A *failed* bootstrap leaves the runtime un-bootstrapped and otherwise
        untouched: _bootstrap() builds all state in local variables and
        installs it on ``self`` only after every step succeeds, so a retry
        after fixing the problem starts from a clean slate. Listeners whose
        modules were already imported by the failed attempt stay queued in
        the pending list (Python caches the imports, so their decorators
        never re-fire) and are flushed by the next attempt. A module whose
        import failed is not cached, so the failed attempt drops its
        listeners: the retry imports the module again and re-registers them.

        Re-entrant calls from inside bootstrap itself (module import code or
        a plugin hook calling back into publish()/ensure_bootstrapped())
        raise ConfigurationError instead of recursing into a second
        bootstrap.
        """
        # Fast path: already bootstrapped, no lock needed.
        if self._bootstrapped:
            return
        # Slow path: take the lock and re-check (double-checked locking).
        with self._lock:
            # mypy's flow analysis can't see that another thread may have
            # set _bootstrapped between the fast-path check and acquiring
            # the lock, so it flags the inner return as unreachable. The
            # branch is the entire reason DCL exists — keep it.
            if self._bootstrapped:
                return  # type: ignore[unreachable]
            if self._bootstrapping_thread == threading.get_ident():
                raise ConfigurationError(
                    "modulith bootstrap re-entered from within bootstrap "
                    "itself (publish()/ensure_bootstrapped() called from "
                    "module import code or a plugin hook). Defer runtime use "
                    "until after startup."
                )
            self._bootstrapping_thread = threading.get_ident()
            try:
                self._bootstrap()
            finally:
                self._bootstrapping_thread = None

    # ----- Bootstrap --------------------------------------------------------

    def _bootstrap(self) -> None:
        """One-time initialization. Runs under the lock.

        ATOMIC: every piece of state is built in local variables and
        installed on ``self`` only after all steps succeed. An exception at
        any step — a discovery import error, a failed manifest verification —
        leaves the runtime exactly as it was, so ensure_bootstrapped() can
        genuinely be retried. Building in place would leave a half-built
        bus behind and clear the pending-listener queue, so a retry would
        "succeed" with every already-imported module's listeners silently
        gone (imports are cached; their @listener decorators never re-fire).

        One deliberate exception: the resolved configuration is installed
        just before the broker-registration hook (step 4.5) because adapter
        hookimpls and discovery-imported module code read it lazily via
        ``_runtime.config`` — and it is rolled back to None if any later
        step fails, preserving the clean-retry guarantee.
        """
        # 1. Resolve configuration from all sources.
        config = load_configuration(**self._config_overrides)

        # 2. Detect application package if it wasn't configured.
        if config.package is None:
            detected = detect_application_package()
            config = replace(config, package=detected)

        # 3. Create the plugin manager (loads built-ins + entry points, plus
        # any programmatically-injected extras such as the test spy), skipping
        # anything named in configure(disable_plugins=[...]) — the documented
        # escape hatch for e.g. the observe-shield or replacing a built-in.
        # ``observability`` False also skips the tracing plugin; True demands
        # OpenTelemetry be importable, None auto-detects (a silent no-op when
        # it is absent).
        disabled_plugins = list(self._disabled_plugins)
        if config.observability is False:
            disabled_plugins.append("modulith.builtin.observability")
        elif config.observability is True:
            from .builtin import observability

            if not observability._OTEL_AVAILABLE:
                raise ConfigurationError(
                    "observability = true needs OpenTelemetry, which is not installed. "
                    "Install it with: pip install 'modupy[otel]'"
                )
        plugin_manager = create_plugin_manager(
            extra_plugins=self._extra_plugins,
            disable=disabled_plugins,
        )

        # 4. Build the event bus — kept LOCAL until bootstrap succeeds, so
        # register_listener() keeps queueing into _pending_listeners for the
        # whole bootstrap (including the discovery import phase) and a failed
        # attempt can't strand listeners in a discarded bus. Future versions
        # may swap this for a broker-backed bus when topology != "single".
        event_bus = InMemoryEventBus()

        # 4.5. Build the broker registry and let plugins register adapters.
        # Brokers must be available before any events flow, hence before
        # discovery imports module code that may publish on import.
        # The resolved configuration is installed on ``self`` HERE, before the
        # hook fires: adapter hookimpls (the redis-streams broker) and module
        # code imported by discovery read it lazily via ``_runtime.config``,
        # so keeping it local until the commit point would silently turn broker
        # registration into a no-op. It is the ONE piece of state exposed
        # early; the except-block rolls it back so a failed bootstrap still
        # leaves the runtime pristine for a clean retry.
        broker_registry = BrokerRegistry()
        consumer_registry = ConsumerRegistry()
        self._config = config
        try:
            plugin_manager.hook.modulith_register_brokers(registry=broker_registry)
            # Consumer factories register right after brokers: a consumer
            # factory typically reuses the backend object its broker just
            # registered (pulled from broker_registry by scheme), so brokers
            # must land first. Config-free like the broker hook.
            plugin_manager.hook.modulith_register_consumers(registry=consumer_registry)

            # 5. Trigger module discovery via the plugin hook. This imports
            # each discovered module; the @listener decorators they contain
            # queue into _pending_listeners (the bus above isn't published yet).
            modules: list[ModuleInfo] = []
            if config.auto_discover:
                result = plugin_manager.hook.modulith_discover_modules(
                    app_package=config.package,
                )
                # firstresult=True returns the winning plugin's value directly.
                modules = result if result else []

            # 6. Flush every queued listener — those registered before bootstrap
            # AND those the discovery imports just queued, in registration order —
            # into the local bus. The queue is NOT cleared until the very end:
            # a failure below must leave it intact for the next attempt.
            for event_type, handler in list(self._pending_listeners):
                event_bus.register(event_type, handler)
            flushed = len(self._pending_listeners)

            # 6.5. Verify manifests against observed reality. Iterates the LOCAL
            # bus (unpublished, and register_listener blocks on the runtime lock
            # for the duration of bootstrap), so no concurrent registration can
            # mutate the handler dict mid-iteration.
            if config.verify_manifests:
                from . import manifest as _manifest_module

                manifests = _manifest_module.all_manifests()
                if manifests:
                    registered: set[Callable[..., Any]] = set()
                    for handlers in list(event_bus._handlers.values()):
                        registered.update(handlers)
                    all_errors: list[str] = []
                    for pkg, m in manifests.items():
                        errors = _manifest_module.verify_manifest(m, registered)
                        all_errors.extend(f"[{pkg}] {e}" for e in errors)
                    if all_errors:
                        raise ConfigurationError(
                            "Manifest verification failed:\n  - " + "\n  - ".join(all_errors)
                        )

            # 6.55. Enforce boundary violations when strict_boundaries is enabled.
            # strict_boundaries=True re-runs the boundary scan here and aborts
            # bootstrap with ConfigurationError on any violation, so a violating
            # app can never start. The default (False) skips this block
            # entirely — no scan, no warning, nothing logged; `modulith verify`
            # is where boundaries get checked, typically as a CI gate. That is
            # the trade-off: enabling it re-parses every .py file under every
            # application module (see modulith/builtin/verifier.py) on every
            # process start, which the CLI gate pays once per pipeline run.
            #
            # Single-process `modulith dev` uses this marker so it survives
            # uvicorn's reload child. It must not weaken process topology.
            # The inspection commands (`verify`, `docs`, `doctor`, `extract`)
            # skip the abort entirely: they report findings themselves.
            if config.strict_boundaries:
                from .builtin import verifier

                violations = verifier.collect_violations(modules, plugin_manager)
                if violations and not _inspection_bootstrap.get():
                    details = "\n  - ".join(
                        f"[{v.severity.value.upper()}] {v.module}: {v.rule}: {v.message}"
                        + (f" ({v.location})" if v.location else "")
                        for v in violations
                    )
                    warn_only = (
                        config.topology == "single"
                        and os.environ.get("MODULITH_DEV_WARN_ONLY") == "1"
                        and not config.production
                    )
                    if warn_only:
                        logger.warning(
                            "boundary violations detected with strict_boundaries=True "
                            "(warn-only: single-process `modulith dev`):\n  - %s",
                            details,
                        )
                    else:
                        raise ConfigurationError(
                            f"boundary violations detected with strict_boundaries=True:\n  - {details}"
                        )

            # 6.6. Notify plugins that each module is loaded. Fires AFTER
            # discovery (modules imported, @listener decorators run) and
            # manifest verification so the hookspec's "after all listeners and
            # event types are wired" contract holds.
            for module in modules:
                plugin_manager.hook.modulith_after_module_load(module=module)

            # 6.7. Drain whatever queued AFTER the step-6 flush. A hookimpl for
            # modulith_verify_module (6.55) or modulith_after_module_load (6.6)
            # runs on this very thread, and the lock is reentrant, so a plugin
            # registering a listener from one of them takes register_listener's
            # pending branch (self._event_bus is still None up here) and the
            # clear() at the commit point would destroy it with no error, no
            # warning, no log. Only the tail is drained: the bus appends without
            # dedupe, so re-flushing the whole list would double-register step
            # 6's listeners.
            for event_type, handler in self._pending_listeners[flushed:]:
                event_bus.register(event_type, handler)

            # 6.8. Bind the configured outbox store, the last step that can
            # fail (a missing driver, an invalid outbox_options setting), so a
            # failure still rolls back. Without discovery the bus lacks the
            # modules' event types, so the store's deserialization allowlist
            # would be empty; a worker binds after importing its module instead.
            if config.auto_discover:
                self.bind_configured_outbox(event_bus)
        except BaseException:
            # Roll back the early config install (see step 4.5) — a failed
            # bootstrap must leave the runtime exactly as it was. The local
            # broker_registry is never installed on self, but any adapter
            # that registered into it during step 4.5 (e.g. a redis client)
            # is live and must still be closed — otherwise a LATER step
            # failing (discovery, manifests, modulith_after_module_load)
            # would leak it for the process lifetime.
            self._config = None
            self._drop_listeners_of_unloaded_modules()
            self._close_provisional_brokers(broker_registry)
            raise

        # 7. Commit point — install all state on self. Nothing above mutated
        # the runtime, so an exception in steps 1-6.8 left it pristine.
        self._config = config
        for handler, importing in self._unresolved_listener_modules.items():
            owner = self._owning_module_package(importing)
            if owner is not None:
                self._listener_owners[handler] = owner
        self._unresolved_listener_modules.clear()
        self._plugin_manager = plugin_manager
        self._event_bus = event_bus
        self._broker_registry = broker_registry
        self._consumer_registry = consumer_registry
        self._modules = modules
        self._pending_listeners.clear()

        # 7.5. Friendly startup banner so users see what's active.
        self._log_banner()

        # 8. Mark complete. Future calls take the fast path.
        self._bootstrapped = True

    def _drop_listeners_of_unloaded_modules(self) -> None:
        """Forget queued listeners whose defining module has left ``sys.modules``.

        Python removes a module whose import raised, so the retry imports it
        again and its ``@listener`` decorators queue a second handler for the
        same function. Handlers from modules that stay imported are kept: their
        cached imports never register them again. Each dropped handler also
        loses its ownership entry, which would otherwise pin the dead module's
        namespace for the process lifetime.
        """
        kept: list[tuple[type, Callable[..., Any]]] = []
        for event_type, handler in self._pending_listeners:
            module = getattr(handler, "__module__", None)
            if isinstance(module, str) and module not in sys.modules:
                self._listener_owners.pop(handler, None)
                self._unresolved_listener_modules.pop(handler, None)
            else:
                kept.append((event_type, handler))
        self._pending_listeners[:] = kept

    @staticmethod
    def _close_provisional_brokers(registry: BrokerRegistry) -> None:
        """Best-effort close for a broker_registry orphaned by a failed bootstrap.

        Mirrors ``_teardown_test_resources``'s loop detection: with no loop
        running (the common case — bootstrap failing from a sync caller)
        ``close_all()`` is awaited directly via ``asyncio.run()``. Inside a
        running loop (bootstrap failing from the async ``publish()`` path,
        which calls ``ensure_bootstrapped()`` synchronously) a sync method
        can't await, so the close is scheduled as a background task instead —
        best-effort, but ``close_all()`` already logs-and-swallows adapter
        errors internally, so this never risks masking the original bootstrap
        failure that's about to propagate.
        """
        if not registry.schemes():
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            try:
                asyncio.run(registry.close_all())
            except RuntimeError:  # pragma: no cover - loop-policy edge cases
                logger.debug(
                    "could not close provisional brokers after failed bootstrap",
                    exc_info=True,
                )
        else:
            task = asyncio.ensure_future(registry.close_all())
            _background_tasks.add(task)
            task.add_done_callback(_background_tasks.discard)

    def _log_banner(self) -> None:
        """Log active configuration so users see what modulith is doing."""
        cfg = self._config
        assert cfg is not None  # we just set it
        logger.info("detected application package %r", cfg.package)
        if self._modules:
            module_list = ", ".join(m.name for m in self._modules)
            logger.info("discovered %d module(s): %s", len(self._modules), module_list)
        else:
            logger.info("no modules discovered under %r", cfg.package)
        logger.info("outbox=%s, broker=%s, topology=%s", cfg.outbox, cfg.broker, cfg.topology)
        missing = self.missing_broker_adapter()
        if missing is not None:
            # A cross-process topology whose configured scheme has no adapter
            # is almost certainly a typo or a missing plugin. Publishing a
            # cross-process event in this state raises ConfigurationError
            # (see _maybe_route_to_broker); warn at startup too so the
            # mismatch is visible before the first publish. Not fatal here:
            # embedders and tests legitimately register brokers after
            # bootstrap via runtime.broker_registry. ``modulith run`` and
            # ``dev`` do refuse it, before they start a worker (_inspect.py).
            logger.warning(
                "topology=%r: cross-process publishes will fail until an adapter is registered: %s",
                cfg.topology,
                missing,
            )
        if cfg.outbox == "memory" and not cfg.production:
            logger.info(
                "outbox disabled — for durable delivery, set [tool.modulith].outbox = "
                "'postgres' and outbox_url (or MODULITH_OUTBOX_URL), run `modulith migrate`, "
                "and wire the session and lifespan as modupy's README section "
                '"Never lose an event" shows'
            )
        logger.info("bootstrapped")

    def missing_broker_adapter(self) -> str | None:
        """Why the configured cross-process broker cannot work, or None when it can."""
        cfg, registry = self._config, self._broker_registry
        if (
            cfg is None
            or registry is None
            or cfg.topology == "single"
            or cfg.broker in registry.schemes()
        ):
            return None
        return (
            f"no broker adapter is registered for broker={cfg.broker!r} "
            f"(registered: {registry.schemes() or 'none'}). {_broker_hint(cfg.broker)}"
        )

    # ----- Shutdown ---------------------------------------------------------

    async def shutdown(self) -> None:
        """Release runtime-owned resources — closes every registered broker.

        Fulfils the Broker.close() / BrokerRegistry.close_all() contract
        ("called once on application shutdown"): without this call a
        redis-streams client's connection leaks for the process lifetime.
        Also stops the first-party outbox retry loop when the runtime owns the
        process lifecycle. Idempotent and safe to call when no broker/outbox was
        ever registered. Invoke from a worker's ASGI lifespan teardown and the
        supervisor's shutdown.

        Order matters: the outbox retry loop stops first (no new dispatches),
        then the active publication store's in-flight after-commit dispatch
        tasks are drained when the store exposes ``wait_for_dispatch()``
        (duck-typed; the Postgres adapter does) — so a listener already
        mid-flight finishes instead of being abandoned to a future crash
        sweep — and brokers close last, after any fan-out those listeners
        route.

        TERMINAL, not reversible: the bootstrapped flag stays set and the
        (now closed) brokers stay registered, so this runtime never
        re-bootstraps in-process. A publish() after shutdown that reaches a
        closed broker raises that adapter's own error, not a modulith error.
        Restart the process to get a working runtime (tests use
        ``_reset_for_testing`` instead).

        The local step (outbox stop + store drain) and the broker step
        (``registry.close_all()``) run INDEPENDENTLY: a failure in one does
        not skip the other — a store whose ``wait_for_dispatch()`` raises
        must not stop brokers from closing, which would leak their
        connections on every failed drain. When only one step fails,
        that single exception propagates unchanged; when BOTH fail, they're
        combined into an ``ExceptionGroup`` so neither failure silently
        displaces the other.
        """
        from .builtin import outbox

        local_error: BaseException | None = None
        try:
            await outbox.shutdown()
            store = outbox._store
            waiter = getattr(store, "wait_for_dispatch", None) if store is not None else None
            if waiter is not None:
                await waiter()
            self._owned_outbox = None
        except BaseException as exc:
            local_error = exc

        broker_error: BaseException | None = None
        registry = self._broker_registry
        if registry is not None:
            try:
                await registry.close_all()
            except BaseException as exc:
                broker_error = exc

        if local_error is not None and broker_error is not None:
            # ExceptionGroup requires Exception instances; BaseException
            # (CancelledError / KeyboardInterrupt) must propagate unwrapped.
            if isinstance(local_error, Exception) and isinstance(broker_error, Exception):
                raise ExceptionGroup(
                    "runtime shutdown failed: local drain and broker close both failed",
                    [local_error, broker_error],
                )
            raise local_error if not isinstance(local_error, Exception) else broker_error
        if local_error is not None:
            raise local_error
        if broker_error is not None:
            raise broker_error

    # ----- Test support -----------------------------------------------------

    def _reset_for_testing(self) -> None:
        """Reset to uninitialized state. ONLY for tests.

        Beyond nulling the runtime's own fields, this tears down the
        cross-cutting machinery that would otherwise leak between
        tests: registered brokers are closed (their connections otherwise
        outlive the "fresh runtime") and the outbox plugin's module state —
        store, serializer, retry task — is cleared, so a store configured by
        one test can't silently flip a later test's publish() onto the
        durable dispatch path. Closing brokers needs an event loop: with no
        loop running (the sync fixtures this method serves) a temporary one
        is used; inside a running loop the retry task is cancelled in place
        and broker close() is skipped (close_all() logs-and-swallows, so a
        loop-bound client can't fail the reset either way).
        """
        self._teardown_test_resources()
        self._bootstrapped = False
        self._config_overrides = {}
        self._config = None
        self._plugin_manager = None
        self._event_bus = None
        self._broker_registry = None
        self._consumer_registry = None
        self._modules = []
        self._pending_listeners = []
        self._listener_owners = {}
        self._unresolved_listener_modules = {}
        self._hosted_module = None
        self._cohosted_modules = ()
        self._remote_event_types = None
        self._consumer_built = False
        self._warned_missing_outbox_store = False
        self._warned_unbound_session = False
        self._warned_unheard = set()
        self._warned_unroutable = set()
        if self._owned_outbox is not None:
            from .adapters import postgres_outbox

            postgres_outbox._reset_for_testing()
            self._owned_outbox = None
        self._extra_plugins = []
        self._disabled_plugins = []
        # The manifest registry is a separate module-global, populated by
        # declare_module at import time. Resetting the runtime without clearing
        # it leaks manifests across re-bootstraps: a re-imported _manifest.py
        # hits declare_module's "already declared" guard, or verify_manifest
        # validates a stale module against the fresh bus. Reset them together.
        from . import manifest as _manifest_module

        _manifest_module._reset_for_testing()
        # Each discovery walk clears its import-failure ledger, but a worker
        # bootstraps without one, so a failure an earlier test recorded would
        # fail the worker's modulith_after_module_load for a same-named module.
        from .builtin import discovery as _discovery_module

        _discovery_module._import_failures.clear()

    def _teardown_test_resources(self) -> None:
        """Close brokers and clear outbox module state for _reset_for_testing."""
        from .builtin import outbox

        registry = self._broker_registry
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            if registry is not None and registry.schemes():
                try:
                    asyncio.run(registry.close_all())
                except RuntimeError:  # pragma: no cover - loop-policy edge cases
                    logger.debug("could not close brokers during test reset", exc_info=True)
        outbox._reset_for_testing()


# The module-level singleton. Decorators and publish() reach through this.
_runtime = Runtime()
