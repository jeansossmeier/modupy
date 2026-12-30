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
import contextlib
import importlib.machinery
import importlib.metadata
import inspect
import logging
import os
import pkgutil
import re
import sys
import threading
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator
from contextvars import ContextVar
from dataclasses import dataclass, fields, replace
from datetime import UTC, datetime
from functools import partial, wraps
from types import CodeType, FunctionType, ModuleType
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import uuid4

import modulith

from .brokers import BrokerRegistry, ConsumerRegistry, _split_broker_target
from .config import (
    Configuration,
    ConfigurationError,
    _did_you_mean,
    _is_supervised_worker,
    _merge_sources,
    _sqlalchemy_url,
    _unknown_keys_message,
    _validate,
    _warn_once,
    broker_name_advice,
    load_configuration,
)
from .discovery import (
    detect_application_package,
    find_module_spec,
    package_not_detected,
    rests_on_the_event,
)
from .event_bus import (
    InMemoryEventBus,
    _listener_name,
    _require_async_handler,
    invoke_listener,
    log_listener_failure,
)
from .manager import BootstrapHook, create_plugin_manager
from .types import EventPublication, EventPublishReceipt, ModuleInfo, Violation

if TYPE_CHECKING:
    from .builtin.observability import _ListenerOutcome
    from .serializers import JsonEventSerializer

logger = logging.getLogger("modulith")


def _unknown_outbox_name(name: str) -> str:
    """What to write instead of an ``outbox`` modupy has no name for, or ""."""
    known = ("memory", "postgres")
    if name in known:
        return ""
    hint = _did_you_mean(name, known, cutoff=0.5)
    return f" modupy's outboxes are 'memory' and 'postgres' (any SQL database).{hint}"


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


# Broker header naming the module packages whose process published the event,
# and the listeners without an owning module that ran there, comma-separated,
# so a consumer can tell which listeners already ran at the publisher (see
# ``Runtime.publisher_modules`` for the co-hosted module whose listener failed
# there). Absent when the publisher hosts no module. The outbox
# stores the same name in the row's carrier
# (``builtin.outbox._dispatch_broker_route``), so keep one spelling.
_PUBLISHER_MODULE_HEADER = "publisher_module"
# Older workers compare only package names and ignore this extra entry. It
# distinguishes a selective retry (which may omit every shared listener)
# from a stored list of modules whose listeners all succeeded.
_SELECTIVE_PUBLISHER = "@listeners"


# The driver the outbox uses for each database a URL can name, and the extra
# that installs it.
_ASYNC_DRIVERS = {
    "postgresql": ("postgresql+asyncpg", "postgres"),
    "postgres": ("postgresql+asyncpg", "postgres"),
    "mysql": ("mysql+aiomysql", "database"),
    "mariadb": ("mariadb+aiomysql", "database"),
    "sqlite": ("sqlite+aiosqlite", "database"),
}


def _closed_when_dropped() -> dict[str, Any]:
    """Arguments for ``sqlite3.connect``: a connection that nobody holds closes itself.

    aiosqlite loses the connection it is opening when the opening is cancelled,
    as it is when a test's event loop closes while the outbox works.
    """
    import sqlite3

    class Connection(sqlite3.Connection):
        def __del__(self) -> None:
            # Raised for a connection that never opened.
            with contextlib.suppress(sqlite3.ProgrammingError):
                self.close()

    # The last reference can go on another thread than aiosqlite's.
    return {"factory": Connection, "check_same_thread": False}


def _create_outbox_engine(
    url: str,
    pool: dict[str, Any],
    *,
    pooled: bool = True,
    setting: str | None = None,
    create: Callable[..., Any] | None = None,
) -> Any:
    """An async engine on ``url``, every misconfiguration as one that names
    the setting and the fix.

    ``pool`` holds the engine's ``outbox_options``: ``pool_size``, ``max_overflow``
    and ``pool_pre_ping``, which SQLite ignores. Without ``pooled``, each
    connection is closed after use, except the one that holds an in-memory
    SQLite database. ``setting`` is where ``url`` was given when not in the
    configuration, and ``create`` another function to build the engine with.

    The driver's own error is dropped, and only the URL's scheme is repeated:
    some of those errors quote the part of the URL that holds the password.
    """
    setting = setting or (
        "MODULITH_OUTBOX_URL"
        if os.environ.get("MODULITH_OUTBOX_URL") == url
        else "[tool.modulith].outbox_url"
    )
    match = re.match(r"([A-Za-z0-9_]+)(\+[A-Za-z0-9_]+)?://", url)
    scheme = match.group().removesuffix("://") if match else ""
    advised, extra = _ASYNC_DRIVERS.get(
        match.group(1) if match else "", _ASYNC_DRIVERS["postgresql"]
    )
    install = f"pip install 'modupy[{extra}]'"
    fix = f"Run: {install}" if scheme == advised else f"Use {advised}:// ({install})"
    try:
        from sqlalchemy.exc import ArgumentError, InvalidRequestError, NoSuchModuleError
        from sqlalchemy.ext.asyncio import create_async_engine
        from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool, QueuePool
    except ImportError:
        raise ConfigurationError(
            f"the outbox needs SQLAlchemy with asyncio support, which is not installed. Run: {install}"
        ) from None
    sizes = {key: value for key, value in pool.items() if key != "pool_pre_ping"}
    try:
        parsed = _sqlalchemy_url(url)
        if create is not None:
            return create(parsed, **sizes)
        if parsed.get_backend_name() == "sqlite":
            sqlite_kwargs: dict[str, Any] = dict(sizes)
            is_memory = parsed.database in (None, "", ":memory:")
            if not is_memory and parsed.get_dialect().get_pool_class(parsed) is NullPool:
                # SQLAlchemy 2.0.0-2.0.36 defaults file SQLite to NullPool, which
                # refuses pool_size/max_overflow and diverges from newer 2.0/2.1.
                sqlite_kwargs["poolclass"] = AsyncAdaptedQueuePool
            engine = create_async_engine(parsed, **sqlite_kwargs)
            if not pooled and isinstance(engine.pool, QueuePool):
                connect_args = (
                    _closed_when_dropped() if engine.dialect.driver == "aiosqlite" else {}
                )
                engine = create_async_engine(parsed, poolclass=NullPool, connect_args=connect_args)
            return engine
        from .adapters.db_broker import _create_server_engine

        if not pooled:
            sizes = {"poolclass": NullPool}
        # The advisory-lock pool copies this engine's pool class and check.
        return _create_server_engine(parsed, pool.get("pool_pre_ping", True), **sizes)
    except ModuleNotFoundError as exc:
        raise ConfigurationError(
            f"{setting} uses {scheme}://, whose driver {exc.name!r} is not installed. {fix}"
        ) from None
    except InvalidRequestError:
        raise ConfigurationError(
            f"{setting} uses {scheme}://, a synchronous driver, and the outbox needs an "
            f"async one. {fix}"
        ) from None
    except NoSuchModuleError:
        raise ConfigurationError(
            f"{setting} uses {scheme}://, which SQLAlchemy does not know. {fix}"
        ) from None
    except (ArgumentError, ValueError):
        raise ConfigurationError(
            f"{setting} is not a valid database URL. Write it as "
            "postgresql+asyncpg://user:password@host:5432/database, and percent-encode "
            "special characters in the password (@ is %40)"
        ) from None
    except TypeError:
        if not (pooled and sizes):
            raise
        raise ConfigurationError(
            f"outbox_options {', '.join(sizes)} do not apply to the {scheme}:// database "
            f"{setting} names: its connections are not pooled. Remove them"
        ) from None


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

# Worker hooks run after bootstrap, when there is no pending registration queue.
_loading_module: ContextVar[str | None] = ContextVar("modulith_loading_module", default=None)


def _after_module_load(manager: Any, module: ModuleInfo) -> None:
    """Keep module-specific plugin bindings scoped in both bootstrap paths."""
    token = _loading_module.set(module.package)
    try:
        manager.hook.modulith_after_module_load(module=module)
    finally:
        _loading_module.reset(token)


# True while a listener runs: its own publishes are follow-ups of a delivery,
# not a route that forgot to bind its session (``_warn_once_if_not_saved``).
_in_listener: ContextVar[bool] = ContextVar("_modulith_in_listener", default=False)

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


class _Import(NamedTuple):
    """The module execution that registered something, independent of the active app."""

    module: ModuleType
    spec: object
    application: str | None
    hook: BootstrapHook | None
    entry_point: str | None

    @property
    def is_current(self) -> bool:
        # reload() reuses the module object but installs a new spec.
        return (
            sys.modules.get(self.module.__name__) is self.module
            and self.module.__spec__ is self.spec
        )


@dataclass(eq=False, frozen=True)
class ImportTimeCall:
    """Something a module set up in modulith while it was imported.

    Python runs a module once per process, so after ``_reset_for_testing()``
    only repeating the call sets it up again.
    """

    origin: _Import
    repeat: Callable[[], object]
    is_setting: bool  # a configure() call, as opposed to a listener or a manifest
    undo: Callable[[], None] | None = None

    @property
    def module(self) -> ModuleType:
        return self.origin.module

    @property
    def is_current(self) -> bool:
        """Whether ``module`` is still the copy that an import of its name gives."""
        return self.origin.is_current


def _loading_entry_point() -> str | None:
    """Which installed plugin is importing this module, including indirect imports."""
    frame: Any = sys._getframe(1)
    while frame is not None and frame.f_code is not Runtime._bootstrap.__code__:
        if frame.f_code.co_name == "load":
            entry = frame.f_locals.get("self")
            if isinstance(entry, importlib.metadata.EntryPoint):
                return entry.name
        frame = frame.f_back
    return None


class _HookRegistration(NamedTuple):
    # Even hooks without app_package can consult the installed configuration.
    application: str
    invocation: BootstrapHook
    event_type: type
    targets: tuple[str, ...]
    site: tuple[tuple[CodeType, int], ...]


def _handler_identity(handler: Callable[..., Any]) -> tuple[int, ...]:
    target = getattr(handler, "__modulith_sync_wrapped__", handler)
    if inspect.ismethod(target):
        return id(target.__self__), id(target.__func__)
    return (id(target),)


def _callback_keys(handler: Callable[..., Any]) -> Iterator[tuple[object, ...]]:
    """Identify fresh callbacks without calling descriptors or comparing user objects."""
    target = getattr(handler, "__modulith_sync_wrapped__", handler)
    owner = None
    if inspect.ismethod(target):
        owner, target = target.__self__, target.__func__
    if not isinstance(target, FunctionType):
        return
    code = id(target.__code__)
    yield (code,)
    bindings: dict[int | str, object] = {}
    if owner is not None:
        for name in target.__code__.co_names:
            bindings[name] = inspect.getattr_static(owner, name, None)
    for position, cell in enumerate(target.__closure__ or ()):
        with contextlib.suppress(ValueError):  # An empty cell.
            bindings[position] = cell.cell_contents
    for field, value in bindings.items():
        # A captured tuple can combine a stable label with per-attempt state.
        # Keep their positions separate so a changed attempt doesn't hide the label.
        parts = value if type(value) is tuple else (value,)
        for index, part in enumerate(parts):
            if type(part) is str or type(part) is bytes or type(part) is int:
                yield (code, field, index, type(part), part)


def _guarded_handlers(
    previous: list[Callable[..., Any]], current: list[Callable[..., Any]]
) -> list[Callable[..., Any]] | None:
    """Reserve exact matches first. Never choose a guarded sibling by position."""
    if len(current) >= len(previous):
        return []
    matches = Counter(map(_handler_identity, current))
    unmatched = []
    for handler in previous:
        identity = _handler_identity(handler)
        if matches[identity]:
            matches[identity] -= 1
        else:
            unmatched.append(handler)
    if not matches.total():
        return unmatched

    # A fresh callback must point to exactly one previous registration, and
    # all its recognizable captures must agree about which one it replaced.
    by_key: dict[tuple[object, ...], set[int]] = {}
    for index, handler in enumerate(unmatched):
        for key in _callback_keys(handler):
            by_key.setdefault(key, set()).add(index)
    replaced: set[int] = set()
    for handler in current:
        identity = _handler_identity(handler)
        if not matches[identity]:
            continue
        matches[identity] -= 1
        candidates = set(range(len(unmatched)))
        for key in _callback_keys(handler):
            if key in by_key:
                candidates.intersection_update(by_key[key])
        if len(candidates) != 1 or candidates & replaced:
            return None
        replaced.update(candidates)
    return [h for index, h in enumerate(unmatched) if index not in replaced]


def _hook_site() -> tuple[tuple[CodeType, int], ...]:
    """The calls from the hook through any helpers that registered a listener.

    A retry can construct a fresh handler, and two instances of the same
    class can register the same method through a shared helper. Keep only
    code locations, never the frames or the failed attempt's locals.
    """
    site = []
    frame: Any = sys._getframe(1)
    while frame is not None and frame.f_code is not Runtime._bootstrap.__code__:
        site.append((frame.f_code, frame.f_lasti))
        if frame.f_code.co_name.startswith("modulith_"):
            break
        frame = frame.f_back
    return tuple(site)


def _module_being_imported() -> ModuleType | None:
    """The module whose import runs the calling code.

    None under a bootstrap that a module starts while it is imported: what the
    bootstrap sets up, the next one sets up again.
    """
    frame: Any = sys._getframe(1)
    while frame is not None:
        if frame.f_code is Runtime._bootstrap.__code__:
            return None
        if frame.f_code.co_name == "<module>":
            name = frame.f_globals.get("__name__")
            module = sys.modules.get(name) if name != "__main__" else None
            return module if getattr(module, "__dict__", None) is frame.f_globals else None
        frame = frame.f_back
    return None


def _imported_binding(handler: Callable[..., Any]) -> Callable[..., Any]:
    """Give each module registering the same async helper a distinct bus entry."""

    @wraps(handler)
    async def deliver(event: Any) -> None:
        await handler(event)

    deliver.__modulith_sync_wrapped__ = handler  # type: ignore[attr-defined]
    return deliver


def _waits_for_import_in(waiting: int | None, importing: int) -> bool:
    """Whether thread ``waiting`` is blocked on a module that thread ``importing`` is importing.

    Follows the chain through other threads: each blocked one sits in the
    ``acquire`` of an importlib module lock, and the lock names its owner.
    """
    frames = sys._current_frames()
    for _ in frames:
        frame = frames.get(waiting) if waiting is not None else None
        lock = frame.f_locals.get("self") if frame is not None else None
        if type(lock).__name__ != "_ModuleLock":
            return False
        waiting = getattr(lock, "owner", None)
        if waiting == importing:
            return True
    return False


def _require_event_instance(event: Any, function: str = "publish") -> None:
    """Refuse a value no listener can be registered for, instead of publishing it to nobody."""
    if isinstance(event, type):
        raise TypeError(
            f"{function}() needs an event instance, got the class {event.__name__!r}. "
            f"Write {function}({event.__name__}(...))."
        )
    if event is None:
        raise TypeError(f"{function}() needs an event instance, got None.")


def _nobody_subscribes(exc: Exception) -> bool:
    """Whether a broker refused an event because no consumer group wants it."""
    from .adapters.db_broker import NoSubscribersError

    return isinstance(exc, NoSubscribersError)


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
        # Held for a whole bootstrap, so concurrent first uses run one. After
        # bootstrap, the flag is read without locking.
        # Bootstrap imports application code while holding it, and another
        # thread may be importing the same module, which makes bootstrap wait
        # for that import. So nothing a module does on import may wait for this
        # lock, except the publish()/bootstrap() call ensure_bootstrapped()
        # refuses.
        self._bootstrap_lock = threading.Lock()
        # Guards the listener queue, the installed bus and the overrides. Held
        # only for a few statements of the runtime's own, never across an
        # import or a hook, so configure() and @listener can always take it.
        self._lock = threading.RLock()
        # The thread currently running _bootstrap(), or None. Lets re-entrant
        # calls (configure()/ensure_bootstrapped()/publish_sync() reached from
        # code imported or hooked *during* bootstrap) fail fast with a clear
        # error instead of recursing into a second bootstrap or silently
        # mutating state the current bootstrap already consumed.
        self._bootstrapping_thread: int | None = None
        # Type of the event whose publish() started the current bootstrap.
        self._first_event_type: type | None = None

        # Caller-supplied overrides via configure(). Applied during boot.
        self._config_overrides: dict[str, Any] = {}
        # Stage package defaults separately until the import succeeds. Another
        # thread can still change the process overrides while the import runs.
        self._importing_package: tuple[int, str] | None = None
        # Preserve a failed parent's positions relative to its cached children.
        # A vacant position keeps neither the module nor its obsolete settings.
        self._package_settings: dict[tuple[str, int], tuple[_Import, dict[str, Any]] | None] = {}
        self._applied_defaults: set[str] = set()
        self._application: str | None = None
        self._applications: set[str] = set()
        self._deferred_imports: list[ImportTimeCall] = []
        # Whether the current bootstrap has resolved the configuration, after
        # which a configure() call comes too late.
        self._configuration_read = False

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
        # Queue positions, since a hook and an import can register the same handler.
        self._package_registrations: dict[int, _Import] = {}
        self._hook_registrations: dict[int, _HookRegistration] = {}
        self._retry_hooks: dict[_HookRegistration, list[Callable[..., Any]]] = {}
        self._current_hook: BootstrapHook | None = None
        self._called_hooks: set[BootstrapHook] = set()

        # Module package whose import registered each listener (see
        # _owning_module_package), and the module packages a process-topology
        # worker hosts: the first, plus any others sharing its process. With a
        # hosted module set, only their own and untagged listeners (counted as
        # the first's) are consumed, dispatched or counted as local; with none
        # (single topology) every listener is local.
        self._listener_owners: dict[Callable[..., Any], str] = {}
        self._listener_sources: dict[Callable[..., Any], str] = {}
        self._manifest_imports: set[Callable[..., Any]] = set()
        self._hosted_module: str | None = None
        self._cohosted_modules: tuple[str, ...] = ()
        # Event types a consumer in another process subscribes to, fully
        # qualified, as far as this worker knows (see host_module); None when
        # it cannot know.
        self._remote_event_types: frozenset[str] | None = None
        # Set once a worker's consumer subscriptions and serializer allow-list
        # are computed from the listeners then registered; later listeners
        # are local-only (see register_listener).
        self._consumer_built = False
        # Importing-module names of the queued listeners. One registered before
        # the configuration (and so the application package) is known, such as
        # module packages an entry-point plugin imports while the plugin
        # manager loads, gets its owner when the queue is flushed. Verification
        # needs that owner before the bus is installed.
        self._queued_listener_modules: dict[int, tuple[str, ...]] = {}
        # In order, for the pytest plugin, which resets this runtime around a
        # test while the application's modules stay imported.
        self._import_time_calls: list[ImportTimeCall] = []

        # The (store, engine) pair bind_configured_outbox built from
        # ``outbox_url``; shutdown() disposes both.
        self._owned_outbox: tuple[Any, Any] | None = None
        # That store's serializer, whose allow-list each new local listener extends.
        self._outbox_serializer: JsonEventSerializer | None = None
        self._warned_missing_outbox_store = False
        self._warned_no_event: set[type] = set()
        self._warned_unsaved: set[type] = set()
        self._warned_unroutable: set[str] = set()

        # The event log of ``modulith dev``, None everywhere else.
        self._dev_events: ModuleType | None = None

        # Plugins injected programmatically (not via entry points), registered
        # at bootstrap. Embedding contexts — most notably the pytest plugin's
        # event-capturing spy — append here before triggering bootstrap.
        self._extra_plugins: list[Any] = []
        # False in tests: a pooled connection can only be closed on the event loop
        # that opened it, and a test's loop is closed before its fixtures end.
        self._pool_outbox = True

        # Plugin names to skip at bootstrap — forwarded to
        # create_plugin_manager(disable=...). Set via
        # configure(disable_plugins=[...]); the extra_plugins counterpart.
        # This is what makes the documented escape hatches (e.g.
        # disable=['modulith.observe-shield'], or replacing a built-in)
        # reachable from application configuration.
        self._disabled_plugins: list[str] = []
        self._disable_plugins_configured = False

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

        A bootstrap imports the application package before it reads the
        overrides, so a call at the top of that package's ``__init__.py`` counts
        in every process, whichever one starts first. The check and the record
        share the lock the overrides are read under, so a call racing a
        concurrent first publish either counts or raises; it is never dropped.

        Beyond Configuration fields, one runtime-level kwarg is accepted:
        ``disable_plugins`` — a list/tuple of plugin names to skip at
        bootstrap (built-in module paths, entry-point names, or the
        observe-shield's ``modulith.observe-shield``), forwarded to
        ``create_plugin_manager(disable=...)``.
        """
        module = _module_being_imported()
        with self._lock:
            if self._configuration_read:
                # The override would be silently dropped — fail loudly instead.
                raise ConfigurationError(
                    "configure() called while modulith is bootstrapping (from "
                    "module import code or a plugin hook). Configuration is "
                    "already resolved at this point — call configure() at the top "
                    "of the application package's __init__.py, or at application "
                    "startup before the first @listener registration or publish() "
                    "call."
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
                disable = overrides["disable_plugins"]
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
                overrides["disable_plugins"] = list(disable)
            if module is not None:
                repeat = partial(self.configure, **overrides)
                origin = self._import_origin(module)
                self._import_time_calls.append(ImportTimeCall(origin, repeat, is_setting=True))
                occurrence = 0
                while prior := self._package_settings.get((module.__name__, occurrence)):
                    if not prior[0].is_current:
                        break
                    occurrence += 1
                self._package_settings[module.__name__, occurrence] = origin, overrides.copy()
                active = self._importing_package
                if active is not None and active[0] == threading.get_ident():
                    return
                # A caller can also import the application before startup, or
                # reload it between attempts. Make its defaults visible now,
                # without turning them into overrides for a replacement app.
                if "disable_plugins" in overrides and not self._disable_plugins_configured:
                    self._disabled_plugins = overrides["disable_plugins"]
                for name, value in overrides.items():
                    if name == "disable_plugins":
                        continue
                    if name not in self._config_overrides or name in self._applied_defaults:
                        self._config_overrides[name] = value
                        if name != "package":
                            self._applied_defaults.add(name)
                return
            if "disable_plugins" in overrides:
                self._disabled_plugins = overrides.pop("disable_plugins")
                self._disable_plugins_configured = True
            self._applied_defaults.difference_update(overrides)
            self._config_overrides.update(overrides)

    def _registration_application(self) -> str | None:
        thread = threading.get_ident()
        if self._importing_package is not None and self._importing_package[0] == thread:
            return self._importing_package[1]
        return self._application if self._bootstrapping_thread == thread else None

    def _import_origin(self, module: ModuleType) -> _Import:
        application = self._registration_application()
        hook = self._current_hook if application is not None else None
        loading = application is not None and self._configuration_read and self._config is None
        return _Import(
            module, module.__spec__, application, hook, _loading_entry_point() if loading else None
        )

    def remember_import_time_call(
        self,
        repeat: Callable[[], object],
        *,
        is_setting: bool = False,
        undo: Callable[[], None] | None = None,
    ) -> None:
        """Record that a module made this call while it was imported, if one did."""
        module = _module_being_imported()
        if module is not None:
            self._import_time_calls.append(
                ImportTimeCall(self._import_origin(module), repeat, is_setting, undo)
            )

    def repeat_import_time_calls(self, calls: Iterable[ImportTimeCall]) -> None:
        """Set up again what the modules of ``calls`` had set up while they were imported."""
        for call in calls:
            call.repeat()
            self._import_time_calls.append(call)

    def register_listener(self, event_type: type, handler: Callable[..., Any]) -> None:
        """Register a listener. Works before, during, and after bootstrap.

        Pre-bootstrap and mid-bootstrap (no *published* bus yet): queue for
        the single flush that runs near the end of bootstrap.
        Post-bootstrap: register directly on the live bus. In a worker whose
        consumer is already built, that listener is local-only: it is never
        subscribed, so a WARNING says so.

        The check-then-act runs under ``_lock``, and so does the commit point
        of ``_bootstrap``, which moves what is still queued onto the bus it
        installs. A registration made at any moment of a bootstrap, on its own
        thread or another, therefore lands in the queue the commit point
        drains or on the live bus, never in a queue already consumed.
        """
        # Validate here — not only inside the bus — so a sync handler is
        # rejected at the registration call site instead of surfacing as a
        # confusing failure when the queued listener is flushed at bootstrap.
        _require_async_handler(event_type, handler)
        importing = _importing_module_names()
        module = _module_being_imported()
        if (
            importing
            and isinstance(handler, FunctionType)
            and handler.__module__ != importing[0]
            and not hasattr(handler, "__modulith_sync_wrapped__")
            and module is not None
        ):
            handler = _imported_binding(handler)
        origin = self._import_origin(module) if module is not None else None
        with self._lock:
            self._register(event_type, handler, importing, origin)
            if origin is not None:
                repeat = partial(self._register, event_type, handler, importing, origin)
                self._import_time_calls.append(ImportTimeCall(origin, repeat, False))

    def _register(
        self,
        event_type: type,
        handler: Callable[..., Any],
        importing: tuple[str, ...],
        origin: _Import | None,
    ) -> None:
        with self._lock:
            if self._event_bus is None:
                index = len(self._pending_listeners)
                if origin is not None:
                    self._package_registrations[index] = origin
                elif (
                    self._current_hook is not None
                    and (application := self._registration_application()) is not None
                ):
                    self._hook_registrations[index] = _HookRegistration(
                        application,
                        self._current_hook,
                        event_type,
                        getattr(handler, "__modulith_broker_targets__", ()),
                        _hook_site(),
                    )
                    importing = ()
            # A partial installed by a module hook binds that module's arguments.
            # A plain function with the same name in another worker must never
            # be able to complete its durable rows.
            hook_package = _loading_module.get()
            if (
                hook_package
                and origin is None
                and (
                    isinstance(getattr(handler, "__modulith_sync_wrapped__", handler), partial)
                    or inspect.ismethod(handler)
                    or getattr(handler, "__modulith_instance_listener__", False)
                )
            ):
                importing = (hook_package,)
            owner = self._owning_module_package(importing)
            if importing:
                self._listener_sources[handler] = importing[0]
                if any(name.endswith("._manifest") for name in importing):
                    self._manifest_imports.add(handler)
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
                self._register_on(self._event_bus, event_type, handler)
            else:
                self._pending_listeners.append((event_type, handler))
                if importing:
                    self._queued_listener_modules[len(self._pending_listeners) - 1] = importing

    def _register_on(
        self, event_bus: InMemoryEventBus, event_type: type, handler: Callable[..., Any]
    ) -> None:
        """Register on ``event_bus``, and let the outbox read the event's saved rows back."""
        event_bus.register(event_type, handler)
        if self._outbox_serializer is not None and self.local_listeners([handler]):
            from .serializers import _event_type_name

            allowed = self._outbox_serializer._allowed_event_types
            assert allowed is not None  # bind_configured_outbox passed a list
            allowed.add(_event_type_name(event_type))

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

        ``remote_event_types`` names, fully qualified, the event types consumed
        in another process; of its events with a local listener, this process
        sends only those to the broker (see ``_broker_route_target``). None,
        the default, means unknown: it then sends every one.
        """
        self._hosted_module = module_package
        self._cohosted_modules = cohosted
        self._remote_event_types = (
            None if remote_event_types is None else frozenset(remote_event_types)
        )

    def add_remote_event_types(self, event_types: Collection[str]) -> None:
        """Send these event types to the broker too, from the next publish on."""
        if self._remote_event_types is not None:
            self._remote_event_types |= frozenset(event_types)

    def forget_remote_event_types(self) -> None:
        """Send every event to the broker: who else consumes them is unknown."""
        self._remote_event_types = None

    def keep_events_in_memory(self) -> None:
        """Send no event with a local listener to the broker, unless it is ``@externalized``."""
        self._remote_event_types = frozenset()

    def in_memory_event_types(self) -> dict[str, set[str | None]]:
        """The event types with a local listener that never leave this process.

        Each with the module packages owning those listeners, None for one that
        no module owns, such as a plugin's.
        """
        remote, bus = self._remote_event_types, self._event_bus
        if remote is None or bus is None:
            return {}
        return {
            fqn: {
                self._listener_owners.get(h)
                for h in self.local_listeners(bus.listeners_for(event_type))
            }
            for event_type in self.local_event_types(bus)
            if (fqn := f"{event_type.__module__}.{event_type.__qualname__}") not in remote
            and not getattr(event_type, "__modulith_externalized__", False)
        }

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

    def manifest_listeners(
        self, bus: InMemoryEventBus
    ) -> dict[str | None, list[Callable[..., Any]]]:
        """Group only explicit owners for module declarations.

        The first hosted module dispatches unowned listeners on behalf of the
        process. That routing choice cannot satisfy a module's manifest.
        """
        registered: dict[str | None, list[Callable[..., Any]]] = {}
        for event_type in bus.registered_event_types():
            for handler in bus.listeners_for(event_type):
                owner = self._listener_owners.get(handler)
                registered.setdefault(owner, []).append(handler)
        return registered

    def publisher_modules(
        self, failed: Collection[str] = (), *, event_type: type | None = None
    ) -> str | None:
        """The ``publisher_module`` header value: the module packages this process hosts.

        With ``event_type``, the ids of the listeners that ran here and that
        other workers may have registered too follow (see ``_publisher_name``).

        ``failed`` holds the names of those that raised at an in-memory
        publish. A worker hosting several modules leaves them out, so each
        module's own consumer runs the broker copy as its retry, just as it
        would in a worker of its own. A worker hosting one module names all
        regardless: the failed listener is the publisher's own, which runs in
        its process only.
        """
        if self._hosted_module is None:
            return None
        ran = [self._hosted_module, *self._cohosted_modules]
        if event_type is not None and self._event_bus is not None:
            local = self.local_listeners(self._event_bus.listeners_for(event_type))
            extra = dict.fromkeys(self._publisher_name(h) for h in local)
            for package in ran:
                extra.pop(package, None)
            if extra:
                ran.extend((_SELECTIVE_PUBLISHER, *extra))
        if self._cohosted_modules:
            ran = [name for name in ran if name not in failed]
        return ",".join(ran) or None

    def _publisher_name(self, handler: Callable[..., Any]) -> str:
        """What the ``publisher_module`` header names ``handler`` by.

        Its module, or its own id when several workers can hold it: a plugin's
        listener, which no module owns, or one from a file outside its owner's
        package, such as ``app/shared.py``, which each worker counts as the
        module's whose import loaded it there.
        """
        from .builtin.outbox import _listener_id

        owner = self._listener_owners.get(handler)
        # A partial registered in orders and another registered in billing
        # can wrap the same function. Only a registration *in* a shared file
        # can represent the same listener in both workers.
        return owner if owner and owner == self._listener_home(handler) else _listener_id(handler)

    def _listener_home(self, handler: Callable[..., Any]) -> str | None:
        """The module with the registration, regardless of where the helper was defined."""
        source = self._listener_sources.get(handler) or getattr(handler, "__module__", None)
        return self._owning_module_package((source or "",))

    def _legacy_publisher_name(self, handler: Callable[..., Any]) -> str:
        """Reconstruct the name used before headers carried a listener marker.

        Older publishers compared the defining module with the owner. In
        particular, an unbounded async partial belonged to functools. A
        timeout wrapper already carried the wrapped function's module.
        """
        from .builtin.outbox import _listener_names

        owner = self._listener_owners.get(handler)
        original = getattr(handler, "__modulith_sync_wrapped__", handler)
        named = (
            original
            if isinstance(original, partial)
            and inspect.iscoroutinefunction(original)
            and not hasattr(handler, "__modulith_listener_timeout__")
            else handler
        )
        if owner and owner == self._owning_module_package(
            (getattr(named, "__module__", None) or "",)
        ):
            return owner
        return _listener_names(handler, for_header=True)[-1]

    def _remaining_listeners(
        self, handlers: list[Callable[..., Any]], publishers: set[str]
    ) -> list[Callable[..., Any]]:
        """Skip only the deliveries acknowledged in this header's format."""
        if _SELECTIVE_PUBLISHER in publishers:
            from .builtin.outbox import _listener_names

            # Early marked headers used the importing owner's prefix for
            # shared instances, and no prefix for app-root bindings. Never
            # let an old spelling suppress another registration.
            current = {h: self._publisher_name(h) for h in handlers}
            aliases: dict[str, list[Callable[..., Any]]] = {}
            for handler, name in current.items():
                owner = self._listener_owners.get(handler)
                if name == owner:
                    continue
                for old in _listener_names(handler, for_header=True)[1:]:
                    if owner is None or old.startswith(f"{owner}:"):
                        aliases.setdefault(old, []).append(handler)
            acknowledged = {
                matches[0]
                for old, matches in aliases.items()
                if old in publishers and old not in current.values() and len(matches) == 1
            }
            return [h for h in handlers if current[h] not in publishers and h not in acknowledged]

        # A root-level listener such as shop.audit looks like a module package.
        # Recognize the listener before falling back to a packages-only header.
        app = (self._hosted_module or "").rpartition(".")[0]
        legacy = [(h, self._legacy_publisher_name(h)) for h in handlers]
        if any(name.rpartition(".")[0] != app for name in publishers) or any(
            name in publishers and name != self._listener_owners.get(h) for h, name in legacy
        ):
            # Old unscoped names cannot distinguish two independent bindings
            # of the same helper, even in two different shared files. Prefer
            # a possible repeat to dropping the other worker's delivery.
            return [
                h
                for h, name in legacy
                if name not in publishers
                or (
                    self._listener_owners.get(h) not in publishers
                    # The app root registers its binding in every worker.
                    # Older publishers named it by the wrapped function.
                    and self._listener_sources.get(h) != app
                    and name != self._publisher_name(h)
                )
            ]
        return [
            h
            for h in handlers
            if self._listener_owners.get(h, self._hosted_module) not in publishers
        ]

    def bind_configured_outbox(self, bus: Any = None) -> None:
        """Bind a ``PostgresPublicationStore`` on ``outbox_url`` when none is bound.

        No-op for the memory outbox, without a URL, or when the application
        already called ``outbox.configure()``: an explicit store wins, and a
        WARNING names any ``outbox_options`` tuning keys it left unapplied. A
        ``configure()`` that raises leaves no store or engine behind. The
        serializer admits only the event types of this process's local
        listeners on ``bus`` (default: the installed bus), the only rows it
        may deserialize; a listener registered later adds its own. The claim,
        retry, dead-letter, completion and renaming settings of
        ``outbox_options`` are applied by the same ``configure()`` call that
        binds the store, so no after-commit dispatch runs without them. That
        call also starts the retry loop when an event loop is running
        (``modulith.bootstrap()`` from a lifespan); otherwise the loop starts on
        ``outbox.start()`` or the first transactional publish.
        ``outbox_options.sqlite_wal = true`` switches a SQLite ``outbox_url``
        database to WAL journal mode on every connection of the engine built
        here. Any other database ignores it, so one pyproject can serve a
        SQLite development setup and a Postgres deployment; unset, the
        database's journal mode is never touched.
        ``outbox_options.pool_size`` and ``max_overflow`` size that engine's pool.
        On PostgreSQL and MySQL the engine tests a pooled connection each time it
        takes one and replaces one the server has closed;
        ``outbox_options.pool_pre_ping = false`` turns that off.
        ``outbox.shutdown()`` disposes the store and its engine: process-topology
        workers reach it through ``Runtime.shutdown``, a single-process app
        calls it directly.

        Raises ``ConfigurationError`` when the URL, its driver or SQLAlchemy
        itself is unusable.
        """
        from .builtin import outbox

        cfg = self._config
        if cfg is None or cfg.outbox == "memory" or not cfg.outbox_url:
            return
        tuning: dict[str, Any] = {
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
                "renamed_listeners",
            )
            if key in cfg.outbox_options
        }
        pool: dict[str, Any] = {
            key: cfg.outbox_options[key]
            for key in ("pool_size", "max_overflow", "pool_pre_ping")
            if key in cfg.outbox_options
        }
        if outbox._store is not None:
            if tuning or pool:
                logger.warning(
                    "outbox_options %s are ignored: an outbox store bound with "
                    "outbox.configure() before bootstrap keeps its own settings. "
                    "Every process on one outbox table must use the same "
                    "claim_strategy: lease and advisory_lock sweepers cannot see "
                    "each other's claims.",
                    ", ".join(sorted({**tuning, **pool})),
                )
            return
        engine = _create_outbox_engine(cfg.outbox_url, pool, pooled=self._pool_outbox)
        from sqlalchemy import event

        from .adapters.postgres_outbox import PostgresPublicationStore
        from .serializers import JsonEventSerializer

        if bus is None:
            bus = self._event_bus
        if cfg.outbox_options.get("sqlite_wal") and engine.dialect.name == "sqlite":
            event.listen(engine.sync_engine, "connect", _set_journal_mode_wal)
        store = PostgresPublicationStore(engine)
        try:
            event_types = self.local_event_types(bus) if bus is not None else []
            serializer = JsonEventSerializer(allowed_event_types=event_types)
            outbox.configure(store, serializer, **tuning)
        except BaseException:
            # A refused configure() must not strand the store on the live-store
            # stack or the engine's pool: each retried bootstrap would leak both.
            store._deactivate()
            engine.sync_engine.dispose()
            raise
        self._owned_outbox = outbox._owned_resources = (store, engine)
        self._outbox_serializer = serializer
        if unknown := _unknown_outbox_name(cfg.outbox):
            _warn_once(
                f"outbox={cfg.outbox}",
                "outbox is %r.%s Any other name with an outbox_url works as 'postgres' does, "
                "so events are saved there. Write 'postgres' to keep that, or 'memory' to turn "
                "the outbox off.",
                cfg.outbox,
                unknown,
            )

    def local_event_types(self, bus: Any) -> list[type]:
        """Registered event types with at least one listener this process owns."""
        event_types: list[type] = bus.registered_event_types()
        if self._hosted_module is None:
            return event_types
        return [t for t in event_types if self.local_listeners(bus.listeners_for(t))]

    def _before_publish(self, event: Any, sync_module: str | None) -> None:
        from .builtin.observability import _end_publish_span, _sync_caller

        # Only the opening hooks need the other thread's caller. Listener
        # tasks and any background work they start must not inherit it.
        caller = _sync_caller.set((event, sync_module)) if sync_module is not None else None
        try:
            self._plugin_manager.hook.modulith_before_event_published(event=event)
            if self._dev_events is not None:
                self._dev_events.publishing(event)
        except BaseException as exc:
            # A wrapper can veto after tracing started. Neither public closing
            # hook applies to a publish that the before hook never accepted.
            _end_publish_span(exc)
            raise
        finally:
            if caller is not None:
                _sync_caller.reset(caller)

    async def publish(self, event: Any, *, _sync_module: str | None = None) -> None:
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
        _require_event_instance(event)
        from .builtin import outbox

        if not self._bootstrapped:
            never_started = outbox._retry_task is None
            self.ensure_bootstrapped(type(event))
            if never_started:
                outbox._warn_once_of_a_late_start()
        self._question_a_value_that_is_no_event(event, "publish")
        from .builtin.observability import _publish_scope

        # A pluggy wrapper can abort before yielding to any closing hook.
        # Own the lifetime of the built-in observers here, even in that case.
        with _publish_scope():
            self._before_publish(event, _sync_module)
            dev_events = self._dev_events
            receipt = None
            try:
                receipt = await self._publish_accepted(event)
            finally:
                if dev_events is not None:
                    dev_events.published(event, receipt)

    async def _publish_accepted(self, event: Any) -> EventPublishReceipt | None:
        from .builtin import outbox

        pm = self._plugin_manager
        assert pm is not None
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
                        records.append(
                            await outbox._persist_broker_payload(
                                event, target, payload, optional=optional
                            )
                        )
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
            return receipt

        self._warn_once_if_not_saved(event)
        await self._dispatch_with_hooks(event)
        return None

    def _question_a_value_that_is_no_event(self, event: Any, function: str) -> None:
        """Report a value whose class is no event class and has no listener.

        A builtin such as a dict is refused: no serializer sends one to another
        process either. An object of the application's own class may be an event
        that nobody marked and nothing listens to yet, so it is a warning, once
        per class and only where no other process could take the event.
        """
        cls = type(event)
        marks = ("__dataclass_fields__", "__modulith_event__", "__modulith_externalized__")
        if any(hasattr(cls, mark) for mark in marks):
            return
        assert self._event_bus is not None and self._config is not None
        if self._event_bus.listeners_for(cls):
            return
        if cls.__module__ == "builtins":
            raise TypeError(
                f"{function}() needs an event instance, got a value of type {cls.__name__!r}, "
                "which no listener takes. Declare a class for the event with @event and "
                "@dataclass(frozen=True), and publish an instance of it."
            )
        if self._config.topology != "single" or cls in self._warned_no_event:
            return
        self._warned_no_event.add(cls)
        logger.warning(
            "%s() got an instance of %s.%s, which is not an event class and has no listener, "
            "so nobody received it. Publish an instance of an event class, with the values "
            "copied into its fields. If this class is an event, mark it with @event; this "
            "message is logged once per class.",
            function,
            cls.__module__,
            cls.__qualname__,
        )

    def _warn_once_if_not_saved(self, event: Any) -> None:
        """Warn when a publish that takes the direct path was probably meant
        for the outbox: once per process while no store is bound, and once per
        event type while one is.

        A listener's own unbound publish stays quiet: the delivery that runs
        the listener is what gets retried.
        """
        from .builtin import outbox

        if outbox._store is None:
            self._warn_once_if_outbox_store_missing()
            return
        assert self._event_bus is not None and self._config is not None
        event_type = type(event)
        abandoned_bind = outbox._has_open_bind()
        if (
            event_type in self._warned_unsaved
            or (_in_listener.get() and not abandoned_bind)
            or (self._config.topology == "single" and not self._event_bus.listeners_for(event_type))
        ):
            return
        self._warned_unsaved.add(event_type)
        logger.warning(
            "%s.%s was not saved in the outbox: it was published %s. It is delivered "
            "directly, without retries, and is lost if this process stops first. To save "
            "it with your data, publish inside `async with transaction(session_maker) as "
            "session:` (from modulith.builtin.outbox import transaction). If you want "
            "direct delivery here, ignore this message; it is logged once per event type.",
            event_type.__module__,
            event_type.__qualname__,
            "after the bound session was gone, because unbind_session() was never called"
            if abandoned_bind
            else "with no session bound",
        )

    def _warn_once_if_outbox_store_missing(self) -> None:
        """Warn once per process that a non-memory ``outbox`` has no store.

        Events are then dispatched in memory right away: not durable, and
        before the business commit. Bootstrap cannot say so, because an
        application may still call ``outbox.configure()`` after it; the callers
        are ``outbox.start()`` and the first publish.
        """
        from .builtin import outbox

        cfg = self._config
        if self._warned_missing_outbox_store or cfg is None or cfg.outbox == "memory":
            return
        if outbox.configure.__module__ != outbox.__name__:  # modulith_no_outbox replaced it
            return
        self._warned_missing_outbox_store = True
        if cfg.outbox_url:
            fix = "set auto_discover = true so outbox_url binds a store at bootstrap"
        else:
            fix = (
                "set [tool.modulith].outbox_url (or MODULITH_OUTBOX_URL) to your business "
                "database's async SQLAlchemy URL"
            )
        logger.warning(
            "outbox is %r but no outbox store is bound, so events are delivered in memory: "
            "none are saved, and one published in a transaction is delivered before it "
            "commits. To save events, %s, or call outbox.configure() with a store of your "
            "own before outbox.start().%s",
            cfg.outbox,
            fix,
            _unknown_outbox_name(cfg.outbox),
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
        failed_listeners: Collection[str] = (),
        route: tuple[str, bytes | list[BaseException], bool, bool] | None = None,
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
                failed_listeners=failed_listeners,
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
        from .builtin.observability import _end_publish_span

        try:
            if self._plugin_manager is not None:
                self._plugin_manager.hook.modulith_on_publish_error(event=event, exception=exc)
        finally:
            _end_publish_span(exc)
            if self._dev_events is not None:
                self._dev_events.publish_failed(event, exc)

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
        and ``SystemExit``, which propagate. The bytes are those of the default
        JSON serializer, without its check that a listener can rebuild the
        event: these publications are observational only — they are never
        persisted or redelivered.

        Skipped — back to ``b""`` — when no hookimpl outside modulith is
        registered for any publication-carrying hook: a full recursive
        dataclass walk dominates the cost of an in-memory publish, and on the
        default plugin set not one byte of it is ever read.
        """
        if not self._payload_is_observed():
            return b""

        from .serializers import JsonEventSerializer

        try:
            return JsonEventSerializer()._encode(event)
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
            if route is not None:
                await self._route_to_broker_guarded(
                    event,
                    has_local_handler=True,
                    failed_listeners={self._publisher_name(h) for h, _ in failures},
                    route=route,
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
                    f"listener {_listener_name(handler)} raised CancelledError: something it "
                    "awaited was cancelled"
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
        failures: list[tuple[Callable[..., Any], BaseException]] | None = None,
    ) -> None:
        """Deliver an event received from another process to local listeners.

        ``traceparent`` / ``tracestate`` are the W3C headers the producer sent
        with the message; the dispatch hooks receive them as the publication's
        ``trace_context``, so a dispatch span joins the producer's trace.

        ``publisher_module`` is the message's ``publisher_module`` header (see
        ``publisher_modules``). The process that sent it already ran the
        listeners it names, so they are skipped here; every other listener
        runs. Without the header, every local listener runs.

        ``failures`` receives each failed listener with its exception instead of
        the log: the consumer knows the delivery attempt, and logs both in one line.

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
        # Header format and alias ambiguity depend on *all* registrations
        # for this event, even when each module has its own consumer group.
        inventory = bus._bus if isinstance(bus, _ModuleListeners) else bus
        handlers = self.local_listeners(inventory.listeners_for(type(event)))
        if publisher_module:
            handlers = self._remaining_listeners(handlers, set(publisher_module.split(",")))
        if isinstance(bus, _ModuleListeners):
            handlers = [h for h in handlers if bus._owns(h)]
        if not handlers:
            return
        trace_context = {"traceparent": traceparent} if traceparent else None
        if trace_context is not None and tracestate:
            trace_context["tracestate"] = tracestate
        failed = await self._run_listeners(
            event,
            handlers,
            payload=self._serialized_payload(event),
            event_type=f"{type(event).__module__}.{type(event).__qualname__}",
            from_publish=False,
            trace_context=trace_context,
            log_failures=failures is None,
        )
        if failures is not None:
            failures.extend(failed)
        if failed:
            raise failed[0][1]

    @contextlib.contextmanager
    def _listener_scope(
        self, event: Any, publication: EventPublication, *, from_publish: bool
    ) -> Iterator[_ListenerOutcome]:
        """Bracket the hooks even when a wrapper skips a built-in observer."""
        from .builtin.observability import _dispatch_scope

        pm = self._plugin_manager
        name = publication.listener
        with _dispatch_scope(from_publish=from_publish) as outcome:
            log = (
                self._dev_events.listener_scope(name, outcome)
                if self._dev_events is not None
                else contextlib.nullcontext()
            )
            with log:
                try:
                    yield outcome
                finally:
                    # A failed store write must not replace the listener's outcome.
                    if pm is not None:
                        pm.hook.modulith_on_listener_complete(
                            event=event,
                            listener_name=name,
                            publication=publication,
                            exception=outcome.exception,
                        )

    async def _run_listeners(
        self,
        event: Any,
        handlers: list[Callable[..., Any]],
        *,
        payload: bytes,
        event_type: str,
        from_publish: bool = True,
        trace_context: dict[str, str] | None = None,
        log_failures: bool = True,
    ) -> list[tuple[Callable[..., Any], BaseException]]:
        """Run every listener concurrently, wrapped in the per-listener hooks.

        Returns each failed listener with its exception, in handler order,
        rather than raising: the caller still has work to finish (broker
        fan-out, which needs to know whose listeners failed, and the
        post-publish hook) that a local listener failure must not skip, and it
        raises the first failure itself. Every failure is logged HERE,
        before returning, so a caller that goes on to raise for its own reasons
        — a broker route failing during an outage — can never swallow the
        listener diagnostics along with it. Without ``log_failures`` that is
        left to the caller.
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
            with self._listener_scope(event, pub, from_publish=from_publish) as outcome:
                pm.hook.modulith_on_listener_dispatch(
                    event=event, listener_name=name, publication=pub
                )
                _in_listener.set(True)  # gather() runs this in a task of its own
                try:
                    # A listener can cancel itself and return without yielding.
                    # Observe its final task result before firing completion.
                    await asyncio.create_task(invoke_listener(handler, event))
                except BaseException as exc:
                    outcome.exception = exc
                    pm.hook.modulith_on_listener_error(
                        event=event, listener_name=name, publication=pub, exception=exc
                    )
                    raise

        results = await asyncio.gather(*(_run_one(h) for h in handlers), return_exceptions=True)

        failures: list[tuple[Callable[..., Any], BaseException]] = []
        for handler, result in zip(handlers, results, strict=False):
            if isinstance(result, BaseException):
                if log_failures:
                    log_listener_failure(logger, handler, event, result)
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
          * a process other than this one may consume it — a cross-module
            event with no local listener, or one a local listener shares with a
            module elsewhere — routed under the default scheme.

        A process that hosts no module runs every listener itself, so only an
        event with none leaves it. A worker sends an event with a local
        listener too, unless it knows that nothing outside it consumes that
        event (``host_module``'s ``remote_event_types``): not sending would
        lose the event without a trace. Such an event gets an on-failure route
        in a worker hosting several modules: sent only when a co-hosted
        listener raises at a non-transactional publish, whose module's consumer
        then retries it from the copy (see ``publisher_modules``).

        A route sent only because ``remote_event_types`` is unknown, and an
        on-failure route, are optional: an event with no JSON form stays
        in-process (see ``_wire_payload``), and a database broker's
        ``NoSubscribersError`` means that nobody else listens. One a module in
        another process consumes is not, so such an event fails the publish
        instead of missing that module. The destination is the fully-qualified
        event name (module + qualname), matching the ``event_type`` header so a
        future consumer keys producer and consumer identically.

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
            # No externalization signal: the default scheme, unless every
            # listener is known to run here.
            if has_local_handler and self._hosted_module is None:
                return None
            fqn = f"{type(event).__module__}.{type(event).__qualname__}"
            target = f"{cfg.broker}:{fqn}"
            remote = self._remote_event_types
            optional = has_local_handler and (remote is None or fqn not in remote)
            if optional and remote is not None:
                return (target, True, True) if self._cohosted_modules else None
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
                f"the configured scheme. {broker_name_advice(scheme)}"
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
                "this worker receive it. A worker sends an event it listens to "
                "itself when a module or service in another process may listen to "
                "it too, and to retry a listener here that failed; if one does, "
                "give the event a JSON form.",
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
    ) -> tuple[str, bytes | list[BaseException], bool, bool] | None:
        """The broker target of a direct publish, its wire payload, whether the
        route is optional, and whether it is sent only when a listener fails, or
        None when the event stays in-process (``_broker_route_target``).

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
            return target, encoded, True, True
        payload = self._direct_payload(event, encoded, optional=optional)
        return None if payload is None else (target, payload, optional, False)

    async def _maybe_route_to_broker(
        self,
        event: Any,
        *,
        has_local_handler: bool,
        failed_listeners: Collection[str] = (),
        route: tuple[str, bytes | list[BaseException], bool, bool] | None = None,
    ) -> None:
        """Send an event to the broker when it crosses processes (direct path).

        Routing rules and failure modes live in ``_broker_route_target``.
        Used ONLY by the non-durable dispatch path — inside a transaction the
        runtime persists the route via ``outbox.persist_broker_route`` instead
        and the send happens after commit (see ``publish``). ``failed_listeners``
        names the ones that just raised (see
        ``publisher_modules``); an on-failure route is sent only when there
        are some. ``route`` is what ``_direct_route`` resolved before the
        listeners ran; without one it is resolved here.
        """
        if route is None:
            route = self._direct_route(event, has_local_handler=has_local_handler)
            if route is None:
                return
        target, payload, optional, on_failure = route
        if on_failure:
            if not failed_listeners:
                return
            target = self._checked_target(event, target)
            sent = self._direct_payload(event, payload, optional=optional)
            if sent is None:
                return
            payload = sent
        assert isinstance(payload, bytes)  # _direct_route settled a route sent regardless
        registry = self._broker_registry
        assert registry is not None  # _broker_route_target resolved a target

        from .builtin.observability import _publish_trace_context, trace_headers

        event_type = f"{type(event).__module__}.{type(event).__qualname__}"
        headers = {"event_type": event_type, **trace_headers(_publish_trace_context())}
        publishers = self.publisher_modules(failed_listeners, event_type=type(event))
        if publishers is not None:
            headers[_PUBLISHER_MODULE_HEADER] = publishers
        try:
            await registry.publish(target, payload, headers)
        except Exception as exc:
            if not (optional and _nobody_subscribes(exc)):
                raise
            logger.debug("nobody subscribes to %s, which only listeners here take", target)
            return
        logger.debug("routed %s to broker target %s", event_type, target)
        if self._dev_events is not None:
            self._dev_events.sent(event, target)

    def ensure_bootstrapped(self, event_type: type | None = None) -> None:
        """Run bootstrap if not yet done. Safe to call repeatedly.

        ``event_type`` is the type being published, when a publish starts
        modulith: the package defining it helps package detection.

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
        thread = threading.get_ident()
        if self._bootstrapping_thread == thread:
            raise ConfigurationError(
                "modulith bootstrap re-entered from within bootstrap "
                "itself (publish()/ensure_bootstrapped() called from "
                "module import code or a plugin hook). Defer runtime use "
                "until after startup."
            )
        # Slow path: take the lock and re-check (double-checked locking). A
        # caller inside a module import must not wait for a bootstrap that
        # itself waits for that import, so it looks for that while it waits.
        importing = _importing_module_names()
        while not self._bootstrap_lock.acquire(timeout=0.1 if importing else -1):
            if _waits_for_import_in(self._bootstrapping_thread, thread):
                raise ConfigurationError(
                    f"publish() or bootstrap() was called while {importing[0]!r} was being "
                    "imported, and modulith, starting in another thread, is waiting for "
                    "that import. Import time is for registering listeners; publish after "
                    "startup."
                )
        try:
            # mypy's flow analysis can't see that another thread may have
            # set _bootstrapped between the fast-path check and acquiring
            # the lock, so it flags the inner return as unreachable. The
            # branch is the entire reason DCL exists — keep it.
            if self._bootstrapped:
                return  # type: ignore[unreachable]
            self._bootstrapping_thread = thread
            self._first_event_type = event_type
            try:
                self._bootstrap()
            except BaseException:
                # Includes registrations made while the plugin manager loaded,
                # before the provisional broker registry even existed.
                with self._lock:
                    self._rollback_registrations()
                raise
            finally:
                self._bootstrapping_thread = None
                self._configuration_read = False
        finally:
            self._bootstrap_lock.release()

    # ----- Bootstrap --------------------------------------------------------

    def explicit_settings(self) -> dict[str, Any]:
        """The settings made so far in pyproject.toml, the environment and ``configure()``.

        Raises ConfigurationError for a wrong key or value, but not for a missing
        outbox in production: the application package may still configure one.
        """
        with self._lock:
            overrides = dict(self._config_overrides)
        settings, origins = _merge_sources(overrides)
        _validate({**settings, "production": False}, origins)
        return settings

    def _for_application(self, origin: _Import, package: str) -> bool:
        """An app keeps its own modules. Modules outside every app are shared."""
        name = origin.module.__name__
        if f"{name}.".startswith(f"{package}.") or f"{package}.".startswith(f"{name}."):
            return True
        return not any(
            f"{name}.".startswith(f"{other}.") or f"{other}.".startswith(f"{name}.")
            for other in self._applications
        )

    def _resume_imports(self, active: Callable[[_Import], bool]) -> None:
        """Replay cached imports once their initiating plugin or hook participates."""
        if self._deferred_imports:
            remaining = []
            for call in self._deferred_imports:
                if active(call.origin):
                    call.repeat()
                else:
                    remaining.append(call)
            self._deferred_imports = remaining

    def import_application_package(self, package: str) -> None:
        """Import ``package``, so a ``configure()`` call in its ``__init__.py`` counts.

        What this process configured before wins over what the package configures.
        Does nothing with ``auto_discover`` off, and leaves a package that cannot be
        found for discovery to report.
        """
        with self._lock:
            self._applications.add(package)
            if self._application is not None:
                self._rollback_registrations(restarting=True)
            self._application = package
        discover = self.explicit_settings().get("auto_discover", True)
        if self._deferred_imports:
            self._deferred_imports = [
                call
                for call in self._deferred_imports
                if self._for_application(call.origin, package)
            ]
            self._resume_imports(
                lambda origin: (
                    origin.hook is None
                    and origin.entry_point is None
                    and (discover or origin.application is None)
                )
            )
        if not discover:
            return
        if find_module_spec(package) is None:
            return
        from .builtin.discovery import import_application_package

        with self._lock:
            self._importing_package = (threading.get_ident(), package)
        try:
            import_application_package(package)
        except BaseException:
            with self._lock:
                # CLI inspection can import a package without running bootstrap.
                if self._bootstrapping_thread is None:
                    self._rollback_registrations()
            raise
        finally:
            with self._lock:
                self._importing_package = None
        with self._lock:
            defaults: dict[str, Any] = {}
            for setting in self._package_settings.values():
                if setting is not None:
                    origin, values = setting
                    if origin.is_current and self._for_application(origin, package):
                        defaults.update(values)
            disabled = defaults.pop("disable_plugins", None)
            if disabled is not None and not self._disable_plugins_configured:
                self._disabled_plugins = disabled
            self._applied_defaults.update(defaults.keys() - self._config_overrides.keys())
            self._config_overrides = defaults | self._config_overrides

    def _bootstrap(self) -> None:
        """One-time initialization. Runs under ``_bootstrap_lock``.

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
        # 1. Find the application package, detecting it if it wasn't configured,
        # and import it: its __init__ may call configure().
        package = self.explicit_settings().get("package")
        detected = package is None
        if package is None:
            package = self._detect_application_package()
        self.import_application_package(package)

        # 2. Resolve configuration from all sources.
        with self._lock:
            self._configuration_read = True
            overrides = dict(self._config_overrides)
            disabled_plugins = list(self._disabled_plugins)
        config = load_configuration(**overrides)
        if config.package is None:
            config = replace(config, package=package)

        # 3. Create the plugin manager (loads built-ins + entry points, plus
        # any programmatically-injected extras such as the test spy), skipping
        # anything named in configure(disable_plugins=[...]) — the documented
        # escape hatch for e.g. the observe-shield or replacing a built-in.
        # ``observability`` False also skips the tracing plugin; True demands
        # OpenTelemetry be importable, None auto-detects (a silent no-op when
        # it is absent).
        if config.observability is False:
            disabled_plugins.append("modulith.builtin.observability")
        elif config.observability is True:
            from .builtin import observability

            if not observability._OTEL_AVAILABLE:
                raise ConfigurationError(
                    "observability = true needs OpenTelemetry, which is not installed. "
                    "Install it with: pip install 'modupy[otel]'"
                )
        dev_events: ModuleType | None = None
        if os.environ.get("MODULITH_DEV_EVENTS") and not config.production:
            from . import _dev_events as _dev_events_mod

            _dev_events_mod.activate()
            dev_events = _dev_events_mod
        plugin_manager = create_plugin_manager(
            extra_plugins=[*self._extra_plugins, *([dev_events] if dev_events else [])],
            disable=disabled_plugins,
        )
        plugin_manager.bootstrap_scope = self._track_hook
        self._resume_imports(
            lambda origin: (
                origin.entry_point is not None and plugin_manager.has_plugin(origin.entry_point)
            )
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
        with self._lock:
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
            flushed = self._flush_pending_listeners(event_bus, 0)

            # 6.5. Verify manifests against observed reality. Iterates the LOCAL
            # bus: until the commit point every registration queues instead, so
            # none can mutate the handler dict mid-iteration.
            if config.verify_manifests:
                from . import manifest as _manifest_module

                manifests = _manifest_module.all_manifests()
                if manifests:
                    registered = self.manifest_listeners(event_bus)
                    all_errors: list[str] = []
                    for pkg, m in manifests.items():
                        errors = _manifest_module.verify_manifest(m, registered.get(pkg, ()))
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
            # skip the block entirely: they report findings themselves.
            if config.strict_boundaries and not _inspection_bootstrap.get():
                from .builtin import verifier

                def listed(found: list[Violation]) -> str:
                    return "\n  - ".join(
                        f"[{v.severity.value.upper()}] {v.module}: {v.rule}: {v.message}"
                        + (f" ({v.location})" if v.location else "")
                        for v in found
                    )

                found = verifier.collect_violations(modules, plugin_manager)
                violations = [v for v in found if verifier.refuses_start(v)]
                advisory = [v for v in found if not verifier.refuses_start(v)]
                if advisory:
                    logger.warning(
                        "boundary violations that do not stop the app from starting:\n  - %s",
                        listed(advisory),
                    )
                if violations:
                    details = listed(violations)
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
                _after_module_load(plugin_manager, module)

            # 6.7. Drain whatever queued AFTER the step-6 flush: a hookimpl for
            # modulith_verify_module (6.55) or modulith_after_module_load (6.6)
            # may register a listener, whose event type the outbox bound below
            # must admit. Only the tail is drained: the bus appends without
            # dedupe, so re-flushing the whole list would double-register step
            # 6's listeners.
            flushed = self._flush_pending_listeners(event_bus, flushed)

            # 6.75. Refuse a detected package that only the event being
            # published led to and that has no listener: a package of shared
            # event classes, while the modules are elsewhere.
            if (
                detected
                and config.auto_discover
                and config.topology == "single"
                and self._first_event_type is not None
                and not event_bus.listeners_for(self._first_event_type)
                and not self._has_registered_listeners(package)
                and rests_on_the_event(package)
            ):
                raise package_not_detected(
                    f": nothing but the event being published points at {package!r}, "
                    "and no @listener was found there"
                )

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
            with self._lock:
                self._config = None
            self._close_provisional_brokers(broker_registry)
            raise

        # 7. Commit point — install all state on self. Nothing above mutated
        # the runtime, so an exception in steps 1-6.8 left it pristine.
        # Under the lock, with one last drain, so another thread's registration
        # lands on this bus whether it comes before or after.
        with self._lock:
            self._flush_pending_listeners(event_bus, flushed)
            self._queued_listener_modules.clear()
            self._plugin_manager = plugin_manager
            plugin_manager.bootstrap_scope = None
            self._dev_events = dev_events
            self._event_bus = event_bus
            self._broker_registry = broker_registry
            self._consumer_registry = consumer_registry
            self._modules = modules
            self._pending_listeners.clear()
            self._package_registrations.clear()
            self._hook_registrations.clear()
            self._retry_hooks.clear()
            self._called_hooks.clear()
            self._package_settings.clear()
            self._applied_defaults.clear()
            self._deferred_imports.clear()

        # 7.5. Friendly startup banner so users see what's active.
        self._log_banner()
        if (
            detected
            and config.auto_discover
            and config.topology == "single"
            and not event_bus.registered_event_types()
        ):
            logger.warning(
                "no @listener was found in %r, the application package modupy detected, so "
                "every event reaches nobody. If your modules are in another package, name it in "
                'pyproject.toml: [tool.modulith] package = "myapp"',
                config.package,
            )

        # 8. Mark complete. Future calls take the fast path.
        self._bootstrapped = True

    def _detect_application_package(self) -> str:
        """Detect the package, given the modules that queued a listener or define the event."""
        with self._lock:
            seen = [importing[0] for importing in self._queued_listener_modules.values()]
        if self._first_event_type is not None:
            seen.append(self._first_event_type.__module__)
        return detect_application_package(seen)

    def _has_registered_listeners(self, package: str) -> bool:
        """Whether a module of ``package`` registered a listener that is still queued."""
        with self._lock:
            return any(
                f"{importing[0]}.".startswith(f"{package}.")
                for importing in self._queued_listener_modules.values()
            )

    @contextlib.contextmanager
    def _track_hook(self, hook: BootstrapHook) -> Iterator[None]:
        previous = self._current_hook
        self._current_hook = hook
        self._called_hooks.add(hook)
        try:
            self._resume_imports(lambda origin: origin.hook == hook)
            yield
        finally:
            self._current_hook = previous

    def _restore_guarded_hooks(self) -> list[_HookRegistration]:
        """Append unrepeatable occurrences after the current run, even on early failure."""
        ambiguous: list[_HookRegistration] = []
        if not self._retry_hooks:
            return ambiguous
        current: dict[_HookRegistration, list[Callable[..., Any]]] = {}
        for index, key in self._hook_registrations.items():
            current.setdefault(key, []).append(self._pending_listeners[index][1])
        for key in list(self._retry_hooks):
            if key.application != self._application or key.invocation not in self._called_hooks:
                continue
            guarded = _guarded_handlers(self._retry_hooks[key], current.get(key, []))
            if guarded is None:
                ambiguous.append(key)
                continue
            del self._retry_hooks[key]
            for handler in guarded:
                self._hook_registrations[len(self._pending_listeners)] = key
                self._pending_listeners.append((key.event_type, handler))
        return ambiguous

    def _flush_pending_listeners(self, event_bus: InMemoryEventBus, flushed: int) -> int:
        """Register the listeners queued after the first ``flushed`` on ``event_bus``.

        Returns the new count. The queue itself is kept: a bootstrap that fails
        later needs it whole for the retry.
        """
        with self._lock:
            # Hooks that guard installation did not register again. Restore
            # their remaining entries in time for verification or outbox binding.
            if ambiguous := self._restore_guarded_hooks():
                key = ambiguous[0]
                raise ConfigurationError(
                    f"Ambiguous listener replay for {key.event_type.__qualname__} in "
                    f"{key.invocation.plugin!r} hook {key.invocation.hook}. "
                    "Register guarded listeners at separate call sites or reuse the "
                    "same callbacks on retry."
                )
            for index, (event_type, handler) in enumerate(
                self._pending_listeners[flushed:], flushed
            ):
                if importing := self._queued_listener_modules.get(index):
                    owner = self._owning_module_package(importing)
                    if owner is not None:
                        self._listener_owners[handler] = owner
                self._register_on(event_bus, event_type, handler)
            return len(self._pending_listeners)

    def _rollback_registrations(self, *, restarting: bool = False) -> None:
        """Keep the failed application's cached imports and guarded hooks for its retry.

        Python removes a module whose import raised, so the retry imports it
        again and registers its listeners a second time. Handlers from modules
        that stay imported are kept: their cached imports never register them
        again. The module that registered a handler is not always the one that
        defines it: ``listener(Service().method)`` names the class's file.
        Dropped handlers also lose their ownership entries and import-time
        calls, which would otherwise pin the dead module's namespace.
        """
        for name in self._applied_defaults:
            self._config_overrides.pop(name, None)
        self._applied_defaults.clear()
        if not self._disable_plugins_configured:
            self._disabled_plugins = []
        for position, setting in self._package_settings.items():
            if setting is not None and not setting[0].is_current:
                self._package_settings[position] = None
        # An incomplete hook must not replace its original registrations with
        # an ambiguous subset or mask the exception that aborted this attempt.
        ambiguous = self._restore_guarded_hooks()
        self._called_hooks.clear()
        self._deferred_imports.clear()
        for call in self._import_time_calls:
            if call.undo is not None and (restarting or not call.is_current):
                call.undo()
            if restarting and call.is_current and not call.is_setting:
                self._deferred_imports.append(call)
        self._import_time_calls = [c for c in self._import_time_calls if c.is_current]
        kept: list[tuple[type, Callable[..., Any]]] = []
        retained_origins: dict[int, tuple[str, ...]] = {}
        retained_modules: dict[int, _Import] = {}
        dropped: set[Callable[..., Any]] = set()
        for index, (event_type, handler) in enumerate(self._pending_listeners):
            importing = self._queued_listener_modules.get(index)
            origin = self._package_registrations.get(index)
            if key := self._hook_registrations.get(index):
                if key not in ambiguous:
                    self._retry_hooks.setdefault(key, []).append(handler)
            elif (origin is not None and (restarting or not origin.is_current)) or (
                importing is not None and importing[0] not in sys.modules
            ):
                dropped.add(handler)
            else:
                if origin is not None:
                    retained_modules[len(kept)] = origin
                if importing:
                    retained_origins[len(kept)] = importing
                    self._listener_sources[handler] = importing[0]
                kept.append((event_type, handler))
        for handler in dropped.difference(handler for _, handler in kept):
            self._listener_owners.pop(handler, None)
            self._listener_sources.pop(handler, None)
            self._manifest_imports.discard(handler)
        self._queued_listener_modules = retained_origins
        self._package_registrations = retained_modules
        self._pending_listeners[:] = kept
        self._hook_registrations.clear()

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
        """Log active configuration so users see what modulith is doing.

        Unless the command that started this process has: ``modulith dev`` leaves
        its banner in ``MODULITH_DEV_BANNER``, and the supervisor's command
        printed one for all its workers. A different one is still logged.
        """
        banner = self._banner()
        shown = _is_supervised_worker() or (
            os.environ.get("MODULITH_DEV_BANNER") == "\n".join(text for _, text in banner)
        )
        for level, text in banner:
            logger.log(logging.DEBUG if shown else level, "%s", text)

    def _banner(self) -> list[tuple[int, str]]:
        """The start-up lines, each with its level."""
        cfg = self._config
        assert cfg is not None  # we just set it
        names = ", ".join(m.name for m in self._modules)
        lines = [
            (
                logging.INFO,
                f"discovered {len(self._modules)} module(s): {names}"
                if names
                else f"no modules discovered under {cfg.package!r}",
            ),
            (
                logging.INFO,
                f"package={cfg.package}, outbox={cfg.outbox}, broker={cfg.broker}, "
                f"topology={cfg.topology}",
            ),
        ]
        registry = self._broker_registry
        if registry is not None and self.missing_broker_adapter() is not None:
            # A cross-process topology whose configured scheme has no adapter
            # is almost certainly a typo or a missing plugin. Publishing a
            # cross-process event in this state raises ConfigurationError
            # (see _maybe_route_to_broker); warn at startup too so the
            # mismatch is visible before the first publish. Not fatal here:
            # embedders and tests legitimately register brokers after
            # bootstrap via runtime.broker_registry. ``modulith run`` and
            # ``dev`` do refuse it, before they start a worker (_inspect.py).
            lines.append(
                (
                    logging.WARNING,
                    f"topology={cfg.topology!r} but no broker adapter is registered for the "
                    f"configured scheme {cfg.broker!r} (registered: "
                    f"{registry.schemes() or 'none'}) — cross-process publishes will fail "
                    f"until one is registered. {broker_name_advice(cfg.broker)}",
                )
            )
        if cfg.outbox_url and cfg.outbox == "memory" and not cfg.is_explicit("outbox"):
            lines.append(
                (
                    logging.WARNING,
                    "outbox_url is set but outbox is not, so the URL is unused: events are "
                    "delivered in memory and none are saved. Set [tool.modulith].outbox = "
                    "'postgres' (or MODULITH_OUTBOX=postgres) to turn the outbox on, or "
                    "outbox = 'memory' to keep it off without this warning.",
                )
            )
        elif cfg.outbox == "memory" and not cfg.production:
            lines.append(
                (
                    logging.INFO,
                    "outbox disabled: an event published just before a crash is lost. To store "
                    "events, set outbox = 'postgres' and outbox_url, run `modulith migrate` and "
                    'wire the session as the README\'s "Never lose an event" shows',
                )
            )
        return lines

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
            f"(registered: {registry.schemes() or 'none'}). {broker_name_advice(cfg.broker)}"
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

        The outbox stops retrying and drains the active store's after-commit
        tasks (when it exposes ``wait_for_dispatch()``) under one shutdown
        deadline. Brokers close last, after any fan-out those listeners route.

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
            self._owned_outbox = self._outbox_serializer = None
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

    def _reset_for_testing(self) -> list[ImportTimeCall]:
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

        Waits for a bootstrap still running in another thread, which would
        otherwise install its state on the runtime this resets.

        Returns what the imported modules had set up, for
        ``repeat_import_time_calls``: they stay imported, so nothing else sets
        it up again.
        """
        with self._bootstrap_lock:
            calls, self._import_time_calls = self._import_time_calls, []
            self._reset()
            return calls

    def _reset(self) -> None:
        self._teardown_test_resources()
        self._bootstrapped = False
        self._config_overrides = {}
        self._package_settings.clear()
        self._applied_defaults.clear()
        self._application = None
        self._applications.clear()
        self._deferred_imports.clear()
        self._disable_plugins_configured = False
        self._package_registrations.clear()
        self._hook_registrations.clear()
        self._retry_hooks.clear()
        self._called_hooks.clear()
        self._config = None
        self._plugin_manager = None
        if self._dev_events is not None:
            self._dev_events.deactivate()
        self._dev_events = None
        self._event_bus = None
        self._broker_registry = None
        self._consumer_registry = None
        self._modules = []
        self._pending_listeners = []
        self._listener_owners = {}
        self._listener_sources = {}
        self._manifest_imports = set()
        self._queued_listener_modules = {}
        self._hosted_module = None
        self._cohosted_modules = ()
        self._remote_event_types = None
        self._consumer_built = False
        self._warned_missing_outbox_store = False
        self._warned_no_event = set()
        self._warned_unsaved = set()
        self._warned_unroutable = set()
        if self._owned_outbox is not None:
            from .adapters import postgres_outbox

            postgres_outbox._reset_for_testing()
            self._owned_outbox = self._outbox_serializer = None
        self._extra_plugins = []
        self._pool_outbox = True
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
