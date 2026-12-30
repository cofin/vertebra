"""Native Vertebra SQLSpecPlugin implementing InitPlugin and CLIPlugin without Litestar."""

import inspect
import logging
import sys
from collections.abc import Callable, Iterable, Mapping, MutableMapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast

import msgspec

from vertebra.di import Dependency, DependencyKey, DIContext, DIRegistry, Provider
from vertebra.framework.plugins import CLIPlugin, InitPlugin
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils._weak_cache import WeakIdentityCache

try:
    from sqlspec import SQLSpec
    from sqlspec.config import (
        AsyncDatabaseConfig,
        NoPoolAsyncConfig,
        NoPoolSyncConfig,
        SyncDatabaseConfig,
    )
    from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError
    from sqlspec.utils.config_tools import (
        normalize_extension_status_codes,
        resolve_extension_commit_mode,
    )
    from sqlspec.utils.routing import (
        DEFAULT_BIND_KEY,
        RoutingContext,
        RoutingContextPayload,
        RoutingEntry,
        apply_request_routing_hints,
        sign_primary_pin,
        validate_routing_middleware_settings,
    )
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    from types import TracebackType

    from vertebra._vertebra import Request, Response
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.middleware.pipeline import NextHandler

__all__ = ("SQLSpecPlugin",)

type SQLSpecConfigInput = (
    SyncDatabaseConfig[Any, Any, Any]
    | AsyncDatabaseConfig[Any, Any, Any]
    | NoPoolSyncConfig[Any, Any]
    | NoPoolAsyncConfig[Any, Any]
)
type CommitMode = Literal["manual", "autocommit", "autocommit_include_redirect"]
type _ExcInfo = tuple[type[BaseException] | None, BaseException | None, TracebackType | None]

logger = logging.getLogger(__name__)

_CONFIG_TYPES = (
    SyncDatabaseConfig,
    AsyncDatabaseConfig,
    NoPoolSyncConfig,
    NoPoolAsyncConfig,
)
_VALID_COMMIT_MODES: frozenset[str] = frozenset(("manual", "autocommit", "autocommit_include_redirect"))
_VALID_ROUTING_MODES: frozenset[str] = frozenset(("primary", "auto"))
_DEFAULT_BIND_KEYS: frozenset[str | None] = frozenset((None, "", "default", "primary"))
_EMPTY_EXC_INFO: _ExcInfo = (None, None, None)
_DEPENDENCY_KEY_FIELDS: tuple[str, ...] = (
    "session_key",
    "connection_key",
    "pool_key",
    "replica_session_key",
    "replica_connection_key",
    "replica_pool_key",
    "routing_session_key",
)


class _ConfigBinding(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized per-config dependency keys, transaction policy, and lifecycle flags."""

    config: Any
    is_async: bool
    supports_pooling: bool
    supports_transactions: bool
    driver_type: type[Any] | None
    connection_type: type[Any] | None
    session_key: str
    connection_key: str
    pool_key: str
    replica_session_key: str
    replica_connection_key: str
    replica_pool_key: str
    routing_session_key: str | None
    default_routing_mode: Literal["primary", "auto"]
    enable_routing_middleware: bool
    routing_header: str | None
    primary_pin_cookie: str | None
    primary_pin_secret: bytes | None
    uses_request_routing: bool
    commit_mode: CommitMode
    extra_commit_statuses: frozenset[int]
    extra_rollback_statuses: frozenset[int]
    disable_di: bool
    manage_lifespan: bool

    def should_commit(self, status_code: int) -> bool:
        """Return whether a response with ``status_code`` should commit the active session."""
        if not self.supports_transactions or self.commit_mode == "manual":
            return False
        if status_code in self.extra_rollback_statuses:
            return False
        if status_code in self.extra_commit_statuses:
            return True
        if self.commit_mode == "autocommit_include_redirect":
            return 200 <= status_code < 400
        return 200 <= status_code < 300


_SESSION_TX_ASYNC_CACHE: WeakIdentityCache[str, tuple[bool, bool]] = WeakIdentityCache()


def _session_tx_async_flags(
    session: Any,
    commit_fn: Callable[..., Any] | None,
    rollback_fn: Callable[..., Any] | None,
) -> tuple[bool, bool]:
    """Return cached ``(commit_is_async, rollback_is_async)`` flags per session class."""
    session_cls = type(session)
    inst_dict = getattr(session, "__dict__", None)
    if (
        (inst_dict and ("commit" in inst_dict or "rollback" in inst_dict))
        or getattr(session_cls, "__getattr__", None) is not None
        or getattr(session_cls, "__getattribute__", None) is not object.__getattribute__
    ):
        return (
            inspect.iscoroutinefunction(commit_fn) if commit_fn is not None else False,
            inspect.iscoroutinefunction(rollback_fn) if rollback_fn is not None else False,
        )
    cached = _SESSION_TX_ASYNC_CACHE.get(session_cls, "")
    if cached is not None:
        return cached
    flags = (
        inspect.iscoroutinefunction(commit_fn) if commit_fn is not None else False,
        inspect.iscoroutinefunction(rollback_fn) if rollback_fn is not None else False,
    )
    _SESSION_TX_ASYNC_CACHE.set(session_cls, "", flags)
    return flags


class _ActiveSessionHandle:
    """Bind transaction and context-manager methods once at session checkout."""

    __slots__ = (
        "binding",
        "commit_fn",
        "commit_is_async",
        "exit_fn",
        "rollback_fn",
        "rollback_is_async",
        "transactional",
    )

    def __init__(
        self,
        binding: _ConfigBinding,
        session: Any,
        exit_fn: Callable[..., Any],
        transactional: bool,
    ) -> None:
        self.binding = binding
        self.transactional = transactional
        self.exit_fn = exit_fn
        commit_fn = getattr(session, "commit", None) if transactional else None
        rollback_fn = getattr(session, "rollback", None) if transactional else None
        self.commit_fn = commit_fn
        self.rollback_fn = rollback_fn
        if binding.is_async and transactional:
            self.commit_is_async, self.rollback_is_async = _session_tx_async_flags(session, commit_fn, rollback_fn)
        else:
            self.commit_is_async = False
            self.rollback_is_async = False

    def close(self, scope: DIContext, exc: BaseException | None) -> None:
        """Apply the request outcome and always release the session."""
        exit_exc = _EMPTY_EXC_INFO if exc is None else (type(exc), exc, exc.__traceback__)
        commit = exc is None and self._should_commit(scope.response_status)
        try:
            action = self.commit_fn if commit else self.rollback_fn
            if action is not None:
                action()
        except BaseException:
            if exc is None:
                exit_exc = sys.exc_info()
            if commit and self.rollback_fn is not None:
                try:
                    self.rollback_fn()
                except Exception:
                    logger.warning("SQLSpec session rollback failed after commit error", exc_info=True)
            raise
        finally:
            self.exit_fn(*exit_exc)

    async def aclose(self, scope: DIContext, exc: BaseException | None) -> None:
        """Apply the request outcome and await session cleanup."""
        exit_exc = _EMPTY_EXC_INFO if exc is None else (type(exc), exc, exc.__traceback__)
        commit = exc is None and self._should_commit(scope.response_status)
        try:
            if commit:
                action = self.commit_fn
                action_is_async = self.commit_is_async
            else:
                action = self.rollback_fn
                action_is_async = self.rollback_is_async
            if action is not None:
                if action_is_async:
                    await action()
                else:
                    outcome = action()
                    if outcome is not None and inspect.isawaitable(outcome):
                        await outcome
        except BaseException:
            if exc is None:
                exit_exc = sys.exc_info()
            if commit and self.rollback_fn is not None:
                try:
                    if self.rollback_is_async:
                        await self.rollback_fn()
                    else:
                        rb_outcome = self.rollback_fn()
                        if rb_outcome is not None and inspect.isawaitable(rb_outcome):
                            await rb_outcome
                except Exception:
                    logger.warning("SQLSpec session rollback failed after commit error", exc_info=True)
            raise
        finally:
            await self.exit_fn(*exit_exc)

    def _should_commit(self, status: int | None) -> bool:
        """Standalone scopes have no HTTP status and commit on clean exit unless manual."""
        if not self.transactional:
            return False
        if status is None:
            return self.binding.commit_mode != "manual"
        return self.binding.should_commit(status)


class _SQLSpecRoutingMiddleware:
    """Bind request-scoped SQLSpec routing context and emit primary-pin cookies after writes."""

    __slots__ = ("_routing_bindings",)

    def __init__(self, routing_bindings: tuple[_ConfigBinding, ...]) -> None:
        """Initialize middleware for bindings requiring request-scoped read/write routing."""
        self._routing_bindings: tuple[_ConfigBinding, ...] = routing_bindings

    async def __call__(self, request: "Request", call_next: "NextHandler") -> "Response":
        """Populate ``RoutingContext`` from defaults, headers, and cookies, then persist write pins."""
        payload = RoutingContext.current() or RoutingContextPayload()
        cookie_header: str | None = None
        cookie_loaded = False
        for binding in self._routing_bindings:
            bind_key = getattr(binding.config, "bind_key", None)
            key = bind_key or DEFAULT_BIND_KEY
            if binding.default_routing_mode == "primary" and payload.entries.get(key) is None:
                payload = payload.with_entry(bind_key, RoutingEntry("primary"))
            routing_header_value = (
                request.headers.get(binding.routing_header) if binding.routing_header is not None else None
            )
            if binding.primary_pin_cookie is not None and not cookie_loaded:
                cookie_parts = request.headers.get_all("cookie")
                cookie_header = "; ".join(cookie_parts) if cookie_parts else None
                cookie_loaded = True
            payload = apply_request_routing_hints(
                payload,
                bind_key=bind_key,
                routing_header_value=routing_header_value,
                cookie_header=cookie_header if binding.primary_pin_cookie is not None else None,
                primary_pin_cookie=binding.primary_pin_cookie,
                primary_pin_secret=binding.primary_pin_secret,
            )

        before_entries: dict[str, RoutingEntry | None] = {}
        for binding in self._routing_bindings:
            if binding.primary_pin_cookie is not None:
                key = getattr(binding.config, "bind_key", None) or DEFAULT_BIND_KEY
                before_entries[key] = payload.entries.get(key)

        async with RoutingContext.scope(payload):
            response = await call_next(request)
            current_payload = RoutingContext.current()
            for binding in self._routing_bindings:
                if binding.primary_pin_cookie is None:
                    continue
                bind_key = getattr(binding.config, "bind_key", None)
                key = bind_key or DEFAULT_BIND_KEY
                after_entry = current_payload.entries.get(key) if current_payload is not None else None
                if after_entry is not None and after_entry.pinned_by_write and after_entry is not before_entries[key]:
                    cookie_value = (
                        sign_primary_pin(
                            binding.primary_pin_secret,
                            bind_key=bind_key,
                            causal_token=after_entry.causal_token,
                        )
                        if binding.primary_pin_secret is not None
                        else (after_entry.causal_token or "1")
                    )
                    response.append_header(
                        "set-cookie",
                        f"{binding.primary_pin_cookie}={cookie_value}; Path=/; HttpOnly; SameSite=Lax",
                    )
            return response


class SQLSpecPlugin(InitPlugin, CLIPlugin):
    """Native Vertebra plugin wiring SQLSpec pools, DI v3 providers, transactions, and CLI.

    Sessions close in reverse checkout order when the request scope exits.
    Commit policies use the handler's response status before middleware and
    response hooks run. Guard or handler exceptions trigger rollback even if
    an exception handler later returns a success response.
    """

    __slots__ = (
        "_app",
        "_app_state_fallback",
        "_bindings",
        "_configs",
        "_session_dependency_keys",
        "_sqlspec",
    )

    def __init__(
        self,
        config: SQLSpecConfigInput | SQLSpec | Sequence[SQLSpecConfigInput],
        *,
        loader: Any = None,
        observability_config: Any = None,
    ) -> None:
        """Initialize the native SQLSpec plugin from a SQLSpec container, config, or sequence of configs."""
        sqlspec_container: SQLSpec | None = None
        raw_input: object = config
        if isinstance(raw_input, SQLSpec):
            raw_configs: tuple[object, ...] = tuple(raw_input.configs.values())
            sqlspec_container = raw_input
        elif isinstance(raw_input, Sequence) and not isinstance(raw_input, (str, bytes, bytearray)):
            raw_configs = tuple(raw_input)
        else:
            raw_configs = (raw_input,)

        if not raw_configs:
            msg = "SQLSpecPlugin requires at least one database configuration instance"
            raise ImproperConfigurationError(msg)

        validated: list[SQLSpecConfigInput] = []
        for item in raw_configs:
            if not isinstance(item, _CONFIG_TYPES):
                msg = (
                    "Expected SyncDatabaseConfig, AsyncDatabaseConfig, NoPoolSyncConfig, "
                    f"or NoPoolAsyncConfig, got {type(item).__name__!r}"
                )
                raise ImproperConfigurationError(msg)
            validated.append(item)

        bindings = tuple(_resolve_binding(cfg) for cfg in validated)
        _validate_multi_config(bindings)

        if sqlspec_container is None:
            sqlspec_container = SQLSpec(loader=loader, observability_config=observability_config)
            for cfg in validated:
                sqlspec_container.add_config(cast("Any", cfg))

        self._configs: tuple[SQLSpecConfigInput, ...] = tuple(validated)
        self._bindings: tuple[_ConfigBinding, ...] = bindings
        self._sqlspec: SQLSpec = sqlspec_container
        self._session_dependency_keys: frozenset[DependencyKey] = frozenset()
        self._app: Vertebra | None = None
        self._app_state_fallback: MutableMapping[str, Any] = {}

    @property
    def config(self) -> tuple[SQLSpecConfigInput, ...]:
        """Tuple of configured SQLSpec database configuration instances."""
        return self._configs

    @property
    def sqlspec(self) -> SQLSpec:
        """Underlying ``SQLSpec`` registry managing all configured databases."""
        return self._sqlspec

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register pools and providers whose sessions belong to the request scope."""
        self._app_state_fallback = app_config.state
        app_config.state["sqlspec"] = self._sqlspec
        app_config.state["sqlspec_plugin"] = self
        if self._bind_app not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._bind_app)

        app_config.dependencies.setdefault("sqlspec", _make_sqlspec_provider(self._sqlspec))
        app_config.dependencies.setdefault(SQLSpec, _make_type_alias("sqlspec", SQLSpec, scope="app"))

        app_config.on_startup.append(self._startup)
        app_config.on_shutdown.append(self._shutdown)

        driver_owners = _type_key_owners(self._bindings, "driver_type")
        connection_owners = _type_key_owners(self._bindings, "connection_type")

        keys: set[DependencyKey] = set()

        def register(key: DependencyKey, provider: Provider) -> None:
            if app_config.dependencies.setdefault(key, provider) is provider:
                keys.add(key)

        for idx, binding in enumerate(self._bindings):
            if binding.disable_di:
                continue
            app_config.dependencies.setdefault(binding.pool_key, _make_pool_provider(binding, self._resolve_state))
            app_config.dependencies.setdefault(
                binding.replica_pool_key,
                _make_replica_pool_provider(binding, self._resolve_state),
            )
            register(
                binding.session_key,
                _make_session_provider(
                    binding,
                    key=binding.session_key,
                    open_session=binding.config.provide_session,
                    transactional=binding.supports_transactions,
                    return_type=binding.driver_type,
                ),
            )
            driver_type = binding.driver_type
            if driver_type is not None and driver_owners.get(driver_type) == idx:
                register(driver_type, _make_type_alias(binding.session_key, driver_type, scope="request"))

            register(
                binding.connection_key,
                _make_connection_provider(
                    binding,
                    session_key=binding.session_key,
                    connection_key=binding.connection_key,
                ),
            )
            connection_type = binding.connection_type
            if connection_type is not None and connection_owners.get(connection_type) == idx:
                register(connection_type, _make_type_alias(binding.connection_key, connection_type, scope="request"))

            register(
                binding.replica_session_key,
                _make_session_provider(
                    binding,
                    key=binding.replica_session_key,
                    open_session=binding.config.provide_replica_session,
                    transactional=False,
                    return_type=binding.driver_type,
                ),
            )
            register(
                binding.replica_connection_key,
                _make_connection_provider(
                    binding,
                    session_key=binding.replica_session_key,
                    connection_key=binding.replica_connection_key,
                ),
            )
            if binding.routing_session_key is not None:
                register(
                    binding.routing_session_key,
                    _make_session_provider(
                        binding,
                        key=binding.routing_session_key,
                        open_session=binding.config.provide_routing_session,
                        transactional=binding.supports_transactions,
                        return_type=None,
                    ),
                )
        routing_bindings = tuple(binding for binding in self._bindings if binding.uses_request_routing)
        if routing_bindings:
            app_config.middleware.append(_SQLSpecRoutingMiddleware(routing_bindings))
        self._session_dependency_keys = frozenset(keys)
        return app_config

    def route_requires_session_teardown(
        self,
        registry: DIRegistry | None,
        direct_keys: Iterable[DependencyKey],
        *,
        has_di_context: bool = False,
    ) -> bool:
        """Check at startup whether a route can acquire a session directly or through DI."""
        if has_di_context:
            return True
        if registry is None:
            return False
        plans = registry.plans
        pending = list(direct_keys)
        visited: set[DependencyKey] = set()
        while pending:
            key = pending.pop()
            if key in visited:
                continue
            visited.add(key)
            plan = plans.get(key)
            if plan is None:
                continue
            if key in self._session_dependency_keys or plan.is_subgraph_context_aware:
                return True
            pending.extend(dep_key for _, dep_key in plan.dep_params)
        return False

    def _bind_app(self, app: "Vertebra") -> None:
        """Retain the live ``Vertebra`` instance once application initialization completes."""
        self._app = app

    def _resolve_state(self) -> MutableMapping[str, Any]:
        """Return the live application state mapping."""
        if self._app is not None:
            return self._app.state
        return self._app_state_fallback

    async def _startup(self) -> None:
        """Create managed database pools and attach non-null handles to ``app.state``.

        If a subsequent ``create_pool()`` call fails, already-created pools are closed in reverse
        order with close errors isolated and their ``app.state`` keys removed before re-raising.
        """
        state = self._resolve_state()
        created: list[_ConfigBinding] = []
        try:
            for binding in self._bindings:
                if not (binding.manage_lifespan and binding.supports_pooling):
                    continue
                pool = binding.config.create_pool()
                if inspect.isawaitable(pool):
                    pool = await pool
                if pool is not None:
                    state[binding.pool_key] = pool
                if getattr(binding.config, "has_replicas", False):
                    replica_groups = getattr(binding.config, "replica_groups", None)
                    if replica_groups:
                        state[binding.replica_pool_key] = (
                            replica_groups.get("default", replica_groups)
                            if isinstance(replica_groups, Mapping)
                            else replica_groups
                        )
                created.append(binding)
        except BaseException:
            for prev_binding in reversed(created):
                state.pop(prev_binding.pool_key, None)
                state.pop(prev_binding.replica_pool_key, None)
                try:
                    result = prev_binding.config.close_pool()
                    if inspect.isawaitable(result):
                        await result
                except Exception:
                    logger.warning("SQLSpec pool close failed while rolling back startup", exc_info=True)
            raise

    async def _shutdown(self) -> None:
        """Close managed pools in reverse startup order."""
        state = self._resolve_state()
        for binding in reversed(self._bindings):
            if not (binding.manage_lifespan and binding.supports_pooling):
                continue
            state.pop(binding.pool_key, None)
            state.pop(binding.replica_pool_key, None)
            try:
                result = binding.config.close_pool()
                if inspect.isawaitable(result):
                    await result
            except Exception:
                logger.warning("SQLSpec pool close failed during shutdown", exc_info=True)


def _uses_request_routing(binding: Any) -> bool:
    """Return whether ``binding`` requires request-scoped read/write routing middleware."""
    if not getattr(binding, "enable_routing_middleware", True):
        return False
    inner = getattr(binding, "config", None)
    target = inner if inner is not None else binding
    return bool(
        getattr(target, "has_replicas", False)
        or getattr(target, "supports_read_routing", False)
        or getattr(binding, "routing_header", None) is not None
        or getattr(binding, "primary_pin_cookie", None) is not None
        or getattr(binding, "default_routing_mode", "auto") != "auto"
    )


def _parse_status_codes(raw: Any, *, field_name: str) -> frozenset[int]:
    """Normalize and validate extension status-code overrides into a ``frozenset[int]``."""
    normalized = normalize_extension_status_codes(raw)
    if normalized is None:
        return frozenset()
    if not isinstance(normalized, (set, frozenset)):
        msg = f"{field_name!r} must be a collection of integer HTTP status codes, got {type(raw).__name__!r}"
        raise ImproperConfigurationError(msg)
    codes: set[int] = set()
    for code in normalized:
        if isinstance(code, bool) or not isinstance(code, int):
            msg = f"{field_name!r} entries must be integer HTTP status codes, got {code!r}"
            raise ImproperConfigurationError(msg)
        codes.add(code)
    return frozenset(codes)


def _resolve_binding(cfg: SQLSpecConfigInput) -> _ConfigBinding:
    """Resolve dependency keys, transaction policy, and lifecycle flags for ``cfg``."""
    ext_root = getattr(cfg, "extension_config", None)
    ext: dict[str, Any] = {}
    if isinstance(ext_root, Mapping):
        litestar_ext = ext_root.get("litestar")
        if isinstance(litestar_ext, Mapping):
            ext.update(litestar_ext)
        vertebra_ext = ext_root.get("vertebra")
        if isinstance(vertebra_ext, Mapping):
            ext.update(vertebra_ext)

    bind_key = getattr(cfg, "bind_key", None)
    prefix = "db" if bind_key in _DEFAULT_BIND_KEYS else str(bind_key)
    session_key = str(ext.get("session_key") or f"{prefix}_session")
    connection_key = str(ext.get("connection_key") or f"{prefix}_connection")
    pool_key = str(ext.get("pool_key") or f"{prefix}_pool")
    replica_session_key = str(
        ext.get("replica_session_key")
        or ("db_replica_session" if session_key == "db_session" else f"{session_key}_replica")
    )
    replica_connection_key = str(
        ext.get("replica_connection_key")
        or ("db_replica_connection" if connection_key == "db_connection" else f"{connection_key}_replica")
    )
    replica_pool_key = str(
        ext.get("replica_pool_key") or ("db_replica_pool" if pool_key == "db_pool" else f"{pool_key}_replica")
    )
    raw_routing_key = ext.get("routing_session_key")
    routing_session_key = str(raw_routing_key) if raw_routing_key else None

    raw_default_routing_mode = ext.get("default_routing_mode", "auto")
    if not isinstance(raw_default_routing_mode, str) or raw_default_routing_mode not in _VALID_ROUTING_MODES:
        msg = f"Invalid default_routing_mode {raw_default_routing_mode!r}; expected 'primary' or 'auto'"
        raise ImproperConfigurationError(msg)
    default_routing_mode = cast('Literal["primary", "auto"]', raw_default_routing_mode)

    try:
        (
            enable_routing_middleware,
            routing_header,
            primary_pin_cookie,
            primary_pin_secret,
        ) = validate_routing_middleware_settings(
            enable_routing_middleware=ext.get("enable_routing_middleware", True),
            routing_header=ext.get("routing_header"),
            primary_pin_cookie=ext.get("primary_pin_cookie"),
            primary_pin_secret=ext.get("primary_pin_secret"),
        )
    except SQLSpecImproperConfigurationError as exc:
        raise ImproperConfigurationError(str(exc)) from exc

    is_async = bool(getattr(cfg, "is_async", isinstance(cfg, (AsyncDatabaseConfig, NoPoolAsyncConfig))))
    supports_pooling = bool(
        getattr(cfg, "supports_connection_pooling", isinstance(cfg, (SyncDatabaseConfig, AsyncDatabaseConfig)))
    )
    supports_transactions = bool(getattr(cfg, "supports_transactions", True))

    explicit_mode = ext.get("commit_mode")
    if explicit_mode is not None and explicit_mode not in _VALID_COMMIT_MODES:
        msg = (
            f"Invalid commit_mode {explicit_mode!r}; expected one of "
            "'manual', 'autocommit', or 'autocommit_include_redirect'"
        )
        raise ImproperConfigurationError(msg)
    if not supports_transactions and explicit_mode is not None and explicit_mode != "manual":
        msg = (
            f"{type(cfg).__name__} does not support transactions "
            f"(supports_transactions=False); commit_mode={explicit_mode!r} is not supported, use 'manual'"
        )
        raise ImproperConfigurationError(msg)
    commit_mode: CommitMode = resolve_extension_commit_mode(cfg, ext, default_commit_mode="autocommit")

    extra_commit_statuses = _parse_status_codes(
        ext.get("extra_commit_statuses"),
        field_name="extra_commit_statuses",
    )
    extra_rollback_statuses = _parse_status_codes(
        ext.get("extra_rollback_statuses"),
        field_name="extra_rollback_statuses",
    )
    overlap = extra_commit_statuses & extra_rollback_statuses
    if overlap:
        msg = f"extra_commit_statuses and extra_rollback_statuses cannot share status codes: {sorted(overlap)!r}"
        raise ImproperConfigurationError(msg)

    disable_di = bool(ext.get("disable_di", False))
    manage_lifespan = bool(ext.get("manage_lifespan", not disable_di))

    binding = _ConfigBinding(
        config=cfg,
        is_async=is_async,
        supports_pooling=supports_pooling,
        supports_transactions=supports_transactions,
        driver_type=_resolve_concrete_type(cfg, "driver_type"),
        connection_type=_resolve_concrete_type(cfg, "connection_type"),
        session_key=session_key,
        connection_key=connection_key,
        pool_key=pool_key,
        replica_session_key=replica_session_key,
        replica_connection_key=replica_connection_key,
        replica_pool_key=replica_pool_key,
        routing_session_key=routing_session_key,
        default_routing_mode=default_routing_mode,
        enable_routing_middleware=enable_routing_middleware,
        routing_header=routing_header,
        primary_pin_cookie=primary_pin_cookie,
        primary_pin_secret=primary_pin_secret,
        uses_request_routing=False,
        commit_mode=commit_mode,
        extra_commit_statuses=extra_commit_statuses,
        extra_rollback_statuses=extra_rollback_statuses,
        disable_di=disable_di,
        manage_lifespan=manage_lifespan,
    )
    return msgspec.structs.replace(binding, uses_request_routing=_uses_request_routing(binding))


def _validate_multi_config(bindings: tuple[_ConfigBinding, ...]) -> None:
    """Ensure every key the bindings register is unique, within one config and across configs.

    A DI-enabled binding registers all of its dependency keys, so a ``bind_key`` or ``session_key`` that
    produces another config's derived replica or routing key is rejected. A ``disable_di`` binding
    registers no DI keys; only its ``pool_key`` counts, and only when it manages its pool in app state.

    Raises:
        ImproperConfigurationError: If two keys share a name. The message names the key, the settings
            that produce it, and the ``bind_key`` of the config that clashes.
    """
    seen: set[str] = set()
    for binding in bindings:
        if not binding.disable_di:
            keys = [key for key in (getattr(binding, field) for field in _DEPENDENCY_KEY_FIELDS) if key is not None]
        elif binding.manage_lifespan:
            keys = (
                [binding.pool_key, binding.replica_pool_key]
                if getattr(binding.config, "has_replicas", False)
                else [binding.pool_key]
            )
        else:
            keys = []
        for key in keys:
            if key in seen:
                fields = ", ".join(field for field in _DEPENDENCY_KEY_FIELDS if getattr(binding, field) == key)
                bind_key = getattr(binding.config, "bind_key", None)
                msg = (
                    f"SQLSpecPlugin key {key!r} ({fields} of the config with bind_key={bind_key!r}) is already "
                    "registered; session, connection, pool, replica, and routing keys must be unique across all configs"
                )
                raise ImproperConfigurationError(msg)
            seen.add(key)


def _select_default_index(bindings: tuple[_ConfigBinding, ...], *, is_async: bool) -> int | None:
    """Return the index of the default DI-enabled binding of the given async/sync kind."""
    matching = [idx for idx, binding in enumerate(bindings) if not binding.disable_di and binding.is_async is is_async]
    if not matching:
        return None
    if len(matching) == 1:
        return matching[0]
    for idx in matching:
        if getattr(bindings[idx].config, "bind_key", None) in _DEFAULT_BIND_KEYS:
            return idx
    return matching[0]


def _type_key_owners(
    bindings: tuple[_ConfigBinding, ...],
    attr: Literal["driver_type", "connection_type"],
) -> dict[type[Any], int]:
    """Map each concrete type on DI-enabled bindings to the index of the binding that owns its type key.

    Args:
        bindings: Resolved bindings in config order.
        attr: Binding field naming the type to key.

    Returns:
        A mapping from type to binding index. A type held by one binding maps to that binding.
        A shared type maps to the first default binding of its kind that holds it.
    """
    holders: dict[type[Any], list[int]] = {}
    for idx, binding in enumerate(bindings):
        if binding.disable_di:
            continue
        concrete: type[Any] | None = getattr(binding, attr)
        if concrete is not None:
            holders.setdefault(concrete, []).append(idx)

    defaults = {
        _select_default_index(bindings, is_async=True),
        _select_default_index(bindings, is_async=False),
    }
    owners: dict[type[Any], int] = {}
    for concrete, indices in holders.items():
        if len(indices) == 1:
            owners[concrete] = indices[0]
            continue
        owner = next((idx for idx in indices if idx in defaults), None)
        if owner is not None:
            owners[concrete] = owner
    return owners


def _resolve_concrete_type(cfg: Any, attr: str) -> type[Any] | None:
    """Return a concrete class attribute on ``cfg`` when not ``None``, ``NoneType``, ``Any``, ``object``, or a union."""
    candidate: object = getattr(cfg, attr, None)
    if (
        candidate is None
        or candidate is Any
        or candidate is object
        or candidate is type(None)
        or not isinstance(candidate, type)
    ):
        return None
    return cast("type[Any]", candidate)


def _make_sqlspec_provider(sqlspec_instance: SQLSpec) -> Provider:
    """Create an app-scoped named DI provider returning the plugin's ``SQLSpec`` registry."""

    def _provide_sqlspec() -> SQLSpec:
        return sqlspec_instance

    return Provider(
        fn=_provide_sqlspec,
        key="sqlspec",
        scope="app",
        sync_to_thread=False,
        return_type=SQLSpec,
    )


def _make_pool_provider(
    binding: _ConfigBinding,
    resolve_state: Callable[[], MutableMapping[str, Any]],
) -> Provider:
    """Create an app-scoped named DI provider reading ``binding.pool_key`` from application state."""
    pool_key = binding.pool_key

    def _provide_pool() -> Any:
        return resolve_state().get(pool_key)

    _provide_pool.__name__ = f"provide_{pool_key}"
    return Provider(
        fn=_provide_pool,
        key=pool_key,
        scope="app",
        sync_to_thread=False,
        return_type=None,
    )


def _make_replica_pool_provider(
    binding: _ConfigBinding,
    resolve_state: Callable[[], MutableMapping[str, Any]],
) -> Provider:
    """Create an app-scoped named DI provider reading ``binding.replica_pool_key`` with primary pool fallback."""
    replica_pool_key = binding.replica_pool_key
    pool_key = binding.pool_key

    def _provide_replica_pool() -> Any:
        state = resolve_state()
        return state.get(replica_pool_key, state.get(pool_key))

    _provide_replica_pool.__name__ = f"provide_{replica_pool_key}"
    return Provider(
        fn=_provide_replica_pool,
        key=replica_pool_key,
        scope="app",
        sync_to_thread=False,
        return_type=None,
    )


def _make_type_alias(dependency_key: str, target_type: type[Any], *, scope: Literal["app", "request"]) -> Provider:
    """Create a type-keyed DI provider delegating to ``dependency_key`` at ``scope``."""
    annotation: Any = Annotated[target_type, Dependency(key=dependency_key)]

    def _provide_by_type(value: Any) -> Any:
        return value

    sig = inspect.Signature(
        parameters=[
            inspect.Parameter(
                name="value",
                kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                annotation=annotation,
            )
        ],
        return_annotation=target_type,
    )
    _provide_by_type.__name__ = f"provide_{target_type.__name__}"
    _provide_by_type.__annotations__ = {"value": annotation, "return": target_type}
    return Provider(
        fn=_provide_by_type,
        key=target_type,
        scope=scope,
        sync_to_thread=False,
        signature=sig,
        return_type=target_type,
    )


def _make_connection_provider(binding: _ConfigBinding, *, session_key: str, connection_key: str) -> Provider:
    """Create a request-scoped connection provider exposing ``session.connection`` from a session key.

    Args:
        binding: Resolved binding for one config.
        session_key: DI key of the session whose connection is exposed.
        connection_key: DI key the connection provider registers under.

    Returns:
        A ``Provider`` keyed by ``connection_key`` at request scope.
    """
    connection_type = binding.connection_type
    return_annotation: Any = connection_type if connection_type is not None else Any
    session_annotation: Any = Annotated[Any, Dependency(key=session_key)]

    def _provide_connection(session: Any) -> Any:
        return session.connection

    sig = inspect.Signature(
        parameters=[
            inspect.Parameter(
                name="session",
                kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                annotation=session_annotation,
            )
        ],
        return_annotation=return_annotation,
    )
    _provide_connection.__name__ = f"provide_{connection_key}"
    _provide_connection.__annotations__ = {"session": session_annotation, "return": return_annotation}
    return Provider(
        fn=_provide_connection,
        key=connection_key,
        scope="request",
        sync_to_thread=False,
        signature=sig,
        return_type=connection_type,
    )


def _make_session_provider(
    binding: _ConfigBinding,
    *,
    key: str,
    open_session: Callable[[], Any],
    transactional: bool,
    return_type: type[Any] | None,
) -> Provider:
    """Register each primary, replica or routing checkout with its owning scope."""
    if binding.is_async:

        async def _provide_async_session(di_context: DIContext) -> Any:
            manager = open_session()
            session = await manager.__aenter__()
            handle = None
            try:
                handle = _ActiveSessionHandle(binding, session, manager.__aexit__, transactional)
                di_context.add_teardown(handle.aclose, is_async=True)
            except BaseException as exc:
                if handle is None:
                    await manager.__aexit__(*sys.exc_info())
                else:
                    await handle.aclose(di_context, exc)
                raise
            return session

        _provide_async_session.__name__ = f"provide_{key}"
        return Provider(fn=_provide_async_session, key=key, scope="request", return_type=return_type)

    def _provide_sync_session(di_context: DIContext) -> Any:
        manager = open_session()
        session = manager.__enter__()
        handle = None
        try:
            handle = _ActiveSessionHandle(binding, session, manager.__exit__, transactional)
            di_context.add_teardown(handle.close)
        except BaseException as exc:
            if handle is None:
                manager.__exit__(*sys.exc_info())
            else:
                handle.close(di_context, exc)
            raise
        return session

    _provide_sync_session.__name__ = f"provide_{key}"
    return Provider(fn=_provide_sync_session, key=key, scope="request", sync_to_thread=False, return_type=return_type)
