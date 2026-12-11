"""Native Vertebra SQLSpecPlugin implementing InitPlugin and CLIPlugin without Litestar."""

from __future__ import annotations

import inspect
import logging
import sys
import threading
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, MutableMapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework._plugins import CLIPlugin, InitPlugin
from vertebra.framework.di import Dependency, Provider
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import ensure_module

try:
    from sqlspec import SQLSpec
    from sqlspec.config import (
        AsyncDatabaseConfig,
        NoPoolAsyncConfig,
        NoPoolSyncConfig,
        SyncDatabaseConfig,
    )
    from sqlspec.utils.config_tools import (
        normalize_extension_status_codes,
        resolve_extension_commit_mode,
    )
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    from types import TracebackType

    import click

    from vertebra.framework._app import Vertebra
    from vertebra.framework._config import AppConfig
    from vertebra.server._responses import _AsyncErrorStub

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
_DEFAULT_BIND_KEYS: frozenset[str | None] = frozenset((None, "", "default", "primary"))
_EMPTY_EXC_INFO: _ExcInfo = (None, None, None)


class _ConfigBinding(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized per-config dependency keys, transaction policy, and lifecycle flags."""

    config: Any
    is_async: bool
    supports_pooling: bool
    supports_transactions: bool
    session_key: str
    connection_key: str
    pool_key: str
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


class _ActiveSessionHandle(msgspec.Struct, frozen=True, kw_only=True):
    """Entered SQLSpec session paired with its owning context manager until finalization."""

    ctx: Any
    session: Any


class SQLSpecPlugin(InitPlugin, CLIPlugin):
    """Native Vertebra plugin wiring SQLSpec pools, DI v3 providers, transactions, and CLI.

    Transaction commit policies (including ``extra_commit_statuses`` and
    ``extra_rollback_statuses``) apply only to HTTP responses returned by route handlers.
    Unhandled handler exceptions always roll back active request sessions regardless of
    the HTTP status code produced by downstream exception handlers.
    """

    __slots__ = (
        "_active_sessions",
        "_app",
        "_app_state_fallback",
        "_bindings",
        "_configs",
        "_lock",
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
        self._lock: threading.Lock = threading.Lock()
        self._active_sessions: tuple[dict[int, _ActiveSessionHandle], ...] = tuple({} for _ in bindings)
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

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register state, lifecycle hooks, DI v3 providers, and transaction finalization hooks."""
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

        for idx, binding in enumerate(self._bindings):
            if binding.disable_di:
                continue

            active_bucket = self._active_sessions[idx]

            app_config.dependencies.setdefault(
                binding.pool_key,
                _make_pool_provider(binding, self._resolve_state),
            )

            app_config.dependencies.setdefault(
                binding.session_key,
                _make_session_provider(
                    binding,
                    active_sessions=active_bucket,
                    lock=self._lock,
                ),
            )
            driver_type = _resolve_concrete_type(binding.config, "driver_type")
            if driver_type is not None and driver_owners.get(driver_type) == idx:
                app_config.dependencies.setdefault(
                    driver_type,
                    _make_type_alias(binding.session_key, driver_type, scope="request"),
                )

            app_config.dependencies.setdefault(
                binding.connection_key,
                _make_connection_provider(binding),
            )
            connection_type = _resolve_concrete_type(binding.config, "connection_type")
            if connection_type is not None and connection_owners.get(connection_type) == idx:
                app_config.dependencies.setdefault(
                    connection_type,
                    _make_type_alias(binding.connection_key, connection_type, scope="request"),
                )

            app_config.before_send.append(
                _make_before_send_hook(
                    binding,
                    active_sessions=active_bucket,
                    lock=self._lock,
                )
            )
            app_config.after_exception.append(
                _make_after_exception_hook(
                    binding,
                    active_sessions=active_bucket,
                    lock=self._lock,
                )
            )

        return app_config

    def on_cli_init(self, cli: click.Group) -> None:
        """Register SQLSpec CLI commands on the root Click command group."""
        ensure_module("vertebra.extensions.sqlspec.cli").register_sqlspec_cli(cli)

    def _bind_app(self, app: Vertebra) -> None:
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
                created.append(binding)
        except BaseException:
            for prev_binding in reversed(created):
                state.pop(prev_binding.pool_key, None)
                try:
                    result = prev_binding.config.close_pool()
                    if inspect.isawaitable(result):
                        await result
                except Exception:
                    logger.warning("SQLSpec pool close failed while rolling back startup", exc_info=True)
            raise

    async def _shutdown(self) -> None:
        """Roll back lingering request sessions and close managed database pools."""
        state = self._resolve_state()
        for idx, binding in enumerate(self._bindings):
            bucket = self._active_sessions[idx]
            with self._lock:
                lingering = list(bucket.values())
                bucket.clear()
            for handle in lingering:
                try:
                    if binding.is_async:
                        await _finalize_async_handle(
                            handle,
                            supports_transactions=binding.supports_transactions,
                            should_commit=False,
                        )
                    else:
                        _finalize_sync_handle(
                            handle,
                            supports_transactions=binding.supports_transactions,
                            should_commit=False,
                        )
                except Exception:
                    logger.warning("SQLSpec lingering session cleanup failed during shutdown", exc_info=True)

        for binding in reversed(self._bindings):
            if not (binding.manage_lifespan and binding.supports_pooling):
                continue
            state.pop(binding.pool_key, None)
            try:
                result = binding.config.close_pool()
                if inspect.isawaitable(result):
                    await result
            except Exception:
                logger.warning("SQLSpec pool close failed during shutdown", exc_info=True)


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

    return _ConfigBinding(
        config=cfg,
        is_async=is_async,
        supports_pooling=supports_pooling,
        supports_transactions=supports_transactions,
        session_key=session_key,
        connection_key=connection_key,
        pool_key=pool_key,
        commit_mode=commit_mode,
        extra_commit_statuses=extra_commit_statuses,
        extra_rollback_statuses=extra_rollback_statuses,
        disable_di=disable_di,
        manage_lifespan=manage_lifespan,
    )


def _validate_multi_config(bindings: tuple[_ConfigBinding, ...]) -> None:
    """Ensure multi-config registrations define unique session, connection, and pool keys."""
    if len(bindings) <= 1:
        return
    if len({binding.session_key for binding in bindings}) != len(bindings):
        msg = "When configuring multiple SQLSpecPlugin configs, 'session_key' must be unique across all configs"
        raise ImproperConfigurationError(msg)
    if len({binding.connection_key for binding in bindings}) != len(bindings):
        msg = "When configuring multiple SQLSpecPlugin configs, 'connection_key' must be unique across all configs"
        raise ImproperConfigurationError(msg)
    if len({binding.pool_key for binding in bindings}) != len(bindings):
        msg = "When configuring multiple SQLSpecPlugin configs, 'pool_key' must be unique across all configs"
        raise ImproperConfigurationError(msg)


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
        attr: Config attribute naming the type to key.

    Returns:
        A mapping from type to binding index. A type held by one binding maps to that binding.
        A shared type maps to the first default binding of its kind that holds it.
    """
    holders: dict[type[Any], list[int]] = {}
    for idx, binding in enumerate(bindings):
        if binding.disable_di:
            continue
        concrete = _resolve_concrete_type(binding.config, attr)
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
    """Return a concrete class attribute on ``cfg`` when present and not ``Any`` or ``object``."""
    candidate: object = getattr(cfg, attr, None)
    if candidate is Any or not isinstance(candidate, type) or candidate is object:
        return None
    return cast("type[Any]", candidate)


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` when awaitable, otherwise return it directly."""
    if inspect.isawaitable(value):
        return await value
    return value


async def _finalize_async_handle(
    handle: _ActiveSessionHandle,
    *,
    supports_transactions: bool,
    should_commit: bool,
    exc_info: _ExcInfo = _EMPTY_EXC_INFO,
) -> None:
    """Commit or roll back an async session handle and always exit its context manager."""
    exit_exc = exc_info
    try:
        if supports_transactions:
            if should_commit:
                try:
                    await _maybe_await(handle.session.commit())
                except BaseException:
                    exit_exc = sys.exc_info()
                    try:
                        await _maybe_await(handle.session.rollback())
                    except Exception:
                        logger.warning("SQLSpec session rollback failed after commit error", exc_info=True)
                    raise
            else:
                await _maybe_await(handle.session.rollback())
    except BaseException:
        if exit_exc[0] is None:
            exit_exc = sys.exc_info()
        raise
    finally:
        await handle.ctx.__aexit__(*exit_exc)


def _finalize_sync_handle(
    handle: _ActiveSessionHandle,
    *,
    supports_transactions: bool,
    should_commit: bool,
    exc_info: _ExcInfo = _EMPTY_EXC_INFO,
) -> None:
    """Commit or roll back a sync session handle and always exit its context manager."""
    exit_exc = exc_info
    try:
        if supports_transactions:
            if should_commit:
                try:
                    handle.session.commit()
                except BaseException:
                    exit_exc = sys.exc_info()
                    try:
                        handle.session.rollback()
                    except Exception:
                        logger.warning("SQLSpec session rollback failed after commit error", exc_info=True)
                    raise
            else:
                handle.session.rollback()
    except BaseException:
        if exit_exc[0] is None:
            exit_exc = sys.exc_info()
        raise
    finally:
        handle.ctx.__exit__(*exit_exc)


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


def _make_connection_provider(binding: _ConfigBinding) -> Provider:
    """Create a request-scoped connection provider exposing ``session.connection`` from the active session."""
    connection_type = _resolve_concrete_type(binding.config, "connection_type")
    return_annotation: Any = connection_type if connection_type is not None else Any
    session_annotation: Any = Annotated[Any, Dependency(key=binding.session_key)]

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
    _provide_connection.__name__ = f"provide_{binding.connection_key}"
    _provide_connection.__annotations__ = {"session": session_annotation, "return": return_annotation}
    return Provider(
        fn=_provide_connection,
        key=binding.connection_key,
        scope="request",
        sync_to_thread=False,
        signature=sig,
        return_type=connection_type,
    )


def _make_session_provider(
    binding: _ConfigBinding,
    *,
    active_sessions: dict[int, _ActiveSessionHandle],
    lock: threading.Lock,
) -> Provider:
    """Create a request-scoped dual HTTP and non-HTTP session generator provider for ``binding``."""
    driver_type = _resolve_concrete_type(binding.config, "driver_type")

    if binding.is_async:

        async def _provide_async_session(
            request: Request | None = None,
        ) -> AsyncGenerator[Any, None]:
            ctx = binding.config.provide_session()
            session = await ctx.__aenter__()
            handle = _ActiveSessionHandle(ctx=ctx, session=session)
            if request is None:
                should_commit = binding.supports_transactions and binding.commit_mode != "manual"
                try:
                    yield session
                except BaseException:
                    await _finalize_async_handle(
                        handle,
                        supports_transactions=binding.supports_transactions,
                        should_commit=False,
                        exc_info=sys.exc_info(),
                    )
                    raise
                else:
                    await _finalize_async_handle(
                        handle,
                        supports_transactions=binding.supports_transactions,
                        should_commit=should_commit,
                    )
                return

            req_id = request.request_id
            with lock:
                active_sessions[req_id] = handle
            try:
                yield session
            except BaseException:
                with lock:
                    tracked = active_sessions.pop(req_id, None)
                if tracked is not None:
                    await _finalize_async_handle(
                        tracked,
                        supports_transactions=binding.supports_transactions,
                        should_commit=False,
                        exc_info=sys.exc_info(),
                    )
                raise

        _provide_async_session.__name__ = f"provide_{binding.session_key}"
        return Provider(
            fn=_provide_async_session,
            key=binding.session_key,
            scope="request",
            return_type=driver_type,
        )

    def _provide_sync_session(
        request: Request | None = None,
    ) -> Generator[Any, None, None]:
        ctx = binding.config.provide_session()
        session = ctx.__enter__()
        handle = _ActiveSessionHandle(ctx=ctx, session=session)
        if request is None:
            should_commit = binding.supports_transactions and binding.commit_mode != "manual"
            try:
                yield session
            except BaseException:
                _finalize_sync_handle(
                    handle,
                    supports_transactions=binding.supports_transactions,
                    should_commit=False,
                    exc_info=sys.exc_info(),
                )
                raise
            else:
                _finalize_sync_handle(
                    handle,
                    supports_transactions=binding.supports_transactions,
                    should_commit=should_commit,
                )
            return

        req_id = request.request_id
        with lock:
            active_sessions[req_id] = handle
        try:
            yield session
        except BaseException:
            with lock:
                tracked = active_sessions.pop(req_id, None)
            if tracked is not None:
                _finalize_sync_handle(
                    tracked,
                    supports_transactions=binding.supports_transactions,
                    should_commit=False,
                    exc_info=sys.exc_info(),
                )
            raise

    _provide_sync_session.__name__ = f"provide_{binding.session_key}"
    return Provider(
        fn=_provide_sync_session,
        key=binding.session_key,
        scope="request",
        sync_to_thread=False,
        return_type=driver_type,
    )


def _make_before_send_hook(
    binding: _ConfigBinding,
    *,
    active_sessions: dict[int, _ActiveSessionHandle],
    lock: threading.Lock,
) -> Callable[[Response, Request | _AsyncErrorStub], Any]:
    """Create a ``before_send`` hook with attached ``on_direct_submit`` session finalization."""
    if binding.is_async:

        async def _before_send_async(response: Response, request: Request | _AsyncErrorStub) -> Response:
            req_id = request.request_id
            with lock:
                handle = active_sessions.pop(req_id, None)
            if handle is None:
                return response
            status = int(getattr(response, "status", 200))
            await _finalize_async_handle(
                handle,
                supports_transactions=binding.supports_transactions,
                should_commit=binding.should_commit(status),
            )
            return response

        async def _on_direct_submit_async(request: Request | _AsyncErrorStub, status_code: int) -> None:
            req_id = request.request_id
            with lock:
                handle = active_sessions.pop(req_id, None)
            if handle is None:
                return
            await _finalize_async_handle(
                handle,
                supports_transactions=binding.supports_transactions,
                should_commit=binding.should_commit(status_code),
            )

        cast("Any", _before_send_async).on_direct_submit = _on_direct_submit_async
        return _before_send_async

    def _before_send_sync(response: Response, request: Request | _AsyncErrorStub) -> Response:
        req_id = request.request_id
        with lock:
            handle = active_sessions.pop(req_id, None)
        if handle is None:
            return response
        status = int(getattr(response, "status", 200))
        _finalize_sync_handle(
            handle,
            supports_transactions=binding.supports_transactions,
            should_commit=binding.should_commit(status),
        )
        return response

    def _on_direct_submit_sync(request: Request | _AsyncErrorStub, status_code: int) -> None:
        req_id = request.request_id
        with lock:
            handle = active_sessions.pop(req_id, None)
        if handle is None:
            return
        _finalize_sync_handle(
            handle,
            supports_transactions=binding.supports_transactions,
            should_commit=binding.should_commit(status_code),
        )

    cast("Any", _before_send_sync).on_direct_submit = _on_direct_submit_sync
    return _before_send_sync


def _make_after_exception_hook(
    binding: _ConfigBinding,
    *,
    active_sessions: dict[int, _ActiveSessionHandle],
    lock: threading.Lock,
) -> Callable[[Exception, Request | _AsyncErrorStub], Any]:
    """Create an ``after_exception`` hook rolling back and closing any un-finalized session."""
    if binding.is_async:

        async def _after_exception_async(exc: Exception, request: Request | _AsyncErrorStub) -> None:
            req_id = request.request_id
            with lock:
                handle = active_sessions.pop(req_id, None)
            if handle is None:
                return
            await _finalize_async_handle(
                handle,
                supports_transactions=binding.supports_transactions,
                should_commit=False,
                exc_info=(type(exc), exc, exc.__traceback__),
            )

        return _after_exception_async

    def _after_exception_sync(exc: Exception, request: Request | _AsyncErrorStub) -> None:
        req_id = request.request_id
        with lock:
            handle = active_sessions.pop(req_id, None)
        if handle is None:
            return
        _finalize_sync_handle(
            handle,
            supports_transactions=binding.supports_transactions,
            should_commit=False,
            exc_info=(type(exc), exc, exc.__traceback__),
        )

    return _after_exception_sync
