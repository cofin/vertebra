"""Native Vertebra AlchemyPlugin implementing InitPlugin, CLIPlugin, and OpenAPISchemaPlugin."""

import copy
import inspect
import logging
import threading
from collections.abc import Callable, Iterable, MutableMapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast, get_args, get_origin

from vertebra.extensions.alchemy.config import (
    AlchemyConfig,
    AsyncAlchemyConfig,
    SyncAlchemyConfig,
)
from vertebra.extensions.alchemy.exceptions import create_repository_exception_handler
from vertebra.framework.di import Dependency, DependencyKey, DIContext, DIRegistry, Provider
from vertebra.framework.plugins import CLIPlugin, FieldDefinition, InitPlugin, OpenAPISchemaPlugin
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import resolve_uuid_utils_type

try:
    from advanced_alchemy.config import SQLAlchemyAsyncConfig, SQLAlchemySyncConfig
    from advanced_alchemy.exceptions import RepositoryError
    from advanced_alchemy.routing import reset_routing_context
    from advanced_alchemy.types.file_object import FileObject
    from advanced_alchemy.utils.dependencies import (
        CursorDefaults,
        finalize_async_session,
        finalize_sync_session,
        resolve_cursor_defaults,
    )
    from sqlalchemy import Engine
    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
    from sqlalchemy.orm import Session
except ImportError as exc:
    raise MissingDependencyError(
        "advanced-alchemy",
        install_package="advanced-alchemy",
    ) from exc

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig

__all__ = ("AlchemyPlugin",)

logger = logging.getLogger(__name__)

_ADAPT_COPY_ATTRS: tuple[str, ...] = ("session_config", "engine_config", "alembic_config")
_ADAPT_DIRECT_ATTRS: tuple[str, ...] = (
    "create_engine_callable",
    "session_maker_class",
    "session_maker",
    "engine_instance",
    "create_all",
    "metadata",
    "bind_key",
    "enable_touch_updated_timestamp_listener",
    "enable_file_object_listener",
    "file_object_raise_on_error",
    "cache_config",
    "cache_manager",
    "pagination_cursor_secret",
    "pagination_cursor_ttl",
    "pagination_cursor_encrypted",
    "encryption_key",
    "routing_config",
)
_ADAPT_OPTIONAL_ATTRS: tuple[str, ...] = (
    "session_dependency_key",
    "engine_dependency_key",
    "engine_app_state_key",
    "session_maker_app_state_key",
    "set_default_exception_handler",
)


class _ActiveSessionHandle:
    """Bind per-request SQLAlchemy session finalization to its owning DI scope."""

    __slots__ = ("cfg", "session")

    def __init__(self, cfg: AlchemyConfig, session: Any) -> None:
        self.cfg = cfg
        self.session = session

    def close(self, scope: DIContext, exc: BaseException | None) -> None:
        """Apply the request outcome and always close a synchronous session."""
        should_commit = exc is None and self._should_commit(scope.response_status)
        finalize_sync_session(self.session, should_commit=should_commit, logger=logger, close=True)

    async def aclose(self, scope: DIContext, exc: BaseException | None) -> None:
        """Apply the request outcome and always close an asynchronous session."""
        should_commit = exc is None and self._should_commit(scope.response_status)
        await finalize_async_session(self.session, should_commit=should_commit, logger=logger, close=True)

    def _should_commit(self, status: int | None) -> bool:
        """Standalone scopes have no HTTP status and commit on clean exit unless manual."""
        if status is None:
            return self.cfg.commit_mode != "manual"
        return self.cfg.should_commit(status)


class AlchemyPlugin(InitPlugin, CLIPlugin, OpenAPISchemaPlugin):
    """Native Vertebra plugin wiring Advanced Alchemy configs, DI, route-scoped teardown, OpenAPI, and CLI."""

    __slots__ = (
        "_app",
        "_app_state_fallback",
        "_configs",
        "_cursor_defaults",
        "_session_dependency_keys",
    )

    def __init__(
        self,
        config: (
            AlchemyConfig
            | SQLAlchemyAsyncConfig
            | SQLAlchemySyncConfig
            | Sequence[AlchemyConfig | SQLAlchemyAsyncConfig | SQLAlchemySyncConfig]
        ),
    ) -> None:
        """Initialize the native Alchemy plugin with one or more async or sync configurations."""
        raw_configs: tuple[object, ...] = tuple(config) if isinstance(config, Sequence) else (config,)
        if not raw_configs:
            msg = "AlchemyPlugin requires at least one configuration instance"
            raise ImproperConfigurationError(msg)

        adapted = tuple(_adapt_base_config(item) for item in raw_configs)
        _validate_multi_config(adapted)
        self._configs: tuple[AlchemyConfig, ...] = adapted
        self._cursor_defaults: CursorDefaults = resolve_cursor_defaults(self._configs)
        self._session_dependency_keys: frozenset[DependencyKey] = frozenset()
        self._app: Vertebra | None = None
        self._app_state_fallback: MutableMapping[str, Any] = {}

    @property
    def config(self) -> tuple[AlchemyConfig, ...]:
        """Tuple of normalized ``AsyncAlchemyConfig`` and ``SyncAlchemyConfig`` instances."""
        return self._configs

    @property
    def cursor_defaults(self) -> CursorDefaults:
        """Application-wide cursor pagination defaults resolved across configured engines."""
        return self._cursor_defaults

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register state, encoders, lifecycle hooks, DI providers, and RFC 9457 handlers."""
        self._app_state_fallback = app_config.state
        app_config.state["alchemy_plugin"] = self
        if self._bind_app not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._bind_app)

        app_config.type_encoders = {**_build_aa_type_encoders(), **app_config.type_encoders}
        app_config.on_startup.append(self._startup)
        app_config.on_shutdown.append(self._shutdown)

        default_async_idx = _select_default_index(self._configs, is_async=True)
        default_sync_idx = _select_default_index(self._configs, is_async=False)

        configure_exc_handler = False
        fk_status_code = 409
        session_keys: set[DependencyKey] = set()

        def _register_session(key: DependencyKey, provider: Provider) -> None:
            if app_config.dependencies.setdefault(key, provider) is provider:
                session_keys.add(key)

        for idx, cfg in enumerate(self._configs):
            if cfg.set_default_exception_handler:
                if not configure_exc_handler:
                    fk_status_code = cfg.foreign_key_error_status_code
                configure_exc_handler = True

            is_async = isinstance(cfg, AsyncAlchemyConfig)
            is_default_kind = idx == (default_async_idx if is_async else default_sync_idx)

            app_config.dependencies.setdefault(cfg.engine_dependency_key, _make_engine_provider(cfg))
            if is_default_kind:
                engine_type: type[Any] = AsyncEngine if is_async else Engine
                app_config.dependencies.setdefault(
                    engine_type,
                    _make_type_alias(cfg.engine_dependency_key, engine_type, scope="app"),
                )

            _register_session(cfg.session_dependency_key, _make_session_provider(cfg))
            if is_default_kind:
                session_type: type[Any] = AsyncSession if is_async else Session
                _register_session(
                    session_type,
                    _make_type_alias(cfg.session_dependency_key, session_type, scope="request"),
                )

        self._session_dependency_keys = frozenset(session_keys)

        if configure_exc_handler:
            app_config.exception_handlers.setdefault(
                RepositoryError,
                create_repository_exception_handler(
                    foreign_key_error_status_code=fk_status_code,
                    debug=app_config.debug,
                    type_encoders=app_config.type_encoders,
                ),
            )

        return app_config

    def route_requires_session_teardown(
        self,
        registry: DIRegistry | None,
        direct_keys: Iterable[DependencyKey],
        *,
        has_di_context: bool = False,
    ) -> bool:
        """Check at startup whether a route can acquire an Alchemy session directly or through DI."""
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

    def is_plugin_supported_field(self, field_definition: Any) -> bool:
        """Return True when ``field_definition`` resolves to ``FileObject``."""
        candidate = _unwrap_field_type(field_definition)
        return isinstance(candidate, type) and issubclass(candidate, FileObject)

    def to_openapi_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]:
        """Emit an OpenAPI JSON Schema for ``FileObject``."""
        if not self.is_plugin_supported_field(field_definition):
            msg = f"Unsupported OpenAPI field type for AlchemyPlugin: {field_definition!r}"
            raise TypeError(msg)
        schema = _file_object_json_schema()
        target_schemas = getattr(schema_creator, "_schemas", None)
        if isinstance(target_schemas, dict):
            target_schemas.setdefault("FileObject", schema)
            return {"$ref": "#/components/schemas/FileObject"}
        return schema

    def supports_type(self, field_definition: Any) -> bool:
        """Alias for ``is_plugin_supported_field`` supporting ``FileObject``."""
        return self.is_plugin_supported_field(field_definition)

    def to_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]:
        """Alias for ``to_openapi_schema`` generating the ``FileObject`` schema."""
        return self.to_openapi_schema(field_definition, schema_creator=schema_creator)

    def _bind_app(self, app: "Vertebra") -> None:
        """Retain the live ``Vertebra`` instance once initialization completes."""
        self._app = app

    def _resolve_state(self) -> MutableMapping[str, Any]:
        """Return the live application state mapping."""
        if self._app is not None:
            return self._app.state
        return self._app_state_fallback

    async def _startup(self) -> None:
        """Run startup for every configured engine and attach handles to ``app.state``."""
        state = self._resolve_state()
        for cfg in self._configs:
            if isinstance(cfg, AsyncAlchemyConfig):
                await cfg.startup(state)
            else:
                cfg.startup(state)

    async def _shutdown(self) -> None:
        """Dispose all configured engines in reverse startup order."""
        state = self._resolve_state()
        for cfg in reversed(self._configs):
            if isinstance(cfg, AsyncAlchemyConfig):
                await cfg.shutdown(state)
            else:
                cfg.shutdown(state)


def _adapt_base_config(config: object) -> AlchemyConfig:
    """Return an AsyncAlchemyConfig or SyncAlchemyConfig, adapting base Advanced Alchemy configs in place."""
    if isinstance(config, (AsyncAlchemyConfig, SyncAlchemyConfig)):
        return config
    if isinstance(config, SQLAlchemyAsyncConfig):
        target_cls: Callable[..., AlchemyConfig] = AsyncAlchemyConfig
    elif isinstance(config, SQLAlchemySyncConfig):
        target_cls = SyncAlchemyConfig
    else:
        msg = (
            f"Expected AsyncAlchemyConfig, SyncAlchemyConfig, SQLAlchemyAsyncConfig, or SQLAlchemySyncConfig, "
            f"got {type(config).__name__!r}"
        )
        raise ImproperConfigurationError(msg)

    has_routing_or_engine = config.routing_config is not None or config.engine_instance is not None
    extra: dict[str, Any] = {
        "connection_string": None if has_routing_or_engine else config.connection_string,
        "normalize_url": False,
        **{attr: copy.copy(getattr(config, attr)) for attr in _ADAPT_COPY_ATTRS},
        **{attr: getattr(config, attr) for attr in _ADAPT_DIRECT_ATTRS},
    }
    for attr in _ADAPT_OPTIONAL_ATTRS:
        value = getattr(config, attr, None)
        if value is not None:
            extra[attr] = value
    return target_cls(**extra)


def _validate_multi_config(configs: tuple[AlchemyConfig, ...]) -> None:
    """Ensure multi-config registrations define unique dependency keys and bind keys."""
    if len(configs) <= 1:
        return
    for attr in ("session_dependency_key", "engine_dependency_key", "bind_key"):
        if len({getattr(cfg, attr) for cfg in configs}) != len(configs):
            msg = f"When configuring multiple AlchemyPlugin configs, '{attr}' must be unique across all configs"
            raise ImproperConfigurationError(msg)


def _select_default_index(configs: tuple[AlchemyConfig, ...], *, is_async: bool) -> int | None:
    """Return the index of the default config of the given async/sync kind for type-keyed DI registration."""
    matching = [idx for idx, cfg in enumerate(configs) if isinstance(cfg, AsyncAlchemyConfig) is is_async]
    if not matching:
        return None
    if len(matching) == 1:
        return matching[0]
    for idx in matching:
        if configs[idx].bind_key in (None, "default"):
            return idx
    return matching[0]


def _encode_file_object(value: FileObject) -> dict[str, Any]:
    """Serialize a ``FileObject`` into its JSON metadata dictionary."""
    return value.to_dict()


def _resolve_pgproto_uuid_type() -> type[Any] | None:
    """Return ``asyncpg.pgproto.pgproto.UUID`` when ``asyncpg`` is installed, else ``None``."""
    try:
        resolved = import_string("asyncpg.pgproto.pgproto.UUID")
    except ImportError:
        return None
    return resolved if isinstance(resolved, type) else None


def _build_aa_type_encoders() -> dict[Any, Callable[[Any], Any]]:
    """Build default Advanced Alchemy JSON type encoders."""
    encoders: dict[Any, Callable[[Any], Any]] = {FileObject: _encode_file_object}
    if (uuid_utils_type := resolve_uuid_utils_type()) is not None:
        encoders[uuid_utils_type] = str
    if (pgproto_uuid_type := _resolve_pgproto_uuid_type()) is not None:
        encoders[pgproto_uuid_type] = str
    return encoders


def _make_engine_provider(cfg: AlchemyConfig) -> Provider:
    """Create an app-scoped named DI provider returning the SQLAlchemy engine for ``cfg``."""
    engine_type: type[Any] = AsyncEngine if isinstance(cfg, AsyncAlchemyConfig) else Engine

    def _provide_engine() -> Any:
        return cfg.get_engine()

    _provide_engine.__name__ = f"provide_{cfg.engine_dependency_key}"
    return Provider(
        fn=_provide_engine,
        key=cfg.engine_dependency_key,
        scope="app",
        sync_to_thread=False,
        return_type=engine_type,
    )


def _make_type_alias(
    dependency_key: str,
    target_type: type[Any],
    *,
    scope: Literal["app", "request"],
) -> Provider:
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


def _make_session_provider(cfg: AlchemyConfig) -> Provider:
    """Create a request-scoped session provider using ADR-011 teardown and cached sessionmaker."""
    cached: tuple[Any, Any] | None = None
    maker_lock = threading.Lock()

    def _get_session_maker() -> Any:
        nonlocal cached
        current = cfg.session_maker
        snapshot = cached
        if snapshot is not None and snapshot[0] is current:
            return snapshot[1]
        with maker_lock:
            current = cfg.session_maker
            snapshot = cached
            if snapshot is not None and snapshot[0] is current:
                return snapshot[1]
            if current is not None:
                cached = (current, current)
                return current
            maker = cfg.create_session_maker()
            cached = (cfg.session_maker, maker)
            return maker

    if isinstance(cfg, AsyncAlchemyConfig):

        async def _provide_async_session(di_context: DIContext) -> AsyncSession:
            reset_routing_context()
            session = _get_session_maker()()
            try:
                handle = _ActiveSessionHandle(cfg, session)
                di_context.add_teardown(handle.aclose, is_async=True)
            except BaseException:
                await finalize_async_session(session, should_commit=False, logger=logger, close=True)
                raise
            return cast("AsyncSession", session)

        _provide_async_session.__name__ = f"provide_{cfg.session_dependency_key}"
        return Provider(
            fn=_provide_async_session,
            key=cfg.session_dependency_key,
            scope="request",
            return_type=AsyncSession,
        )

    def _provide_sync_session(di_context: DIContext) -> Session:
        reset_routing_context()
        session = _get_session_maker()()
        try:
            handle = _ActiveSessionHandle(cfg, session)
            di_context.add_teardown(handle.close)
        except BaseException:
            finalize_sync_session(session, should_commit=False, logger=logger, close=True)
            raise
        return cast("Session", session)

    _provide_sync_session.__name__ = f"provide_{cfg.session_dependency_key}"
    return Provider(
        fn=_provide_sync_session,
        key=cfg.session_dependency_key,
        scope="request",
        sync_to_thread=False,
        return_type=Session,
    )


def _unwrap_field_type(field_definition: Any) -> Any:
    """Unwrap ``FieldDefinition`` and nested ``typing.Annotated`` layers."""
    candidate = field_definition.annotation if isinstance(field_definition, FieldDefinition) else field_definition
    while get_origin(candidate) is Annotated:
        annotated_args = get_args(candidate)
        if not annotated_args:
            break
        candidate = annotated_args[0]
    return candidate


def _file_object_json_schema() -> dict[str, Any]:
    """Return the OpenAPI 3.1 JSON Schema matching ``FileObject.to_dict()``."""
    return {
        "title": "FileObject",
        "type": "object",
        "properties": {
            "filename": {"type": "string"},
            "content_type": {"type": "string"},
            "size": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
            "last_modified": {"anyOf": [{"type": "number"}, {"type": "null"}]},
            "checksum": {"anyOf": [{"type": "string"}, {"type": "null"}]},
            "etag": {"anyOf": [{"type": "string"}, {"type": "null"}]},
            "version_id": {"anyOf": [{"type": "string"}, {"type": "null"}]},
            "metadata": {"type": "object", "additionalProperties": True},
            "backend": {"anyOf": [{"type": "string"}, {"type": "null"}]},
        },
        "required": ["filename", "content_type"],
    }
