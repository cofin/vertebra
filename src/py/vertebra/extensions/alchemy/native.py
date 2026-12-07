"""Native Vertebra AlchemyPlugin implementing InitPlugin, CLIPlugin, and OpenAPISchemaPlugin."""

from __future__ import annotations

import asyncio
import copy
import importlib.util
import inspect
import logging
import sys
import threading
from collections.abc import AsyncGenerator, Callable, Generator, MutableMapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, cast, get_args, get_origin

import anyio.to_thread

from vertebra._vertebra import Request, Response
from vertebra.extensions.alchemy.config import (
    AlchemyAsyncConfig,
    AlchemyConfig,
    AlchemySyncConfig,
)
from vertebra.extensions.alchemy.exceptions import create_repository_exception_handler
from vertebra.framework._plugins import CLIPlugin, FieldDefinition, InitPlugin, OpenAPISchemaPlugin
from vertebra.framework.di import Dependency, Provider
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers._schema import resolve_uuid_utils_type

try:
    from advanced_alchemy.config import SQLAlchemyAsyncConfig, SQLAlchemySyncConfig
    from advanced_alchemy.exceptions import RepositoryError
    from advanced_alchemy.routing import reset_routing_context
    from advanced_alchemy.types.file_object import FileObject
    from advanced_alchemy.utils.dependencies import (
        CursorDefaults,
        finalize_async_session,
        finalize_sync_session,
        finalize_sync_session_async,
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
    import click

    from vertebra.framework._app import Vertebra
    from vertebra.framework._config import AppConfig
    from vertebra.server._responses import _AsyncErrorStub

__all__ = ("AlchemyPlugin",)

logger = logging.getLogger(__name__)


class AlchemyPlugin(InitPlugin, CLIPlugin, OpenAPISchemaPlugin):
    """Native Vertebra plugin wiring Advanced Alchemy configs, DI, session lifecycle, OpenAPI, and CLI."""

    __slots__ = (
        "_active_sessions",
        "_app",
        "_app_state_fallback",
        "_background_tasks",
        "_configs",
        "_cursor_defaults",
        "_lock",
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
        self._lock: threading.Lock = threading.Lock()
        self._active_sessions: tuple[dict[int, Any], ...] = tuple({} for _ in self._configs)
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._app: Vertebra | None = None
        self._app_state_fallback: MutableMapping[str, Any] = {}

    @property
    def config(self) -> tuple[AlchemyConfig, ...]:
        """Tuple of normalized ``AlchemyAsyncConfig`` and ``AlchemySyncConfig`` instances."""
        return self._configs

    @property
    def cursor_defaults(self) -> CursorDefaults:
        """Application-wide cursor pagination defaults resolved across configured engines."""
        return self._cursor_defaults

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register state, encoders, lifecycle hooks, DI providers, session hooks, and RFC 9457 handlers."""
        self._app_state_fallback = app_config.state
        app_config.state["alchemy_plugin"] = self
        if self._bind_app not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._bind_app)

        aa_encoders = _build_aa_type_encoders()
        app_config.type_encoders = {**aa_encoders, **app_config.type_encoders}

        app_config.on_startup.append(self._startup)
        app_config.on_shutdown.append(self._shutdown)

        default_async_idx = _select_default_index(self._configs, is_async=True)
        default_sync_idx = _select_default_index(self._configs, is_async=False)

        configure_exc_handler = False
        fk_status_code = 409

        for idx, cfg in enumerate(self._configs):
            if cfg.set_default_exception_handler:
                if not configure_exc_handler:
                    fk_status_code = cfg.foreign_key_error_status_code
                configure_exc_handler = True

            is_async = isinstance(cfg, AlchemyAsyncConfig)
            is_default_kind = idx == (default_async_idx if is_async else default_sync_idx)
            active_bucket = self._active_sessions[idx]

            engine_provider = _make_engine_provider(cfg)
            app_config.dependencies.setdefault(cfg.engine_dependency_key, engine_provider)
            if is_default_kind:
                engine_type: type[Any] = AsyncEngine if is_async else Engine
                app_config.dependencies.setdefault(
                    engine_type,
                    _make_engine_type_alias(cfg.engine_dependency_key, engine_type),
                )

            session_provider = _make_session_provider(
                cfg,
                active_sessions=active_bucket,
                lock=self._lock,
            )
            app_config.dependencies.setdefault(cfg.session_dependency_key, session_provider)
            if is_default_kind:
                session_type: type[Any] = AsyncSession if is_async else Session
                app_config.dependencies.setdefault(
                    session_type,
                    _make_session_type_alias(cfg.session_dependency_key, session_type),
                )

            before_send_hook = _make_before_send_hook(
                cfg,
                active_sessions=active_bucket,
                lock=self._lock,
                background_tasks=self._background_tasks,
            )
            after_exc_hook = _make_after_exception_hook(
                cfg,
                active_sessions=active_bucket,
                lock=self._lock,
            )
            app_config.before_send.append(before_send_hook)
            app_config.after_exception.append(after_exc_hook)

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

    def on_cli_init(self, cli: click.Group) -> None:
        """Mount the ``vtb db`` Advanced Alchemy command group on the root CLI."""
        cli.add_command(ensure_module("vertebra.extensions.alchemy.cli").db_group)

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

    def _bind_app(self, app: Vertebra) -> None:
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
            if isinstance(cfg, AlchemyAsyncConfig):
                await cfg.startup(state)
            else:
                cfg.startup(state)

    async def _shutdown(self) -> None:
        """Roll back any lingering active sessions and dispose all configured engines."""
        state = self._resolve_state()
        for idx, cfg in enumerate(self._configs):
            bucket = self._active_sessions[idx]
            with self._lock:
                lingering = list(bucket.values())
                bucket.clear()
            for session in lingering:
                if isinstance(cfg, AlchemyAsyncConfig):
                    await finalize_async_session(session, should_commit=False, logger=logger, close=True)
                else:
                    await finalize_sync_session_async(
                        session,
                        should_commit=False,
                        logger=logger,
                        run_sync=anyio.to_thread.run_sync,
                        close=True,
                    )

        for cfg in reversed(self._configs):
            if isinstance(cfg, AlchemyAsyncConfig):
                await cfg.shutdown(state)
            else:
                cfg.shutdown(state)


def _adapt_base_config(config: object) -> AlchemyConfig:
    """Return an AlchemyAsyncConfig or AlchemySyncConfig, adapting base Advanced Alchemy configs in place."""
    if isinstance(config, (AlchemyAsyncConfig, AlchemySyncConfig)):
        return config
    if isinstance(config, SQLAlchemyAsyncConfig):
        target_cls: Callable[..., AlchemyConfig] = AlchemyAsyncConfig
    elif isinstance(config, SQLAlchemySyncConfig):
        target_cls = AlchemySyncConfig
    else:
        msg = (
            f"Expected AlchemyAsyncConfig, AlchemySyncConfig, SQLAlchemyAsyncConfig, or SQLAlchemySyncConfig, "
            f"got {type(config).__name__!r}"
        )
        raise ImproperConfigurationError(msg)

    has_routing = config.routing_config is not None
    has_engine = config.engine_instance is not None
    conn_str = None if (has_routing or has_engine) else config.connection_string
    extra: dict[str, Any] = {
        "create_engine_callable": config.create_engine_callable,
        "session_config": copy.copy(config.session_config),
        "session_maker_class": config.session_maker_class,
        "connection_string": conn_str,
        "engine_config": copy.copy(config.engine_config),
        "session_maker": config.session_maker,
        "engine_instance": config.engine_instance,
        "create_all": config.create_all,
        "metadata": config.metadata,
        "bind_key": config.bind_key,
        "enable_touch_updated_timestamp_listener": config.enable_touch_updated_timestamp_listener,
        "enable_file_object_listener": config.enable_file_object_listener,
        "file_object_raise_on_error": config.file_object_raise_on_error,
        "cache_config": config.cache_config,
        "cache_manager": config.cache_manager,
        "pagination_cursor_secret": config.pagination_cursor_secret,
        "pagination_cursor_ttl": config.pagination_cursor_ttl,
        "pagination_cursor_encrypted": config.pagination_cursor_encrypted,
        "encryption_key": config.encryption_key,
        "alembic_config": copy.copy(config.alembic_config),
        "routing_config": config.routing_config,
        "normalize_url": False,
    }
    for attr in (
        "session_dependency_key",
        "engine_dependency_key",
        "engine_app_state_key",
        "session_maker_app_state_key",
        "set_default_exception_handler",
    ):
        value = getattr(config, attr, None)
        if value is not None:
            extra[attr] = value
    return target_cls(**extra)


def _validate_multi_config(configs: tuple[AlchemyConfig, ...]) -> None:
    """Ensure multi-config registrations define unique dependency keys and bind keys."""
    if len(configs) <= 1:
        return
    session_keys = {cfg.session_dependency_key for cfg in configs}
    engine_keys = {cfg.engine_dependency_key for cfg in configs}
    bind_keys = {cfg.bind_key for cfg in configs}
    if len(session_keys) != len(configs):
        msg = "When configuring multiple AlchemyPlugin configs, 'session_dependency_key' must be unique across all configs"
        raise ImproperConfigurationError(msg)
    if len(engine_keys) != len(configs):
        msg = (
            "When configuring multiple AlchemyPlugin configs, 'engine_dependency_key' must be unique across all configs"
        )
        raise ImproperConfigurationError(msg)
    if len(bind_keys) != len(configs):
        msg = "When configuring multiple AlchemyPlugin configs, 'bind_key' must be unique across all configs"
        raise ImproperConfigurationError(msg)


def _select_default_index(configs: tuple[AlchemyConfig, ...], *, is_async: bool) -> int | None:
    """Return the index of the default config of the given async/sync kind for type-keyed DI registration."""
    matching = [idx for idx, cfg in enumerate(configs) if isinstance(cfg, AlchemyAsyncConfig) is is_async]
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
    loaded = sys.modules.get("asyncpg.pgproto.pgproto")
    if loaded is not None:
        return cast("type[Any] | None", getattr(loaded, "UUID", None))
    try:
        spec = importlib.util.find_spec("asyncpg.pgproto.pgproto")
    except (ImportError, ModuleNotFoundError, ValueError):
        return None
    if spec is None or spec.loader is None:
        return None
    module_name = spec.name
    try:
        __import__(module_name)
    except ImportError:
        return None
    mod = sys.modules.get(module_name)
    return cast("type[Any] | None", getattr(mod, "UUID", None)) if mod is not None else None


def _build_aa_type_encoders() -> dict[Any, Callable[[Any], Any]]:
    """Build default Advanced Alchemy JSON type encoders."""
    encoders: dict[Any, Callable[[Any], Any]] = {
        FileObject: _encode_file_object,
    }
    uuid_utils_type = resolve_uuid_utils_type()
    if uuid_utils_type is not None:
        encoders[uuid_utils_type] = str
    pgproto_uuid_type = _resolve_pgproto_uuid_type()
    if pgproto_uuid_type is not None:
        encoders[pgproto_uuid_type] = str
    return encoders


def _make_engine_provider(cfg: AlchemyConfig) -> Provider:
    """Create an app-scoped named DI provider returning the SQLAlchemy engine for ``cfg``."""
    engine_type: type[Any] = AsyncEngine if isinstance(cfg, AlchemyAsyncConfig) else Engine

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


def _make_engine_type_alias(engine_dependency_key: str, engine_type: type[Any]) -> Provider:
    """Create an app-scoped type-keyed provider delegating to the named engine provider."""
    annotation: Any = Annotated[engine_type, Dependency(key=engine_dependency_key)]

    def _provide_engine_by_type(engine: Any) -> Any:
        return engine

    sig = inspect.Signature(
        parameters=[
            inspect.Parameter(
                name="engine",
                kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                annotation=annotation,
            )
        ],
        return_annotation=engine_type,
    )
    _provide_engine_by_type.__name__ = f"provide_{engine_type.__name__}"
    _provide_engine_by_type.__annotations__ = {"engine": annotation, "return": engine_type}
    return Provider(
        fn=_provide_engine_by_type,
        key=engine_type,
        scope="app",
        sync_to_thread=False,
        signature=sig,
        return_type=engine_type,
    )


def _make_session_provider(
    cfg: AlchemyConfig,
    *,
    active_sessions: dict[int, Any],
    lock: threading.Lock,
) -> Provider:
    """Create a request-scoped dual HTTP and non-HTTP session generator provider for ``cfg``."""
    if isinstance(cfg, AlchemyAsyncConfig):

        async def _provide_async_session(
            request: Request | None = None,
        ) -> AsyncGenerator[AsyncSession, None]:
            reset_routing_context()
            session_maker = cfg.create_session_maker()
            session = session_maker()
            if request is None:
                should_commit = cfg.commit_mode != "manual"
                try:
                    yield session
                except BaseException:
                    await finalize_async_session(session, should_commit=False, logger=logger, close=True)
                    raise
                else:
                    await finalize_async_session(session, should_commit=should_commit, logger=logger, close=True)
                return

            req_id = request.request_id
            with lock:
                active_sessions[req_id] = session
            try:
                yield session
            except BaseException:
                with lock:
                    tracked = active_sessions.pop(req_id, None)
                if tracked is not None:
                    await finalize_async_session(tracked, should_commit=False, logger=logger, close=True)
                raise

        _provide_async_session.__name__ = f"provide_{cfg.session_dependency_key}"
        return Provider(
            fn=_provide_async_session,
            key=cfg.session_dependency_key,
            scope="request",
            return_type=AsyncSession,
        )

    def _provide_sync_session(
        request: Request | None = None,
    ) -> Generator[Session, None, None]:
        reset_routing_context()
        session_maker = cfg.create_session_maker()
        session = session_maker()
        if request is None:
            should_commit = cfg.commit_mode != "manual"
            try:
                yield session
            except BaseException:
                finalize_sync_session(session, should_commit=False, logger=logger, close=True)
                raise
            else:
                finalize_sync_session(session, should_commit=should_commit, logger=logger, close=True)
            return

        req_id = request.request_id
        with lock:
            active_sessions[req_id] = session
        try:
            yield session
        except BaseException:
            with lock:
                tracked = active_sessions.pop(req_id, None)
            if tracked is not None:
                finalize_sync_session(tracked, should_commit=False, logger=logger, close=True)
            raise

    _provide_sync_session.__name__ = f"provide_{cfg.session_dependency_key}"
    return Provider(
        fn=_provide_sync_session,
        key=cfg.session_dependency_key,
        scope="request",
        sync_to_thread=False,
        return_type=Session,
    )


def _make_session_type_alias(session_dependency_key: str, session_type: type[Any]) -> Provider:
    """Create a request-scoped type-keyed provider delegating to the named session provider."""
    annotation: Any = Annotated[session_type, Dependency(key=session_dependency_key)]

    def _provide_session_by_type(session: Any) -> Any:
        return session

    sig = inspect.Signature(
        parameters=[
            inspect.Parameter(
                name="session",
                kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                annotation=annotation,
            )
        ],
        return_annotation=session_type,
    )
    _provide_session_by_type.__name__ = f"provide_{session_type.__name__}"
    _provide_session_by_type.__annotations__ = {"session": annotation, "return": session_type}
    return Provider(
        fn=_provide_session_by_type,
        key=session_type,
        scope="request",
        sync_to_thread=False,
        signature=sig,
        return_type=session_type,
    )


def _make_before_send_hook(
    cfg: AlchemyConfig,
    *,
    active_sessions: dict[int, Any],
    lock: threading.Lock,
    background_tasks: set[asyncio.Task[Any]],
) -> Callable[[Response, Request | _AsyncErrorStub], Any]:
    """Create an async before_send hook with an ``on_direct_submit`` completion callback."""
    is_async = isinstance(cfg, AlchemyAsyncConfig)

    async def _before_send(response: Response, request: Request | _AsyncErrorStub) -> Response:
        req_id = request.request_id
        with lock:
            session = active_sessions.pop(req_id, None)
        if session is None:
            return response
        status = int(getattr(response, "status", 200))
        should_commit = cfg.should_commit(status)
        if is_async:
            await finalize_async_session(session, should_commit=should_commit, logger=logger, close=True)
        else:
            await finalize_sync_session_async(
                session,
                should_commit=should_commit,
                logger=logger,
                run_sync=anyio.to_thread.run_sync,
                close=True,
            )
        return response

    def _on_direct_submit(request: Request | _AsyncErrorStub, status_code: int) -> None:
        req_id = request.request_id
        with lock:
            session = active_sessions.pop(req_id, None)
        if session is None:
            return
        should_commit = cfg.should_commit(status_code)
        if not is_async:
            finalize_sync_session(session, should_commit=should_commit, logger=logger, close=True)
            return
        coro = finalize_async_session(session, should_commit=should_commit, logger=logger, close=True)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(coro)
            return
        task = loop.create_task(coro)
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)

    cast("Any", _before_send).on_direct_submit = _on_direct_submit
    return _before_send


def _make_after_exception_hook(
    cfg: AlchemyConfig,
    *,
    active_sessions: dict[int, Any],
    lock: threading.Lock,
) -> Callable[[Exception, Request | _AsyncErrorStub], Any]:
    """Create an async after_exception hook rolling back and closing any un-finalized request session."""
    is_async = isinstance(cfg, AlchemyAsyncConfig)

    async def _after_exception(exc: Exception, request: Request | _AsyncErrorStub) -> None:
        _ = exc
        req_id = request.request_id
        with lock:
            session = active_sessions.pop(req_id, None)
        if session is None:
            return
        if is_async:
            await finalize_async_session(session, should_commit=False, logger=logger, close=True)
        else:
            await finalize_sync_session_async(
                session,
                should_commit=False,
                logger=logger,
                run_sync=anyio.to_thread.run_sync,
                close=True,
            )

    return _after_exception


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
