"""Vertebra-native Advanced Alchemy async and sync engine configuration classes."""

import copy
from collections.abc import MutableMapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import parse_qsl

from vertebra.db.registry import SCHEME_REGISTRY
from vertebra.extensions.alchemy.storage import ObjectStoreBackend, register_storage_backend
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import ImproperConfigurationError, MissingDependencyError

try:
    from advanced_alchemy.config import EngineConfig as BaseEngineConfig
    from advanced_alchemy.config import RoutingConfig, SQLAlchemyAsyncConfig, SQLAlchemySyncConfig
    from advanced_alchemy.config.routing import EngineConfig as RoutingEngineConfig
    from advanced_alchemy.routing import dispose_session_maker_async, dispose_session_maker_sync
    from advanced_alchemy.types.file_object import storages
    from advanced_alchemy.utils.dataclass import Empty
    from advanced_alchemy.utils.dependencies import should_commit_for_status
except ImportError as exc:
    raise MissingDependencyError(
        "advanced-alchemy",
        install_package="advanced-alchemy",
    ) from exc

if TYPE_CHECKING:
    from sqlalchemy import Engine
    from sqlalchemy.ext.asyncio import AsyncEngine

    from vertebra.storage import AsyncObjectStore, SyncObjectStore

type CommitMode = Literal["manual", "autocommit", "autocommit_include_redirect"]
type AlchemyConfig = AsyncAlchemyConfig | SyncAlchemyConfig

__all__ = (
    "AlchemyConfig",
    "AsyncAlchemyConfig",
    "CommitMode",
    "SyncAlchemyConfig",
    "normalize_alchemy_url",
)


_IMPLICIT_TLS_DEFAULTS: dict[str, tuple[frozenset[str], str]] = {
    "db2s": (frozenset({"tls", "ssl", "security"}), "tls=true"),
    "sybases": (frozenset({"tls_mode", "sslmode"}), "tls_mode=verify-full"),
}

_DISABLED_TLS_QUERY_VALUES: dict[str, dict[str, frozenset[str]]] = {
    "db2s": {
        "tls": frozenset({"false", "0", "no", "off", "disable", "disabled", "none", ""}),
        "ssl": frozenset({"false", "0", "no", "off", "disable", "disabled", "none", ""}),
        "security": frozenset({"none", "plain", "plaintext", "false", "0", "off", "disable", "disabled", ""}),
    },
    "sybases": {
        "tls_mode": frozenset({"disable", "disabled", "none", "false", "0", "off", ""}),
        "sslmode": frozenset({"disable", "disabled", "none", "false", "0", "off", ""}),
    },
}


def normalize_alchemy_url(connection_string: str, *, is_async: bool = True) -> str:
    """Normalize shorthand URLs across registered database configs into canonical `+vtb` / `+vtb_async` dialect URLs."""
    if "://" not in connection_string:
        return connection_string
    scheme, rest = connection_string.split("://", 1)
    if "+" in scheme:
        return connection_string
    lowered = scheme.lower()
    driver_suffix = "+vtb_async" if is_async else "+vtb"
    cfg_cls = SCHEME_REGISTRY.get(lowered)
    if cfg_cls is not None:
        target_engine = "spangres" if lowered == "spangres" else cfg_cls.url_schemes[0]
        if target_engine in _NORMALIZABLE_ENGINES:
            normalized_rest = _preserve_implicit_tls_query(lowered, rest)
            return f"{target_engine}{driver_suffix}://{normalized_rest}"
    return connection_string


@dataclass(repr=False)
class AsyncAlchemyConfig(SQLAlchemyAsyncConfig):
    """Vertebra-native asynchronous Advanced Alchemy configuration."""

    session_dependency_key: str = "db_session"
    engine_dependency_key: str = "db_engine"
    engine_app_state_key: str = "db_engine"
    session_maker_app_state_key: str = "session_maker_class"
    commit_mode: CommitMode = "autocommit"
    extra_commit_statuses: set[int] = field(default_factory=set)
    extra_rollback_statuses: set[int] = field(default_factory=set)
    set_default_exception_handler: bool = True
    foreign_key_error_status_code: int = 409
    normalize_url: bool = True
    broker: Any = None
    storage_backend: Any = None
    storage_key: str = "default"
    _owned_storage_backend: ObjectStoreBackend | None = field(default=None, init=False, repr=False)
    _storage_registered: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        """Validate Vertebra-specific options, normalize URLs, attach broker pool, and initialize base config."""
        _validate_native_config_fields(
            commit_mode=self.commit_mode,
            extra_commit_statuses=self.extra_commit_statuses,
            extra_rollback_statuses=self.extra_rollback_statuses,
            foreign_key_error_status_code=self.foreign_key_error_status_code,
        )
        if self.normalize_url:
            if self.connection_string is not None:
                self.connection_string = normalize_alchemy_url(self.connection_string, is_async=True)
            if self.routing_config is not None:
                self.routing_config = _normalize_routing_config(self.routing_config, is_async=True)
        _guard_and_attach_broker(
            connection_string=self.connection_string,
            routing_config=self.routing_config,
            engine_instance=self.engine_instance,
            engine_config=self.engine_config,
            broker=self.broker,
            is_async=True,
        )
        super().__post_init__()

    def __hash__(self) -> int:
        return super().__hash__()

    def __eq__(self, other: object) -> bool:
        return super().__eq__(other)

    def should_commit(self, status_code: int) -> bool:
        """Return whether an HTTP status code should commit the active transaction."""
        return _should_commit_status(
            self.commit_mode,
            status_code,
            self.extra_commit_statuses,
            self.extra_rollback_statuses,
        )

    async def startup(self, state: MutableMapping[str, Any]) -> None:
        """Initialize engine and session maker, attach them to app state, create tables if enabled, and wire storage."""
        engine = self.get_engine()
        session_maker = self.create_session_maker()
        state[self.engine_app_state_key] = engine
        state[self.session_maker_app_state_key] = session_maker
        if self.create_all and self.metadata is not None:
            async with engine.begin() as conn:
                await conn.run_sync(self.metadata.create_all)
        if self.storage_backend is not None and not self._storage_registered:
            self._owned_storage_backend = _register_config_storage(self.storage_backend, self.storage_key)
            self._storage_registered = True

    async def shutdown(self, state: MutableMapping[str, Any]) -> None:
        """Dispose session maker and engine, close owned storage backend, and clear app state keys."""
        state.pop(self.session_maker_app_state_key, None)
        state.pop(self.engine_app_state_key, None)
        session_maker = self.session_maker
        engine = self.engine_instance
        owned_backend = self._owned_storage_backend
        self._owned_storage_backend = None
        self._storage_registered = False
        try:
            if session_maker is not None:
                await dispose_session_maker_async(session_maker)
        finally:
            try:
                if engine is not None:
                    await engine.dispose()
            finally:
                if owned_backend is not None:
                    await owned_backend.aclose()


@dataclass(repr=False)
class SyncAlchemyConfig(SQLAlchemySyncConfig):
    """Vertebra-native synchronous Advanced Alchemy configuration."""

    session_dependency_key: str = "db_session"
    engine_dependency_key: str = "db_engine"
    engine_app_state_key: str = "db_engine"
    session_maker_app_state_key: str = "session_maker_class"
    commit_mode: CommitMode = "autocommit"
    extra_commit_statuses: set[int] = field(default_factory=set)
    extra_rollback_statuses: set[int] = field(default_factory=set)
    set_default_exception_handler: bool = True
    foreign_key_error_status_code: int = 409
    normalize_url: bool = True
    broker: Any = None
    storage_backend: Any = None
    storage_key: str = "default"
    _owned_storage_backend: ObjectStoreBackend | None = field(default=None, init=False, repr=False)
    _storage_registered: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        """Validate Vertebra-specific options, normalize URLs, attach broker pool, and initialize base config."""
        _validate_native_config_fields(
            commit_mode=self.commit_mode,
            extra_commit_statuses=self.extra_commit_statuses,
            extra_rollback_statuses=self.extra_rollback_statuses,
            foreign_key_error_status_code=self.foreign_key_error_status_code,
        )
        if self.normalize_url:
            if self.connection_string is not None:
                self.connection_string = normalize_alchemy_url(self.connection_string, is_async=False)
            if self.routing_config is not None:
                self.routing_config = _normalize_routing_config(self.routing_config, is_async=False)
        _guard_and_attach_broker(
            connection_string=self.connection_string,
            routing_config=self.routing_config,
            engine_instance=self.engine_instance,
            engine_config=self.engine_config,
            broker=self.broker,
            is_async=False,
        )
        super().__post_init__()

    def __hash__(self) -> int:
        return super().__hash__()

    def __eq__(self, other: object) -> bool:
        return super().__eq__(other)

    def should_commit(self, status_code: int) -> bool:
        """Return whether an HTTP status code should commit the active transaction."""
        return _should_commit_status(
            self.commit_mode,
            status_code,
            self.extra_commit_statuses,
            self.extra_rollback_statuses,
        )

    def startup(self, state: MutableMapping[str, Any]) -> None:
        """Initialize engine and session maker, attach them to app state, create tables if enabled, and wire storage."""
        engine = self.get_engine()
        session_maker = self.create_session_maker()
        state[self.engine_app_state_key] = engine
        state[self.session_maker_app_state_key] = session_maker
        if self.create_all and self.metadata is not None:
            with engine.begin() as conn:
                self.metadata.create_all(bind=conn)
        if self.storage_backend is not None and not self._storage_registered:
            self._owned_storage_backend = _register_config_storage(self.storage_backend, self.storage_key)
            self._storage_registered = True

    def shutdown(self, state: MutableMapping[str, Any]) -> None:
        """Dispose session maker and engine, close owned storage backend, and clear app state keys."""
        state.pop(self.session_maker_app_state_key, None)
        state.pop(self.engine_app_state_key, None)
        session_maker = self.session_maker
        engine = self.engine_instance
        owned_backend = self._owned_storage_backend
        self._owned_storage_backend = None
        self._storage_registered = False
        try:
            if session_maker is not None:
                dispose_session_maker_sync(session_maker)
        finally:
            try:
                if engine is not None:
                    engine.dispose()
            finally:
                if owned_backend is not None:
                    owned_backend.close()


_VALID_COMMIT_MODES: frozenset[str] = frozenset({"manual", "autocommit", "autocommit_include_redirect"})
_NORMALIZABLE_ENGINES: frozenset[str] = frozenset(
    {
        "postgresql",
        "mysql",
        "sqlite",
        "oracle",
        "mssql",
        "duckdb",
        "bigquery",
        "spanner",
        "spangres",
        "db2",
        "sybase",
        "databricks",
    }
)


def _validate_native_config_fields(
    *,
    commit_mode: str,
    extra_commit_statuses: set[int],
    extra_rollback_statuses: set[int],
    foreign_key_error_status_code: int,
) -> None:
    """Validate Vertebra-native commit mode, status sets, and foreign-key error status."""
    if commit_mode not in _VALID_COMMIT_MODES:
        msg = f"Unsupported commit_mode {commit_mode!r}; expected one of {sorted(_VALID_COMMIT_MODES)}"
        raise ImproperConfigurationError(msg)
    overlap = extra_commit_statuses & extra_rollback_statuses
    if overlap:
        msg = f"extra_commit_statuses and extra_rollback_statuses must not overlap: {sorted(overlap)}"
        raise ImproperConfigurationError(msg)
    if isinstance(foreign_key_error_status_code, bool) or not (400 <= foreign_key_error_status_code <= 599):
        msg = (
            f"foreign_key_error_status_code must be an HTTP 4xx/5xx status code, got {foreign_key_error_status_code!r}"
        )
        raise ImproperConfigurationError(msg)


def _should_commit_status(
    commit_mode: CommitMode,
    status_code: int,
    extra_commit_statuses: set[int],
    extra_rollback_statuses: set[int],
) -> bool:
    """Evaluate autocommit eligibility with explicit commit and rollback status overrides."""
    if status_code in extra_rollback_statuses:
        return False
    return should_commit_for_status(commit_mode, status_code) or status_code in extra_commit_statuses


def _normalize_routing_entry(
    entry: str | RoutingEngineConfig,
    *,
    is_async: bool,
) -> tuple[str | RoutingEngineConfig, bool]:
    """Normalize a single RoutingConfig engine string or EngineConfig entry and report whether it changed."""
    if isinstance(entry, str):
        normalized_url = normalize_alchemy_url(entry, is_async=is_async)
        return normalized_url, normalized_url != entry
    normalized_url = normalize_alchemy_url(entry.connection_string, is_async=is_async)
    if normalized_url == entry.connection_string:
        return entry, False
    copied = copy.copy(entry)
    copied.connection_string = normalized_url
    return copied, True


def _normalize_routing_config(routing_config: RoutingConfig, *, is_async: bool) -> RoutingConfig:
    """Return routing_config unchanged when no URLs need rewriting, or a shallow copy with normalized URLs."""
    changed = False
    new_primary = routing_config.primary_connection_string
    if new_primary is not None:
        normalized_primary = normalize_alchemy_url(new_primary, is_async=is_async)
        if normalized_primary != new_primary:
            new_primary = normalized_primary
            changed = True

    new_replicas: list[str | RoutingEngineConfig] = []
    for item in routing_config.read_replicas:
        norm_item, item_changed = _normalize_routing_entry(item, is_async=is_async)
        new_replicas.append(norm_item)
        if item_changed:
            changed = True

    new_engines: dict[str, list[str | RoutingEngineConfig]] = {}
    for group_name, entries in routing_config.engines.items():
        norm_entries: list[str | RoutingEngineConfig] = []
        for item in entries:
            norm_item, item_changed = _normalize_routing_entry(item, is_async=is_async)
            norm_entries.append(norm_item)
            if item_changed:
                changed = True
        new_engines[group_name] = norm_entries

    if not changed:
        return routing_config

    normalized = copy.copy(routing_config)
    normalized.primary_connection_string = new_primary
    normalized.read_replicas = new_replicas
    normalized.engines = new_engines
    return normalized


def _collect_routing_urls(routing_config: RoutingConfig) -> list[str]:
    """Collect all distinct connection URLs configured on a RoutingConfig."""
    urls: list[str] = []
    seen: set[str] = set()

    def _record(raw: str | RoutingEngineConfig | None) -> None:
        if raw is None:
            return
        candidate = raw if isinstance(raw, str) else raw.connection_string
        if candidate and candidate not in seen:
            seen.add(candidate)
            urls.append(candidate)

    _record(routing_config.primary_connection_string)
    for item in routing_config.read_replicas:
        _record(item)
    for entries in routing_config.engines.values():
        for item in entries:
            _record(item)
    return urls


def _has_multi_url_routing(routing_config: RoutingConfig | None) -> bool:
    """Return True when routing_config declares more than one distinct engine URL or multiple engine entries."""
    if routing_config is None:
        return False
    distinct_urls = _collect_routing_urls(routing_config)
    if len(distinct_urls) > 1:
        return True
    total_entries = sum(len(entries) for entries in routing_config.engines.values())
    return total_entries > 1


def _guard_and_attach_broker(
    *,
    connection_string: str | None,
    routing_config: RoutingConfig | None,
    engine_instance: "Engine | AsyncEngine | None",
    engine_config: BaseEngineConfig,
    broker: Any,
    is_async: bool,
) -> None:
    """Reject single-URL broker attachment on multi-URL routing configs and wire poolclass/connect_args otherwise."""
    if broker is None:
        return
    if _has_multi_url_routing(routing_config):
        msg = (
            "Single-URL broker pool attachment is not supported with multi-URL routing_config; "
            "configure per-engine pools or use a single-URL configuration"
        )
        raise ImproperConfigurationError(msg)
    if engine_instance is not None:
        return

    probe_url = connection_string or ""
    if not probe_url and routing_config is not None:
        urls = _collect_routing_urls(routing_config)
        probe_url = urls[0] if urls else ""

    pool_cls = AsyncBrokerPool if is_async else SyncBrokerPool
    if engine_config.poolclass is Empty:
        engine_config.poolclass = pool_cls.bind_class(broker=broker, url=probe_url)
    scheme = probe_url.split("://", 1)[0].lower() if "://" in probe_url else ""
    if any(marker in scheme for marker in ("+vtb", "+vertebra")):
        existing_args = engine_config.connect_args if isinstance(engine_config.connect_args, dict) else {}
        connect_args: dict[str, object] = dict(existing_args)
        if probe_url:
            connect_args.setdefault("url", probe_url)
        if "broker" not in connect_args:
            connect_args["broker"] = broker
            connect_args.setdefault("lease_managed", True)
        engine_config.connect_args = connect_args


def _register_config_storage(
    storage_backend: "ObjectStoreBackend | SyncObjectStore | AsyncObjectStore | str",
    storage_key: str,
) -> ObjectStoreBackend | None:
    """Register storage_backend in Advanced Alchemy's storages registry and return it if owned by this config."""
    if isinstance(storage_backend, ObjectStoreBackend):
        for existing_key in storages.registered_backends():
            if storages.get_backend(existing_key) is storage_backend and existing_key != storage_key:
                msg = f"StorageBackend is already registered under key {existing_key!r}"
                raise ValueError(msg)
        storage_backend.key = storage_key
        storages.register_backend(storage_backend)
        return None
    return register_storage_backend(storage_backend, key=storage_key)


def _preserve_implicit_tls_query(lowered_scheme: str, rest: str) -> str:
    """Append implicit TLS query parameters when rewriting ``db2s://`` or ``sybases://`` URLs."""
    rule = _IMPLICIT_TLS_DEFAULTS.get(lowered_scheme)
    if rule is None:
        return rest
    guarded_keys, default_param = rule
    disabled_values = _DISABLED_TLS_QUERY_VALUES.get(lowered_scheme, {})
    base_and_query, sep_frag, fragment = rest.partition("#")
    authority_and_path, _, query = base_and_query.partition("?")
    query_pairs = (
        [(key.lower(), value.strip().lower()) for key, value in parse_qsl(query, keep_blank_values=True)]
        if query
        else []
    )
    for key, value in query_pairs:
        disallowed = disabled_values.get(key)
        if disallowed is not None and value in disallowed:
            msg = f"{lowered_scheme}:// URLs require TLS and cannot disable it via {key}={value!r}"
            raise ImproperConfigurationError(msg)
    query_keys = {key for key, _ in query_pairs}
    if not query_keys.isdisjoint(guarded_keys):
        return rest
    trimmed_query = query.rstrip("&")
    updated_query = f"{trimmed_query}&{default_param}" if trimmed_query else default_param
    fragment_suffix = f"#{fragment}" if sep_frag else ""
    return f"{authority_and_path}?{updated_query}{fragment_suffix}"
