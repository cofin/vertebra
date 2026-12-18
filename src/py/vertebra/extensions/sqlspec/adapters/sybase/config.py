"""SAP ASE / Sybase synchronous and asynchronous SQLSpec adapter configurations."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast
from urllib.parse import parse_qsl, urlparse

from sqlspec.core import StatementConfig

from vertebra.db.adapters.sybase import AsyncSybaseDriver, SybaseConfig, SyncSybaseDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.sybase._typing import (
    SybaseAsyncConnectionContext,
    SybaseAsyncSessionContext,
    SybaseConnectionParams,
    SybaseDriverFeatures,
    SybasePoolParams,
    SybaseSyncConnectionContext,
    SybaseSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.sybase.driver import SybaseAsyncDriver, SybaseSyncDriver
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)
from vertebra.typing import ImproperConfigurationError

__all__ = ("SybaseAsyncConfig", "SybaseSyncConfig")


class _SybaseConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O SAP ASE / Sybase configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_sybase"
    dialect: ClassVar[str] = "sybase"
    _config_cls: ClassVar[type[SybaseConfig]] = SybaseConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.sybase.events",
        "SybaseEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.sybase.litestar",
        "SybaseLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "SybaseConnectionParams": SybaseConnectionParams,
        "SybaseDriverFeatures": SybaseDriverFeatures,
        "SybasePoolParams": SybasePoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "address",
            "connection_string",
            "conninfo",
            "database",
            "db",
            "dsn",
            "host",
            "port",
            "server",
            "url",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "host",
        "port",
        "database",
        "user",
        "password",
        "application_name",
        "charset",
        "packet_size",
        "tls_mode",
        "tls_profile",
        "password_encryption",
        "ca_pem",
        "client_cert_pem",
        "client_key_pem",
        "server_name",
    )
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = (
        "user",
        "password",
        "application_name",
        "charset",
        "packet_size",
        "tls_mode",
        "tls_profile",
        "password_encryption",
        "ca_pem",
        "client_cert_pem",
        "client_key_pem",
        "server_name",
    )
    _URL_QUERY_INHERITED_KEYS: ClassVar[tuple[str, ...]] = (
        "application_name",
        "charset",
        "packet_size",
        "tls_profile",
        "password_encryption",
        "server_name",
    )
    _INHERITED_ALIAS_GUARDS: ClassVar[dict[str, tuple[str, ...]]] = {
        "host": ("server", "address"),
        "database": ("db",),
        "user": ("uid",),
        "password": ("pwd",),
    }

    if TYPE_CHECKING:
        driver_config: SybaseConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: SybaseConfig | SybaseConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: SybaseConnectionParams | SybasePoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: SybaseDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize SAP ASE / Sybase SQLSpec configuration supporting URLs, mappings, and replicas."""
        resolved_cfg, resolved_broker, resolved_share_pool, normalized_conn, features = self._prepare_setup(
            config,
            share_pool=share_pool,
            broker=broker,
            connection_config=connection_config,
            driver_features=driver_features,
            reset_session_on_release=reset_session_on_release,
            kwargs=kwargs,
        )
        self._initialized_conns = InitializedConnections()
        self._user_connection_hook = features.pop("on_connection_create", None)
        cast("Any", super()).__init__(
            resolved_cfg,
            bind_key=bind_key,
            broker=resolved_broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config,
            connection_config=normalized_conn,
            connection_instance=connection_instance,
            migration_config=migration_config,
            driver_features=features,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )
        if self._user_connection_hook is not None:
            self.driver_features["on_connection_create"] = self._user_connection_hook

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this Sybase configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)

        merged_conn: dict[str, Any] = dict(self.connection_config)
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            merged_conn.update(override_conn)

        conn_overrides = overrides.get("connection_config_overrides")
        extra_conn_updates: dict[str, Any] = dict(conn_overrides) if isinstance(conn_overrides, Mapping) else {}
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self.driver_features:
                merged_features[key] = value
            else:
                extra_conn_updates[key] = value

        explicit_conn_keys: set[str] = set(extra_conn_updates)
        if isinstance(override_conn, Mapping):
            explicit_conn_keys.update(override_conn)
        url_override_val = next(
            (
                extra_conn_updates[alias].strip()
                for alias in self._URL_ALIAS_KEYS
                if isinstance(extra_conn_updates.get(alias), str) and extra_conn_updates[alias].strip()
            ),
            None,
        )
        base_cfg = self.driver_config
        if url_override_val is not None:
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for endpoint_key in self._ENDPOINT_KEYS:
                if endpoint_key not in extra_conn_updates:
                    merged_conn.pop(endpoint_key, None)
            url_supplied = self._url_supplied_fields(url_override_val)
            for supplied_key in url_supplied:
                if supplied_key not in explicit_conn_keys:
                    merged_conn.pop(supplied_key, None)
            override_is_sybases = url_override_val.lower().startswith("sybases://")
            for field_key in self._URL_INHERITED_FIELDS:
                alias_guards = self._INHERITED_ALIAS_GUARDS.get(field_key, ())
                if (
                    field_key not in merged_conn
                    and field_key not in extra_conn_updates
                    and field_key not in url_supplied
                    and not any(alias in merged_conn or alias in extra_conn_updates for alias in alias_guards)
                ):
                    base_val = getattr(base_cfg, field_key, None)
                    if base_val is not None:
                        if (
                            field_key == "tls_mode"
                            and override_is_sybases
                            and str(base_val).strip().lower() in {"disable", "prefer"}
                        ):
                            continue
                        merged_conn[field_key] = base_val
        elif any(k in self._ENDPOINT_KEYS for k in extra_conn_updates):
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            self._inherit_endpoint_fields(merged_conn, extra_conn_updates, base_cfg)
        elif not any(k in merged_conn for k in self._ENDPOINT_KEYS):
            self._inherit_endpoint_fields(merged_conn, extra_conn_updates, base_cfg)
        merged_conn.update(extra_conn_updates)

        return cast(
            "Self",
            self._clone_derived_adapter(
                self,
                overrides,
                connection_config=merged_conn,
                driver_features=merged_features,
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return Sybase adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    @classmethod
    def _inherit_endpoint_fields(
        cls,
        merged_conn: dict[str, Any],
        extra_conn_updates: Mapping[str, Any],
        base_cfg: SybaseConfig,
    ) -> None:
        """Populate unset endpoint, auth, and TLS fields in ``merged_conn`` from ``base_cfg``."""
        for field_key in cls._INHERITED_ENDPOINT_FIELDS:
            alias_guards = cls._INHERITED_ALIAS_GUARDS.get(field_key, ())
            if (
                field_key not in merged_conn
                and field_key not in extra_conn_updates
                and not any(alias in merged_conn or alias in extra_conn_updates for alias in alias_guards)
            ):
                base_val = getattr(base_cfg, field_key, None)
                if base_val is not None:
                    merged_conn[field_key] = base_val

    @classmethod
    def _url_supplied_fields(cls, url: str) -> set[str]:
        """Return Sybase config fields explicitly supplied by a replica or override URL."""
        parsed = urlparse(url)
        supplied: set[str] = set()
        if parsed.username is not None:
            supplied.update(("user", "password"))
        elif parsed.password is not None:
            supplied.add("password")
        query_keys = {key for key, _ in parse_qsl(parsed.query, keep_blank_values=True)}
        if "tls_mode" in query_keys or "sslmode" in query_keys:
            supplied.add("tls_mode")
        for key in cls._URL_QUERY_INHERITED_KEYS:
            if key in query_keys:
                supplied.add(key)
        return supplied

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build Sybase replica overrides from endpoint URLs, host shorthand, or explicit mappings."""
        return self._build_endpoint_replica_overrides(spec_input, self._parse_replica_endpoint)

    @classmethod
    def _parse_replica_endpoint(cls, spec_input: str) -> dict[str, Any]:
        """Parse a Sybase replica URL or ``host:port/database`` shorthand into override parameters."""
        endpoint = spec_input.strip()
        if not endpoint:
            msg = "Sybase replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if "://" not in endpoint:
            endpoint = f"sybase://{endpoint}"
        if not endpoint.startswith(("sybase://", "sybases://")):
            msg = "Sybase replica endpoint must use sybase:// or sybases://"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": endpoint}}

    @classmethod
    def _prepare_setup(
        cls,
        config: SybaseConfig | SybaseConnectionParams | str | None,
        *,
        share_pool: bool | None,
        broker: Any,
        connection_config: SybaseConnectionParams | SybasePoolParams | Mapping[str, Any] | None,
        driver_features: SybaseDriverFeatures | Mapping[str, Any] | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[SybaseConfig, Any, bool, dict[str, Any], dict[str, Any]]:
        """Normalize Sybase connection parameters, pool options, and driver feature flags."""
        raw_conn: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            raw_conn.update(config)
        elif isinstance(config, str) and config.strip():
            raw_conn.setdefault("url", config.strip())

        resolved_share_pool = cls._resolve_share_pool(share_pool, raw_conn)

        features: dict[str, Any] = dict(driver_features) if isinstance(driver_features, Mapping) else {}
        if reset_session_on_release is not None:
            features["reset_session_on_release"] = bool(reset_session_on_release)

        filtered_kwargs: dict[str, Any] = {}
        for key, value in kwargs.items():
            if key == "reset_session_on_release":
                features.setdefault("reset_session_on_release", bool(value))
            elif key in cls._POOL_ONLY_KEYS:
                raw_conn[key] = value
            else:
                filtered_kwargs[key] = value
                raw_conn[key] = value

        build_conn = {k: v for k, v in raw_conn.items() if k not in cls._POOL_ONLY_KEYS}
        build_overrides = {k: v for k, v in filtered_kwargs.items() if k not in cls._POOL_ONLY_KEYS}

        explicit_cfg = config if isinstance(config, SybaseConfig) else None
        resolved_cfg, resolved_broker = cls._resolve_engine_config(
            explicit_cfg,
            build_fn=build_connection_config,
            share_pool=resolved_share_pool,
            broker=broker,
            connection_config=build_conn,
            driver_features=features,
            kwargs=build_overrides,
        )
        return resolved_cfg, resolved_broker, resolved_share_pool, raw_conn, features


class SybaseSyncConfig(
    _SybaseConfigMixin,
    SyncAdapterConfig[SybaseConfig, SyncSybaseDriver, SyncSybaseDriver, SybaseSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra ``SyncSybaseDriver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncSybaseDriver
    _driver_cls: ClassVar[type[SyncSybaseDriver]] = SyncSybaseDriver
    driver_type: ClassVar[type[SybaseSyncDriver]] = SybaseSyncDriver
    _connection_context_class: ClassVar[type[Any]] = SybaseSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SybaseSyncSessionContext


class SybaseAsyncConfig(
    _SybaseConfigMixin,
    AsyncAdapterConfig[SybaseConfig, AsyncSybaseDriver, AsyncSybaseDriver, SybaseAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra ``AsyncSybaseDriver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncSybaseDriver
    _driver_cls: ClassVar[type[AsyncSybaseDriver]] = AsyncSybaseDriver
    driver_type: ClassVar[type[SybaseAsyncDriver]] = SybaseAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = SybaseAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SybaseAsyncSessionContext
