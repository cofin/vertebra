"""Databricks SQL synchronous and asynchronous SQLSpec adapter configurations."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast
from urllib.parse import parse_qs, urlparse

from sqlspec.core import StatementConfig

from vertebra.db.adapters.databricks import (
    AsyncDatabricksDriver,
    DatabricksConfig,
    SyncDatabricksDriver,
)
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.databricks._typing import (
    DatabricksAsyncConnectionContext,
    DatabricksAsyncSessionContext,
    DatabricksConnectionParams,
    DatabricksDriverFeatures,
    DatabricksPoolParams,
    DatabricksSyncConnectionContext,
    DatabricksSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.databricks.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.databricks.driver import (
    DatabricksAsyncDriver,
    DatabricksSyncDriver,
)
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)
from vertebra.typing import ImproperConfigurationError

__all__ = ("DatabricksAsyncConfig", "DatabricksSyncConfig")


class _DatabricksConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O Databricks configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_databricks"
    dialect: ClassVar[str] = "databricks"
    _config_cls: ClassVar[type[DatabricksConfig]] = DatabricksConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.databricks.events",
        "DatabricksEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.databricks.litestar",
        "DatabricksLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "DatabricksConnectionParams": DatabricksConnectionParams,
        "DatabricksDriverFeatures": DatabricksDriverFeatures,
        "DatabricksPoolParams": DatabricksPoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "connection_string",
            "conninfo",
            "dsn",
            "host",
            "http_path",
            "server_hostname",
            "url",
            "warehouse_id",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "catalog",
        "schema",
        "token",
        "client_id",
        "client_secret",
        "oauth_scope",
        "config_file",
        "config_profile",
        "cli_provider",
        "auth_type",
        "token_provider",
        "protocol",
        "disposition",
        "ca_pem",
        "user_agent",
    )
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = _INHERITED_ENDPOINT_FIELDS
    _URL_QUERY_INHERITED_KEYS: ClassVar[tuple[str, ...]] = (
        "protocol",
        "disposition",
        "auth_type",
        "cli_provider",
        "config_profile",
    )
    _INHERITED_ALIAS_GUARDS: ClassVar[dict[str, tuple[str, ...]]] = {
        "token": ("access_token",),
        "token_provider": ("credentials_provider",),
    }

    if TYPE_CHECKING:
        driver_config: DatabricksConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: DatabricksConfig | DatabricksConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: DatabricksConnectionParams | DatabricksPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: DatabricksDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Databricks SQLSpec configuration supporting URLs, param dicts, and replicas."""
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
        """Clone this Databricks configuration with non-mutating connection or feature overrides."""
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
            for field_key in self._URL_INHERITED_FIELDS:
                guarded_aliases = self._INHERITED_ALIAS_GUARDS.get(field_key, ())
                if (
                    field_key not in merged_conn
                    and field_key not in extra_conn_updates
                    and field_key not in url_supplied
                    and not any(alias in merged_conn or alias in extra_conn_updates for alias in guarded_aliases)
                ):
                    base_val = getattr(base_cfg, field_key, None)
                    if base_val is not None:
                        merged_conn[field_key] = base_val
        elif any(k in self._ENDPOINT_KEYS for k in extra_conn_updates):
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            self._inherit_endpoint_fields(merged_conn, extra_conn_updates, base_cfg)
        elif not any(k in merged_conn for k in self._ENDPOINT_KEYS):
            self._inherit_endpoint_fields(merged_conn, extra_conn_updates, base_cfg)
        for field_key, guarded_aliases in self._INHERITED_ALIAS_GUARDS.items():
            if field_key not in extra_conn_updates and any(alias in extra_conn_updates for alias in guarded_aliases):
                merged_conn.pop(field_key, None)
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
        """Return Databricks adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    @classmethod
    def _inherit_endpoint_fields(
        cls,
        merged_conn: dict[str, Any],
        extra_conn_updates: Mapping[str, Any],
        base_cfg: DatabricksConfig,
    ) -> None:
        """Populate unset host, path/warehouse, auth, catalog, and protocol fields from ``base_cfg``."""
        if (
            "host" not in extra_conn_updates
            and "server_hostname" not in extra_conn_updates
            and "host" not in merged_conn
            and "server_hostname" not in merged_conn
            and base_cfg.host
        ):
            merged_conn["host"] = base_cfg.host
        if "warehouse_id" in extra_conn_updates and "http_path" not in extra_conn_updates:
            merged_conn.pop("http_path", None)
        elif "http_path" in extra_conn_updates and "warehouse_id" not in extra_conn_updates:
            merged_conn.pop("warehouse_id", None)
        elif (
            "http_path" not in extra_conn_updates
            and "warehouse_id" not in extra_conn_updates
            and "http_path" not in merged_conn
            and "warehouse_id" not in merged_conn
        ):
            if base_cfg.http_path:
                merged_conn["http_path"] = base_cfg.http_path
            elif base_cfg.warehouse_id:
                merged_conn["warehouse_id"] = base_cfg.warehouse_id
        for field_key in cls._INHERITED_ENDPOINT_FIELDS:
            guarded_aliases = cls._INHERITED_ALIAS_GUARDS.get(field_key, ())
            if (
                field_key not in merged_conn
                and field_key not in extra_conn_updates
                and not any(alias in merged_conn or alias in extra_conn_updates for alias in guarded_aliases)
            ):
                base_val = getattr(base_cfg, field_key, None)
                if base_val is not None:
                    merged_conn[field_key] = base_val

    @classmethod
    def _url_supplied_fields(cls, url: str) -> set[str]:
        """Return Databricks config fields explicitly supplied by a replica or override URL."""
        raw_scheme, sep, rest = url.partition("://")
        parsed = urlparse(f"{raw_scheme.replace('_', '-')}://{rest}" if sep and "_" in raw_scheme else url)
        supplied: set[str] = set()
        if parsed.password is not None or parsed.username is not None:
            supplied.add("token")
        path_parts = [seg for seg in parsed.path.split("/") if seg]
        if path_parts:
            supplied.add("catalog")
        if len(path_parts) > 1:
            supplied.add("schema")
        query_params = parse_qs(parsed.query, keep_blank_values=False)
        if "catalog" in query_params:
            supplied.add("catalog")
        if "schema" in query_params:
            supplied.add("schema")
        for key in cls._URL_QUERY_INHERITED_KEYS:
            if key in query_params:
                supplied.add(key)
        return supplied

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build Databricks replica overrides from ``databricks://`` URLs or explicit dictionaries."""
        return self._build_endpoint_replica_overrides(spec_input, self._parse_replica_endpoint)

    @classmethod
    def _parse_replica_endpoint(cls, spec_input: str) -> dict[str, Any]:
        """Parse a ``databricks://`` replica URL into connection override parameters."""
        endpoint = spec_input.strip()
        if not endpoint:
            msg = "Databricks replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if not endpoint.startswith("databricks://"):
            msg = "Databricks replica endpoint must use a databricks:// URL"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": endpoint}}

    @classmethod
    def _prepare_setup(
        cls,
        config: DatabricksConfig | DatabricksConnectionParams | str | None,
        *,
        share_pool: bool | None,
        broker: Any,
        connection_config: DatabricksConnectionParams | DatabricksPoolParams | Mapping[str, Any] | None,
        driver_features: DatabricksDriverFeatures | Mapping[str, Any] | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[DatabricksConfig, Any, bool, dict[str, Any], dict[str, Any]]:
        """Normalize Databricks connection parameters, pool options, and driver feature flags."""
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
        build_conn.pop("driver", None)
        build_overrides.pop("driver", None)

        explicit_cfg = config if isinstance(config, DatabricksConfig) else None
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


class DatabricksSyncConfig(
    _DatabricksConfigMixin,
    SyncAdapterConfig[DatabricksConfig, SyncDatabricksDriver, SyncDatabricksDriver, DatabricksSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncDatabricksDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncDatabricksDriver
    _driver_cls: ClassVar[type[SyncDatabricksDriver]] = SyncDatabricksDriver
    driver_type: ClassVar[type[DatabricksSyncDriver]] = DatabricksSyncDriver
    _connection_context_class: ClassVar[type[Any]] = DatabricksSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DatabricksSyncSessionContext


class DatabricksAsyncConfig(
    _DatabricksConfigMixin,
    AsyncAdapterConfig[DatabricksConfig, AsyncDatabricksDriver, AsyncDatabricksDriver, DatabricksAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncDatabricksDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncDatabricksDriver
    _driver_cls: ClassVar[type[AsyncDatabricksDriver]] = AsyncDatabricksDriver
    driver_type: ClassVar[type[DatabricksAsyncDriver]] = DatabricksAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = DatabricksAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DatabricksAsyncSessionContext
