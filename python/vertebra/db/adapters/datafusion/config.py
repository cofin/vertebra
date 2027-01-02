"""Configuration and table registration structs for embedded Apache DataFusion federation."""

from typing import Any, ClassVar, Final, Literal, Self
from urllib.parse import parse_qsl, urlparse

import msgspec

from vertebra.db.driver._common import DATAFUSION_DIALECT_TAG, BaseDatabaseConfig, redact_dsn
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError

__all__ = (
    "REDACTED_URI_QUERY_KEYS",
    "DataFusionConfig",
    "DataFusionMode",
    "TableFormat",
    "TableRegistration",
)

REDACTED_URI_QUERY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "access_key",
        "access_token",
        "api_key",
        "apikey",
        "auth",
        "bearer_token",
        "client_secret",
        "key",
        "passwd",
        "password",
        "pwd",
        "sas",
        "secret",
        "secret_key",
        "session_token",
        "sig",
        "token",
        "x-amz-credential",
        "x-amz-security-token",
        "x-amz-signature",
        "x-goog-credential",
        "x-goog-signature",
    }
)

type DataFusionMode = Literal["in_process"]
type TableFormat = Literal[
    "parquet",
    "vortex",
    "arrow",
    "csv",
    "ndjson",
    "duckdb",
    "postgres",
    "oracle",
    "bigquery",
    "snowflake",
    "spanner",
    "iceberg",
    "ducklake",
]


class TableRegistration(FrozenBaseStruct, frozen=True, kw_only=True):
    """Registered file, object-store, lakehouse, Arrow, or live relational table in DataFusion."""

    name: str
    """Logical SQL table alias registered in the DataFusion catalog."""

    uri: str
    """Source dataset, lakehouse path, or upstream database URI backing the registered table."""

    format: TableFormat = "parquet"
    """Storage file format, open lakehouse format, or live relational engine identifier."""

    table_partition_cols: tuple[tuple[str, str], ...] = ()
    """Hive-style partition column names paired with Arrow type names for listing scans."""

    file_extension: str | None = None
    """Optional file suffix filter applied when scanning partitioned object-store or directory prefixes."""

    storage_options: dict[str, Any] = msgspec.field(default_factory=dict)
    """Backend-specific object-store or catalog credential and endpoint options."""

    snapshot_id: int | None = None
    """Optional Iceberg or DuckLake snapshot identifier for time-travel scans."""

    source_table: str | None = None
    """Upstream table name in a relational database or lakehouse catalog."""

    catalog_uri: str | None = None
    """Optional Iceberg REST or DuckLake SQL catalog URI."""

    def __repr__(self) -> str:
        """Return a redacted representation omitting URI credentials and storage option values."""
        safe_uri = redact_dsn(self.uri, redacted_query_keys=REDACTED_URI_QUERY_KEYS)
        safe_catalog = (
            redact_dsn(self.catalog_uri, redacted_query_keys=REDACTED_URI_QUERY_KEYS)
            if self.catalog_uri is not None
            else None
        )
        option_keys = sorted(str(k) for k in self.storage_options)
        return (
            f"TableRegistration(name={self.name!r}, uri={safe_uri!r}, format={self.format!r}, "
            f"table_partition_cols={self.table_partition_cols!r}, file_extension={self.file_extension!r}, "
            f"storage_option_keys={option_keys!r}, snapshot_id={self.snapshot_id!r}, "
            f"source_table={self.source_table!r}, catalog_uri={safe_catalog!r})"
        )


class DataFusionConfig(BaseDatabaseConfig, frozen=True, gc=False, kw_only=True):
    """Configuration for embedded in-process Apache DataFusion analytics execution."""

    dialect: ClassVar[str] = "datafusion"
    dialect_tag: ClassVar[int] = DATAFUSION_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("datafusion",)
    driver_module: ClassVar[str] = "vertebra.db.adapters.datafusion.driver"
    sync_driver_name: ClassVar[str] = "DataFusionEngine"
    async_driver_name: ClassVar[str] = "DataFusionEngine"

    mode: DataFusionMode = "in_process"
    """Execution topology (`in_process` embedded Arrow IPC engine)."""

    target_partitions: int = 4
    """Target query execution parallelism across CPU partitions."""

    memory_limit_mb: int = 512
    """Per-context DataFusion execution memory pool cap in megabytes."""

    def __post_init__(self) -> None:
        """Validate in-process mode bounds and numeric constraints."""
        mode: object = self.mode
        if mode != "in_process":
            msg = f"DataFusionConfig only supports mode='in_process', got {mode!r}"
            raise ImproperConfigurationError(msg)
        target_partitions: Any = self.target_partitions
        if type(target_partitions) is bool or not isinstance(target_partitions, int) or target_partitions < 1:
            msg = "target_partitions must be an integer >= 1"
            raise ImproperConfigurationError(msg)
        memory_limit_mb: Any = self.memory_limit_mb
        if type(memory_limit_mb) is bool or not isinstance(memory_limit_mb, int) or memory_limit_mb < 1:
            msg = "memory_limit_mb must be an integer >= 1"
            raise ImproperConfigurationError(msg)

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Construct a `DataFusionConfig` from a `datafusion://` URI."""
        parsed = urlparse(url)
        scheme = parsed.scheme.strip().lower()
        if scheme and scheme != "datafusion":
            msg = f"Unsupported DataFusion URI scheme {parsed.scheme!r}; expected 'datafusion'"
            raise ImproperConfigurationError(msg)
        if parsed.path not in {"", "/"}:
            msg = f"Unsupported DataFusion URI path {parsed.path!r}; expected 'datafusion://in_process'"
            raise ImproperConfigurationError(msg)
        host_token = parsed.netloc.strip().lower()
        if host_token == "pgwire_fdw" or url.startswith("datafusion://pgwire_fdw"):
            msg = "DataFusionConfig does not support mode='pgwire_fdw'; only mode='in_process' is supported"
            raise ImproperConfigurationError(msg)
        if ":" in host_token or (parsed.hostname and parsed.port is not None):
            msg = f"DataFusionConfig does not support network host:port endpoints ({parsed.netloc!r}); use mode='in_process'"
            raise ImproperConfigurationError(msg)
        if host_token and host_token != "in_process":
            msg = f"Unsupported DataFusion host or mode {host_token!r}; expected 'in_process'"
            raise ImproperConfigurationError(msg)

        query_params = dict(parse_qsl(parsed.query, keep_blank_values=True)) if parsed.query else {}
        for key in query_params:
            if key.startswith("pgwire_") or key == "require_mtls_for_pgwire":
                msg = f"Unsupported DataFusion pgwire parameter {key!r}"
                raise ImproperConfigurationError(msg)

        kwargs: dict[str, Any] = {"mode": "in_process"}
        if "mode" in query_params:
            mode_val = query_params["mode"].strip().lower()
            if mode_val != "in_process":
                msg = f"Unsupported DataFusion mode {mode_val!r}; expected 'in_process'"
                raise ImproperConfigurationError(msg)
            kwargs["mode"] = mode_val

        if "target_partitions" in query_params:
            try:
                kwargs["target_partitions"] = int(query_params["target_partitions"])
            except (ValueError, TypeError) as exc:
                msg = "target_partitions must be an integer >= 1"
                raise ImproperConfigurationError(msg) from exc

        if "memory_limit_mb" in query_params:
            try:
                kwargs["memory_limit_mb"] = int(query_params["memory_limit_mb"])
            except (ValueError, TypeError) as exc:
                msg = "memory_limit_mb must be an integer >= 1"
                raise ImproperConfigurationError(msg) from exc

        filtered_overrides = {k: v for k, v in overrides.items() if k != "broker"}
        kwargs.update(filtered_overrides)
        return cls(**kwargs)

    def pool_key(self) -> tuple[Any, ...]:
        """Return the canonical shared-engine fingerprint tuple."""
        return (
            "datafusion",
            self.mode,
            int(self.target_partitions),
            int(self.memory_limit_mb),
        )

    def build_sync_driver(self, registry: Any) -> Any:
        """Instantiate `DataFusionEngine` for this configuration."""
        engine_cls, _ = self.resolve_driver_classes()
        return engine_cls(self)

    def build_async_driver(self, registry: Any) -> Any:
        """Instantiate `DataFusionEngine` for this configuration."""
        _, engine_cls = self.resolve_driver_classes()
        return engine_cls(self)
