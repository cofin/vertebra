"""Typed frozen configuration structs for Apache Iceberg and DuckLake catalogs."""

from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

import msgspec

from vertebra.typing import FrozenBaseStruct

__all__ = (
    "DuckLakeCatalogConfig",
    "IcebergCatalogConfig",
    "LakeScanOptions",
    "LakeWriteOptions",
)


def _redact_url(raw: str | None) -> str | None:
    """Return `raw` with any embedded userinfo credentials or query string redacted."""
    if raw is None:
        return None
    parts = urlsplit(raw)
    if not parts.scheme:
        return raw
    netloc = parts.netloc
    if "@" in netloc:
        _, host_part = netloc.rsplit("@", 1)
        netloc = f"<redacted>@{host_part}"
    query = "<redacted>" if parts.query else ""
    return urlunsplit((parts.scheme, netloc, parts.path, query, parts.fragment))


class IcebergCatalogConfig(FrozenBaseStruct, frozen=True):
    """Configuration for an Apache Iceberg REST or object-store catalog.

    Set ``mode="rest"`` with ``uri`` for REST catalogs (Polaris, Unity Catalog UniForm,
    BigLake Iceberg, Tabular) or ``mode="storage"`` with ``warehouse`` for object-store
    / Hadoop-layout catalogs over ``vertebra-storage``.
    """

    mode: Literal["storage", "rest"] = "storage"
    uri: str | None = None
    warehouse: str | None = None
    prefix: str | None = None
    bearer_token: str | None = None
    oauth2_client_id: str | None = None
    oauth2_client_secret: str | None = None
    oauth2_scope: str | None = None
    oauth2_token_url: str | None = None
    sigv4_service: str | None = None
    sigv4_region: str | None = None
    sigv4_access_key_id: str | None = None
    sigv4_secret_access_key: str | None = None
    sigv4_session_token: str | None = None
    storage_options: dict[str, str] = msgspec.field(default_factory=dict)
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    timeout_secs: int | None = None

    def __post_init__(self) -> None:
        if self.mode == "rest":
            if not self.uri or not self.uri.strip():
                msg = "IcebergCatalogConfig(mode='rest') requires a non-empty 'uri'"
                raise ValueError(msg)
        elif not self.warehouse or not self.warehouse.strip():
            msg = "IcebergCatalogConfig(mode='storage') requires a non-empty 'warehouse' URI"
            raise ValueError(msg)
        if self.timeout_secs is not None and self.timeout_secs <= 0:
            msg = "timeout_secs must be >= 1"
            raise ValueError(msg)

        has_bearer = self.bearer_token is not None
        if self.bearer_token is not None and not self.bearer_token.strip():
            msg = "bearer_token must not be empty"
            raise ValueError(msg)

        has_oauth2_creds = self.oauth2_client_id is not None or self.oauth2_client_secret is not None
        has_oauth2_extras = self.oauth2_scope is not None or self.oauth2_token_url is not None
        if (self.oauth2_client_id is None) != (self.oauth2_client_secret is None):
            msg = "oauth2_client_id and oauth2_client_secret must both be set together"
            raise ValueError(msg)
        if has_oauth2_extras and not has_oauth2_creds:
            msg = "oauth2_scope and oauth2_token_url require oauth2_client_id and oauth2_client_secret"
            raise ValueError(msg)
        has_oauth2 = self.oauth2_client_id is not None and self.oauth2_client_secret is not None

        sigv4_fields = (
            self.sigv4_service,
            self.sigv4_region,
            self.sigv4_access_key_id,
            self.sigv4_secret_access_key,
        )
        if (any(sigv4_fields) or self.sigv4_session_token is not None) and not all(sigv4_fields):
            msg = (
                "sigv4_service, sigv4_region, sigv4_access_key_id, and "
                "sigv4_secret_access_key must all be provided together"
            )
            raise ValueError(msg)
        has_sigv4 = all(sigv4_fields)

        if sum((has_bearer, has_oauth2, has_sigv4)) > 1:
            msg = "configure at most one Iceberg REST authentication mode (bearer, oauth2, or sigv4)"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a representation with all credentials, URL userinfo, tokens, and headers redacted."""
        return (
            f"IcebergCatalogConfig(mode={self.mode!r}, uri={_redact_url(self.uri)!r}, "
            f"warehouse={_redact_url(self.warehouse)!r}, prefix={self.prefix!r}, "
            f"bearer_token={'<redacted>' if self.bearer_token else None!r}, "
            f"oauth2_client_id={self.oauth2_client_id!r}, "
            f"oauth2_client_secret={'<redacted>' if self.oauth2_client_secret else None!r}, "
            f"oauth2_token_url={_redact_url(self.oauth2_token_url)!r}, "
            f"sigv4_service={self.sigv4_service!r}, sigv4_region={self.sigv4_region!r}, "
            f"sigv4_secret_access_key={'<redacted>' if self.sigv4_secret_access_key else None!r}, "
            f"storage_options={'<redacted>' if self.storage_options else {}!r}, "
            f"headers={'<redacted>' if self.headers else {}!r}, "
            f"timeout_secs={self.timeout_secs!r})"
        )


class DuckLakeCatalogConfig(FrozenBaseStruct, frozen=True):
    """Configuration for a DuckLake SQL metadata catalog paired with object storage."""

    data_path: str
    metadata_url: str | None = None
    driver: Any = None
    dialect: Literal["sqlite", "postgres", "duckdb", "mysql", "oracle"] | None = None
    storage_options: dict[str, str] = msgspec.field(default_factory=dict)
    data_inlining_row_limit: int = 0

    def __post_init__(self) -> None:
        if not self.data_path or not self.data_path.strip():
            msg = "DuckLakeCatalogConfig requires a non-empty 'data_path'"
            raise ValueError(msg)
        if self.metadata_url is not None and not self.metadata_url.strip():
            msg = "DuckLakeCatalogConfig 'metadata_url' must not be empty or whitespace"
            raise ValueError(msg)
        if self.metadata_url is None and self.driver is None:
            msg = "DuckLakeCatalogConfig requires either 'metadata_url' or 'driver'"
            raise ValueError(msg)
        if self.data_inlining_row_limit < 0:
            msg = "data_inlining_row_limit must be >= 0"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a representation with metadata URLs and storage options redacted."""
        return (
            f"DuckLakeCatalogConfig(data_path={_redact_url(self.data_path)!r}, "
            f"metadata_url={'<redacted>' if self.metadata_url else None!r}, "
            f"driver={type(self.driver).__name__ if self.driver is not None else None!r}, "
            f"dialect={self.dialect!r}, "
            f"storage_options={'<redacted>' if self.storage_options else {}!r}, "
            f"data_inlining_row_limit={self.data_inlining_row_limit!r})"
        )


class LakeScanOptions(FrozenBaseStruct, frozen=True):
    """Options controlling column projection, pruning predicates, time travel, and batching."""

    columns: tuple[str, ...] | None = None
    filter: dict[str, Any] | None = None
    snapshot_id: int | None = None
    as_of_timestamp_ms: int | None = None
    batch_size: int = 8192
    limit: int | None = None

    def __post_init__(self) -> None:
        if self.snapshot_id is not None and self.as_of_timestamp_ms is not None:
            msg = "cannot specify both snapshot_id and as_of_timestamp_ms"
            raise ValueError(msg)
        if self.batch_size <= 0:
            msg = "batch_size must be >= 1"
            raise ValueError(msg)
        if self.limit is not None and self.limit < 0:
            msg = "limit must be >= 0"
            raise ValueError(msg)


class LakeWriteOptions(FrozenBaseStruct, frozen=True):
    """Options controlling Parquet writes and compression when appending batches."""

    compression: Literal["zstd", "snappy", "lz4", "gzip", "uncompressed"] = "zstd"
    max_row_group_size: int = 122_880

    def __post_init__(self) -> None:
        if self.max_row_group_size <= 0:
            msg = "max_row_group_size must be >= 1"
            raise ValueError(msg)
