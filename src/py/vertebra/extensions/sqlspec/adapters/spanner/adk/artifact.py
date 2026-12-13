"""Cloud Spanner synchronous and asynchronous ADK artifact metadata stores."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec._adk import (
    CloudAsyncADKArtifactStore,
    CloudSyncADKArtifactStore,
    StoredArtifact,
    adk_settings,
    decode_json_dict,
)
from vertebra.extensions.sqlspec.adapters.spanner.adk._common import (
    config_dialect,
    encode_json_text,
    json_expr,
    resolve_spanner_json_codecs,
    retention_ttl_days,
    row_deletion_suffix,
)
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    is_spanner_table_missing,
    object_to_artifact_reference,
    parse_utc_timestamp,
    resolve_storage_backend,
    validate_spanner_identifier,
)
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.spanner.config import SpannerAsyncConfig, SpannerSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SpannerAsyncADKArtifactStore",
    "SpannerSyncADKArtifactStore",
)


class _SpannerADKArtifactMixin:
    """Shared ``ArtifactReference``, SQL builder, and ``ObjectStoreBackend`` wiring without BigQuery coupling."""

    __slots__ = ()

    if TYPE_CHECKING:
        _json_deserializer: Any

    adapter_name: ClassVar[str | None] = "vertebra_spanner"
    _write_session_kwargs_map: ClassVar[dict[str, Any]] = {"transaction": True}
    _read_session_kwargs_map: ClassVar[dict[str, Any]] = {"transaction": False, "read_only": True}

    @staticmethod
    def to_artifact_reference(
        uri: str,
        version: int,
        *,
        content_type: str | None = None,
        size: int | None = None,
        updated: datetime | str | None = None,
        signed_url: str | None = None,
    ) -> ArtifactReference:
        """Construct a storage-neutral ``vertebra.storage.ArtifactReference`` directly."""
        return object_to_artifact_reference(
            uri,
            version,
            content_type=content_type,
            size=size,
            updated=updated,
            signed_url=signed_url,
        )

    def _init_common(self, config: Any) -> None:
        store = cast("Any", self)
        store._json_serializer, store._json_deserializer = resolve_spanner_json_codecs(config)

    def _init_storage(
        self,
        config: Any,
        storage_backend: ObjectStoreBackend | str | None = None,
    ) -> ObjectStoreBackend | None:
        candidate = storage_backend or getattr(config, "storage_backend", None)
        if candidate is None:
            adk = adk_settings(config)
            if isinstance(adk.get("artifact_storage_uri"), str):
                candidate = adk["artifact_storage_uri"]
        return resolve_storage_backend(candidate)

    @staticmethod
    def _stored_artifact_to_ref(record: Mapping[str, Any], size: int | None = None) -> ArtifactReference:
        return ArtifactReference(
            uri=record["canonical_uri"],
            version=int(record["version"]),
            content_type=record.get("mime_type"),
            size=size,
            updated=record.get("created_at"),
            signed_url=None,
        )

    @staticmethod
    def _object_key(app_name: str, user_id: str, filename: str, session_id: str | None, version: int) -> str:
        scope = session_id if session_id is not None else "user"
        return f"adk-artifacts/{app_name}/{user_id}/{scope}/{filename}/v{version}"

    def _build_artifact_table_ddl(self) -> str:
        store = cast("Any", self)
        return self._artifact_ddl(store._config, store._artifact_table)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_spanner_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(dict(row), deserializer=self._json_deserializer)

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._artifact_table, "artifact_table")
        dialect = config_dialect(store._config)
        meta_expr = json_expr("custom_metadata", dialect)
        sql = (
            f"INSERT INTO {table} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            f"VALUES (@app_name, @user_id, @session_id, @filename, @version, @mime_type, @canonical_uri, "
            f"{meta_expr}, @created_at)"
        )
        raw_created_at: Any = record.get("created_at")
        params = {
            "app_name": record["app_name"],
            "user_id": record["user_id"],
            "session_id": record.get("session_id"),
            "filename": record["filename"],
            "version": int(record["version"]),
            "mime_type": record.get("mime_type"),
            "canonical_uri": record["canonical_uri"],
            "custom_metadata": (
                encode_json_text(record["custom_metadata"], serializer=store._json_serializer)
                if record.get("custom_metadata") is not None
                else None
            ),
            "created_at": parse_utc_timestamp(
                raw_created_at if raw_created_at is not None else datetime.now(UTC)
            ).isoformat(),
        }
        return sql, params

    def _get_artifact_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
        version: int | None,
        *,
        include_ref_cols: bool = False,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._artifact_table, "artifact_table")
        where, params = self._artifact_scope_where(app_name, user_id, filename, session_id)
        if version is not None:
            where += " AND version = @version"
            params["version"] = int(version)
        sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table} WHERE {where} ORDER BY version DESC LIMIT 1"
        )
        return sql, params

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._artifact_table, "artifact_table")
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id}
        if session_id is None:
            where = "app_name = @app_name AND user_id = @user_id AND session_id IS NULL"
        else:
            where = "app_name = @app_name AND user_id = @user_id AND (session_id = @session_id OR session_id IS NULL)"
            params["session_id"] = session_id
        return f"SELECT DISTINCT filename FROM {table} WHERE {where} ORDER BY filename ASC", params

    def _list_artifact_versions_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._artifact_table, "artifact_table")
        where, params = self._artifact_scope_where(app_name, user_id, filename, session_id)
        sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table} WHERE {where} ORDER BY version ASC"
        )
        return sql, params

    def _delete_artifact_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._artifact_table, "artifact_table")
        where, params = self._artifact_scope_where(app_name, user_id, filename, session_id)
        return f"DELETE FROM {table} WHERE {where}", params

    def _get_next_version_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._artifact_table, "artifact_table")
        where, params = self._artifact_scope_where(app_name, user_id, filename, session_id)
        return f"SELECT COALESCE(MAX(version), -1) AS max_ver FROM {table} WHERE {where}", params

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._artifact_table, "artifact_table")
        cutoff = parse_utc_timestamp(before).isoformat()
        where = "created_at < @before" + (" AND app_name = @app_name" if app_name is not None else "")
        params: dict[str, Any] = {"before": cutoff}
        if app_name is not None:
            params["app_name"] = app_name
        select_sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table} WHERE {where} ORDER BY created_at ASC, version ASC"
        )
        return select_sql, f"DELETE FROM {table} WHERE {where}", params

    @staticmethod
    def _row_to_stored_artifact(
        row: Mapping[str, Any],
        *,
        deserializer: Callable[[str], Any] = decode_json,
    ) -> StoredArtifact:
        custom_raw = row.get("custom_metadata")
        return cast(
            "StoredArtifact",
            {
                "app_name": str(row.get("app_name") or ""),
                "user_id": str(row.get("user_id") or ""),
                "session_id": row.get("session_id"),
                "filename": str(row.get("filename") or ""),
                "version": int(row.get("version", 0) or 0),
                "mime_type": row.get("mime_type"),
                "canonical_uri": str(row.get("canonical_uri") or ""),
                "custom_metadata": (
                    decode_json_dict(custom_raw, deserializer=deserializer) if custom_raw is not None else None
                ),
                "created_at": parse_utc_timestamp(row.get("created_at")),
            },
        )

    @staticmethod
    def _artifact_ddl(config: Any, artifact_table: str) -> str:
        table = validate_spanner_identifier(artifact_table, "artifact_table")
        dialect = config_dialect(config)
        ttl_days = retention_ttl_days(adk_settings(config), "artifact_ttl_seconds")
        ttl_clause = row_deletion_suffix(dialect, ttl_days, "created_at")
        if dialect == "spangres":
            return (
                f"CREATE TABLE IF NOT EXISTS {table} ("
                "app_name VARCHAR(128) NOT NULL, "
                "user_id VARCHAR(128) NOT NULL, "
                "session_id VARCHAR(128), "
                "filename VARCHAR(512) NOT NULL, "
                "version BIGINT NOT NULL, "
                "mime_type VARCHAR(256), "
                "canonical_uri VARCHAR(1024) NOT NULL, "
                "custom_metadata JSONB, "
                "created_at TIMESTAMPTZ NOT NULL, "
                "PRIMARY KEY (app_name, user_id, filename, version)"
                f"){ttl_clause}"
            )
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ("
            "app_name STRING(128) NOT NULL, "
            "user_id STRING(128) NOT NULL, "
            "session_id STRING(128), "
            "filename STRING(512) NOT NULL, "
            "version INT64 NOT NULL, "
            "mime_type STRING(256), "
            "canonical_uri STRING(1024) NOT NULL, "
            "custom_metadata JSON, "
            "created_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)"
            f") PRIMARY KEY (app_name, user_id, filename, version){ttl_clause}"
        )

    @staticmethod
    def _artifact_scope_where(
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id, "filename": filename}
        if session_id is None:
            return "app_name = @app_name AND user_id = @user_id AND filename = @filename AND session_id IS NULL", params
        params["session_id"] = session_id
        return (
            "app_name = @app_name AND user_id = @user_id AND filename = @filename AND session_id = @session_id",
            params,
        )


class SpannerSyncADKArtifactStore(_SpannerADKArtifactMixin, CloudSyncADKArtifactStore):
    """Cloud Spanner synchronous ADK artifact metadata store returning ``ArtifactReference``."""

    __slots__ = ()

    def __init__(
        self,
        config: SpannerSyncConfig,
        *,
        read_config: SpannerSyncConfig | None = None,
        storage_backend: ObjectStoreBackend | str | None = None,
    ) -> None:
        """Initialize the synchronous Cloud Spanner ADK artifact store."""
        super().__init__(config, storage_backend=storage_backend, read_config=read_config)

    def create_table(self) -> None:
        """Create the Spanner artifact metadata table inside a writable session."""
        ddl = self._build_artifact_table_ddl()
        with self._config.provide_session(transaction=False) as driver:
            driver.execute(ddl)


class SpannerAsyncADKArtifactStore(_SpannerADKArtifactMixin, CloudAsyncADKArtifactStore):
    """Cloud Spanner asynchronous ADK artifact metadata store returning ``ArtifactReference``."""

    __slots__ = ()

    def __init__(
        self,
        config: SpannerAsyncConfig,
        *,
        read_config: SpannerAsyncConfig | None = None,
        storage_backend: ObjectStoreBackend | str | None = None,
    ) -> None:
        """Initialize the asynchronous Cloud Spanner ADK artifact store."""
        super().__init__(config, storage_backend=storage_backend, read_config=read_config)

    async def create_table(self) -> None:
        """Create the Spanner artifact metadata table asynchronously."""
        ddl = self._build_artifact_table_ddl()
        async with self._config.provide_session(transaction=False) as driver:
            await driver.execute(ddl)
