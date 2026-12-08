"""BigQuery ADK artifact metadata stores with ``ObjectRef`` to ``ArtifactReference`` bridging."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.db.adapters.bigquery import ObjectRef, ObjectTableConfig
from vertebra.extensions.sqlspec._adk import (
    CloudAsyncADKArtifactStore,
    CloudSyncADKArtifactStore,
    StoredArtifact,
    adk_settings,
    decode_json_dict,
)
from vertebra.extensions.sqlspec.adapters.bigquery.adk._common import (
    BIGQUERY_ADK_EXTENSION_OPTIONS,
    encode_json_text,
    partition_filter_clause,
    partition_settings,
)
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    bigquery_partition_clauses,
    is_bigquery_table_missing,
    object_ref_to_artifact_reference,
    parse_utc_timestamp,
    qualify_store_table,
    resolve_storage_backend,
)
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.bigquery.config import BigQueryAsyncConfig, BigQuerySyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "BigQueryAsyncADKArtifactStore",
    "BigQuerySyncADKArtifactStore",
)


class _BigQueryADKArtifactMixin:
    """Shared ObjectRef->ArtifactReference and ObjectStoreBackend wiring for BigQuery ADK artifacts."""

    __slots__ = ()

    if TYPE_CHECKING:
        _json_deserializer: Any

    adapter_name: ClassVar[str | None] = "vertebra_bigquery"
    extension_config_options: ClassVar[frozenset[str]] = BIGQUERY_ADK_EXTENSION_OPTIONS

    @staticmethod
    def to_artifact_reference(ref: ObjectRef) -> ArtifactReference:
        """Translate a native BigQuery ``ObjectRef`` to a storage-neutral ``ArtifactReference``."""
        return object_ref_to_artifact_reference(ref)

    def _init_storage(
        self,
        config: Any,
        storage_backend: ObjectStoreBackend | str | None = None,
    ) -> ObjectStoreBackend | None:
        adk = adk_settings(config)
        uri = adk.get("artifact_storage_uri")
        return resolve_storage_backend(
            storage_backend,
            getattr(config, "driver_features", None),
            artifact_storage_uri=str(uri) if isinstance(uri, str) else None,
        )

    @staticmethod
    def _stored_artifact_to_ref(record: StoredArtifact, size: int | None = None) -> ArtifactReference:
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
        return is_bigquery_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(dict(row), deserializer=self._json_deserializer)

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._artifact_table)
        sql = (
            f"INSERT INTO {table_ref} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            "VALUES (@app_name, @user_id, @session_id, @filename, @version, @mime_type, @canonical_uri, "
            "PARSE_JSON(@custom_metadata), @created_at)"
        )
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
            "created_at": parse_utc_timestamp(record.get("created_at")).isoformat(),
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
        table_ref = qualify_store_table(store._config, store._artifact_table)
        _, _, require_filter, _ = partition_settings(store._config)
        where, params = self._artifact_scope_where(
            app_name, user_id, filename, session_id, require_partition_filter=require_filter
        )
        if version is not None:
            where += " AND version = @version"
            params["version"] = int(version)
        sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table_ref} WHERE {where} ORDER BY version DESC LIMIT 1"
        )
        return sql, params

    def _list_artifact_keys_sql_and_params(
        self, app_name: str, user_id: str, session_id: str | None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._artifact_table)
        _, _, require_filter, _ = partition_settings(store._config)
        part_filter = partition_filter_clause("created_at", require_filter=require_filter)
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id}
        if session_id is None:
            where = f"app_name = @app_name AND user_id = @user_id AND session_id IS NULL{part_filter}"
        else:
            where = (
                "app_name = @app_name AND user_id = @user_id "
                f"AND (session_id = @session_id OR session_id IS NULL){part_filter}"
            )
            params["session_id"] = session_id
        return f"SELECT DISTINCT filename FROM {table_ref} WHERE {where} ORDER BY filename ASC", params

    def _list_artifact_versions_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._artifact_table)
        _, _, require_filter, _ = partition_settings(store._config)
        where, params = self._artifact_scope_where(
            app_name, user_id, filename, session_id, require_partition_filter=require_filter
        )
        sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table_ref} WHERE {where} ORDER BY version ASC"
        )
        return sql, params

    def _delete_artifact_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._artifact_table)
        _, _, require_filter, _ = partition_settings(store._config)
        where, params = self._artifact_scope_where(
            app_name, user_id, filename, session_id, require_partition_filter=require_filter
        )
        return f"DELETE FROM {table_ref} WHERE {where}", params

    def _get_next_version_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._artifact_table)
        _, _, require_filter, _ = partition_settings(store._config)
        where, params = self._artifact_scope_where(
            app_name, user_id, filename, session_id, require_partition_filter=require_filter
        )
        return f"SELECT COALESCE(MAX(version), -1) AS max_ver FROM {table_ref} WHERE {where}", params

    def _delete_older_than_sqls_and_params(
        self, before: datetime, app_name: str | None
    ) -> tuple[str, str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._artifact_table)
        _, _, require_filter, _ = partition_settings(store._config)
        cutoff = parse_utc_timestamp(before).isoformat()
        part_filter = partition_filter_clause("created_at", require_filter=require_filter)
        where = "created_at < @before" + (" AND app_name = @app_name" if app_name is not None else "") + part_filter
        params: dict[str, Any] = {"before": cutoff}
        if app_name is not None:
            params["app_name"] = app_name
        select_sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table_ref} WHERE {where} ORDER BY created_at ASC, version ASC"
        )
        delete_sql = f"DELETE FROM {table_ref} WHERE {where}"
        return select_sql, delete_sql, params

    @staticmethod
    def _artifact_ddl(config: Any, artifact_table: str) -> str:
        with_partitioning, expiration_days, require_filter, _ = partition_settings(config)
        part_sql, opt_sql = bigquery_partition_clauses(
            "created_at",
            enabled=with_partitioning,
            expiration_days=expiration_days,
            require_filter=require_filter,
            cluster_by=("app_name", "user_id", "filename"),
        )
        table_ref = qualify_store_table(config, artifact_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            "session_id STRING, "
            "filename STRING NOT NULL, "
            "version INT64 NOT NULL, "
            "mime_type STRING, "
            "canonical_uri STRING NOT NULL, "
            "custom_metadata JSON, "
            "created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            f"){part_sql}{opt_sql}"
        )

    @staticmethod
    def _artifact_scope_where(
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        *,
        require_partition_filter: bool = False,
    ) -> tuple[str, dict[str, Any]]:
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id, "filename": filename}
        if session_id is None:
            where = "app_name = @app_name AND user_id = @user_id AND filename = @filename AND session_id IS NULL"
        else:
            params["session_id"] = session_id
            where = "app_name = @app_name AND user_id = @user_id AND filename = @filename AND session_id = @session_id"
        where += partition_filter_clause("created_at", require_filter=require_partition_filter)
        return where, params

    @staticmethod
    def _row_to_stored_artifact(row: dict[str, Any], *, deserializer: Any = None) -> StoredArtifact:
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
                "custom_metadata": decode_json_dict(custom_raw, deserializer=deserializer)
                if custom_raw is not None
                else None,
                "created_at": parse_utc_timestamp(row.get("created_at")),
            },
        )


class BigQuerySyncADKArtifactStore(_BigQueryADKArtifactMixin, CloudSyncADKArtifactStore):
    """BigQuery synchronous ADK artifact metadata store bridged to ``ArtifactReference``."""

    __slots__ = ()

    def __init__(
        self,
        config: BigQuerySyncConfig,
        *,
        storage_backend: ObjectStoreBackend | str | None = None,
        read_config: BigQuerySyncConfig | None = None,
    ) -> None:
        """Initialize the synchronous BigQuery ADK artifact store."""
        super().__init__(config, storage_backend=storage_backend, read_config=read_config)

    def create_table(self) -> None:
        """Create the BigQuery artifact metadata table if missing."""
        ddl = self._build_artifact_table_ddl()
        with self._config.provide_session() as driver:
            driver.execute(ddl)

    def list_object_table_references(
        self,
        config: ObjectTableConfig,
        *,
        store: Any | None = None,
        where: str | None = None,
        limit: int | None = None,
        presign: bool = True,
        expires_in_secs: int = 3600,
    ) -> list[ArtifactReference]:
        """List BigQuery Object Table entries translated from native ``ObjectRef`` to ``ArtifactReference``."""
        with self._config.provide_session() as driver:
            refs = driver.list_object_table_refs(
                config,
                store=store,
                where=where,
                limit=limit,
                presign=presign,
                expires_in_secs=expires_in_secs,
            )
        return [self.to_artifact_reference(ref) for ref in refs]


class BigQueryAsyncADKArtifactStore(_BigQueryADKArtifactMixin, CloudAsyncADKArtifactStore):
    """BigQuery asynchronous ADK artifact metadata store bridged to ``ArtifactReference``."""

    __slots__ = ()

    def __init__(
        self,
        config: BigQueryAsyncConfig,
        *,
        storage_backend: ObjectStoreBackend | str | None = None,
        read_config: BigQueryAsyncConfig | None = None,
    ) -> None:
        """Initialize the asynchronous BigQuery ADK artifact store."""
        super().__init__(config, storage_backend=storage_backend, read_config=read_config)

    async def create_table(self) -> None:
        """Create the BigQuery artifact metadata table asynchronously."""
        ddl = self._build_artifact_table_ddl()
        async with self._config.provide_session() as driver:
            await driver.execute(ddl)

    async def list_object_table_references(
        self,
        config: ObjectTableConfig,
        *,
        store: Any | None = None,
        where: str | None = None,
        limit: int | None = None,
        presign: bool = True,
        expires_in_secs: int = 3600,
    ) -> list[ArtifactReference]:
        """List BigQuery Object Table entries asynchronously translated to ``ArtifactReference``."""
        async with self._config.provide_session() as driver:
            refs = await driver.list_object_table_refs(
                config,
                store=store,
                where=where,
                limit=limit,
                presign=presign,
                expires_in_secs=expires_in_secs,
            )
        return [self.to_artifact_reference(ref) for ref in refs]
