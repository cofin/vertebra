"""Databricks SQL Delta Lake ADK artifact metadata stores with object-storage integration."""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec.adapters.databricks.adk._common import (
    DATABRICKS_ADK_EXTENSION_OPTIONS,
    drop_if_exists_sql,
    encode_json_text,
    resolve_databricks_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.databricks.core import (
    databricks_ensure_utc,
    databricks_json_dict,
    databricks_row_value,
    is_databricks_table_missing,
    qualify_databricks_table,
    resolve_storage_backend,
)
from vertebra.extensions.sqlspec.adk import (
    CloudAsyncADKArtifactStore,
    CloudSyncADKArtifactStore,
    StoredArtifact,
    adk_bind_args,
    adk_settings,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.databricks.config import DatabricksAsyncConfig, DatabricksSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DatabricksAsyncADKArtifactStore",
    "DatabricksSyncADKArtifactStore",
)


class _DatabricksADKArtifactMixin:
    """Shared Delta Lake DDL, ``MERGE INTO`` queries, and ``ObjectStoreBackend`` wiring for artifacts."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_databricks"
    extension_config_options: ClassVar[frozenset[str]] = DATABRICKS_ADK_EXTENSION_OPTIONS
    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = True

    if TYPE_CHECKING:
        _config: Any
        _artifact_table: str
        _json_serializer: Any
        _json_deserializer: Any

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_databricks_json_codecs(config)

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

    def _qualified_table(self) -> str:
        return qualify_databricks_table(self._config, self._artifact_table)

    def _build_artifact_table_ddl(self) -> str:
        table_ref = self._qualified_table()
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            "session_id STRING NOT NULL, "
            "filename STRING NOT NULL, "
            "version BIGINT NOT NULL, "
            "mime_type STRING, "
            "canonical_uri STRING NOT NULL, "
            "custom_metadata STRING, "
            "size BIGINT, "
            "updated TIMESTAMP, "
            "signed_url STRING, "
            "created_at TIMESTAMP NOT NULL"
            ")"
        )

    def _build_drop_artifact_table_sql(self) -> list[str]:
        return [drop_if_exists_sql(self._artifact_table, config=self._config)]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_databricks_table_missing(exc)

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return databricks_row_value(row, name, index)

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._qualified_table()
        session_val = record["session_id"] if record.get("session_id") is not None else ""
        meta = record.get("custom_metadata")
        created = databricks_ensure_utc(record["created_at"])
        sql = (
            f"MERGE INTO {table_ref} t "
            "USING (SELECT ? AS app_name, ? AS user_id, ? AS session_id, ? AS filename, ? AS version, "
            "? AS mime_type, ? AS canonical_uri, ? AS custom_metadata, ? AS created_at) s "
            "ON t.app_name = s.app_name AND t.user_id = s.user_id "
            "AND t.session_id = s.session_id AND t.filename = s.filename AND t.version = s.version "
            "WHEN MATCHED THEN UPDATE SET mime_type = s.mime_type, canonical_uri = s.canonical_uri, "
            "custom_metadata = s.custom_metadata "
            "WHEN NOT MATCHED THEN INSERT "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            "VALUES (s.app_name, s.user_id, s.session_id, s.filename, s.version, s.mime_type, s.canonical_uri, "
            "s.custom_metadata, s.created_at)"
        )
        params = (
            record["app_name"],
            record["user_id"],
            session_val,
            record["filename"],
            int(record["version"]),
            record.get("mime_type"),
            record["canonical_uri"],
            encode_json_text(meta, serializer=self._json_serializer) if meta is not None else None,
            created,
        )
        return sql, params

    def _insert_artifact_ref_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        reference: ArtifactReference,
        session_id: str | None,
        custom_metadata: dict[str, Any] | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._qualified_table()
        session_val = session_id if session_id is not None else ""
        now_dt = reference.updated or datetime.now(UTC)
        sql = (
            f"MERGE INTO {table_ref} t "
            "USING (SELECT ? AS app_name, ? AS user_id, ? AS session_id, ? AS filename, ? AS version, "
            "? AS mime_type, ? AS canonical_uri, ? AS custom_metadata, ? AS size, CAST(? AS TIMESTAMP) AS updated, "
            "? AS signed_url, ? AS created_at) s "
            "ON t.app_name = s.app_name AND t.user_id = s.user_id "
            "AND t.session_id = s.session_id AND t.filename = s.filename AND t.version = s.version "
            "WHEN MATCHED THEN UPDATE SET mime_type = s.mime_type, canonical_uri = s.canonical_uri, "
            "custom_metadata = s.custom_metadata, size = s.size, updated = s.updated, signed_url = s.signed_url "
            "WHEN NOT MATCHED THEN INSERT "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, "
            "size, updated, signed_url, created_at) "
            "VALUES (s.app_name, s.user_id, s.session_id, s.filename, s.version, s.mime_type, s.canonical_uri, "
            "s.custom_metadata, s.size, s.updated, s.signed_url, s.created_at)"
        )
        params = (
            app_name,
            user_id,
            session_val,
            filename,
            int(reference.version),
            reference.content_type,
            reference.uri,
            encode_json_text(custom_metadata, serializer=self._json_serializer)
            if custom_metadata is not None
            else None,
            reference.size,
            databricks_ensure_utc(reference.updated) if reference.updated is not None else None,
            reference.signed_url,
            databricks_ensure_utc(now_dt),
        )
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
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._qualified_table()
        session_val = session_id if session_id is not None else ""
        cols = (
            "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, size, updated, signed_url, created_at"
            if include_ref_cols
            else "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, created_at"
        )
        if version is not None:
            sql = (
                f"SELECT {cols} FROM {table_ref} "
                "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ? LIMIT 1"
            )
            return sql, (app_name, user_id, session_val, filename, int(version))
        sql = (
            f"SELECT {cols} FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version DESC LIMIT 1"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _list_artifact_keys_sql_and_params(
        self, app_name: str, user_id: str, session_id: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._qualified_table()
        if session_id is not None:
            sql = (
                f"SELECT DISTINCT filename FROM {table_ref} "
                "WHERE app_name = ? AND user_id = ? AND session_id IN ('', ?) ORDER BY filename ASC"
            )
            return sql, (app_name, user_id, session_id)
        sql = (
            f"SELECT DISTINCT filename FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = '' ORDER BY filename ASC"
        )
        return sql, (app_name, user_id)

    def _list_artifact_versions_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = self._qualified_table()
        session_val = session_id if session_id is not None else ""
        sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version ASC"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_artifact_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = self._qualified_table()
        session_val = session_id if session_id is not None else ""
        sql = f"DELETE FROM {table_ref} WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        return sql, (app_name, user_id, session_val, filename)

    def _get_next_version_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = self._qualified_table()
        session_val = session_id if session_id is not None else ""
        sql = (
            f"SELECT COALESCE(MAX(version), -1) AS max_ver FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_older_than_sqls_and_params(
        self, before: datetime, app_name: str | None
    ) -> tuple[str, str, tuple[Any, ...]]:
        table_ref = self._qualified_table()
        cutoff = databricks_ensure_utc(before)
        cols = "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        if app_name is not None:
            select_sql = (
                f"SELECT {cols} FROM {table_ref} WHERE created_at < ? AND app_name = ? "
                "ORDER BY created_at ASC, version ASC"
            )
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ? AND app_name = ?"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < ? ORDER BY created_at ASC, version ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ?"
        return select_sql, delete_sql, (cutoff,)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        raw_session = databricks_row_value(row, "session_id", 2)
        session_id = str(raw_session) if raw_session not in (None, "") else None
        raw_meta = databricks_row_value(row, "custom_metadata", 7)
        raw_created = databricks_row_value(row, "created_at", 8)
        return cast(
            "StoredArtifact",
            {
                "app_name": str(databricks_row_value(row, "app_name", 0) or ""),
                "user_id": str(databricks_row_value(row, "user_id", 1) or ""),
                "session_id": session_id,
                "filename": str(databricks_row_value(row, "filename", 3) or ""),
                "version": int(databricks_row_value(row, "version", 4) or 0),
                "mime_type": databricks_row_value(row, "mime_type", 5),
                "canonical_uri": str(databricks_row_value(row, "canonical_uri", 6) or ""),
                "custom_metadata": databricks_json_dict(raw_meta, deserializer=self._json_deserializer)
                if raw_meta is not None
                else None,
                "created_at": databricks_ensure_utc(raw_created) if raw_created is not None else datetime.now(UTC),
            },
        )

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        raw_updated = databricks_row_value(row, "updated", 9)
        raw_created = databricks_row_value(row, "created_at", 11)
        raw_size = databricks_row_value(row, "size", 8)
        updated_dt = (
            databricks_ensure_utc(raw_updated)
            if raw_updated is not None
            else (databricks_ensure_utc(raw_created) if raw_created is not None else None)
        )
        return ArtifactReference(
            uri=str(databricks_row_value(row, "canonical_uri", 6) or ""),
            version=int(databricks_row_value(row, "version", 4) or 0),
            content_type=databricks_row_value(row, "mime_type", 5),
            size=int(raw_size) if raw_size is not None else None,
            updated=updated_dt,
            signed_url=databricks_row_value(row, "signed_url", 10),
        )


class DatabricksSyncADKArtifactStore(_DatabricksADKArtifactMixin, CloudSyncADKArtifactStore):
    """Synchronous Databricks Delta Lake ADK artifact store backed by ``ObjectStoreBackend``."""

    __slots__ = ()

    def __init__(
        self,
        config: "DatabricksSyncConfig",
        *,
        storage_backend: ObjectStoreBackend | str | None = None,
        read_config: "DatabricksSyncConfig | None" = None,
    ) -> None:
        """Initialize the synchronous Databricks ADK artifact store."""
        super().__init__(config, storage_backend=storage_backend, read_config=read_config)

    def create_table(self) -> None:
        """Create the Databricks Delta Lake artifact metadata table if missing."""
        ddl = self._build_artifact_table_ddl()
        with self._config.provide_session() as driver:
            driver.execute(ddl)

    @returns_when_table_missing(None)
    def get_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> ArtifactReference | None:
        """Retrieve stored object metadata as a ``vertebra.storage.ArtifactReference``."""
        sql, params = self._get_artifact_sql_and_params(
            app_name, user_id, filename, session_id, version, include_ref_cols=True
        )
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            row = driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_artifact_ref_row(row) if row is not None else None


class DatabricksAsyncADKArtifactStore(_DatabricksADKArtifactMixin, CloudAsyncADKArtifactStore):
    """Asynchronous Databricks Delta Lake ADK artifact store backed by ``ObjectStoreBackend``."""

    __slots__ = ()

    def __init__(
        self,
        config: "DatabricksAsyncConfig",
        *,
        storage_backend: ObjectStoreBackend | str | None = None,
        read_config: "DatabricksAsyncConfig | None" = None,
    ) -> None:
        """Initialize the asynchronous Databricks ADK artifact store."""
        super().__init__(config, storage_backend=storage_backend, read_config=read_config)

    async def create_table(self) -> None:
        """Create the Databricks Delta Lake artifact metadata table asynchronously."""
        ddl = self._build_artifact_table_ddl()
        async with self._config.provide_session() as driver:
            await driver.execute(ddl)

    @returns_when_table_missing_async(None)
    async def get_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> ArtifactReference | None:
        """Asynchronously retrieve stored object metadata as a ``vertebra.storage.ArtifactReference``."""
        sql, params = self._get_artifact_sql_and_params(
            app_name, user_id, filename, session_id, version, include_ref_cols=True
        )
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            row = await driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_artifact_ref_row(row) if row is not None else None
