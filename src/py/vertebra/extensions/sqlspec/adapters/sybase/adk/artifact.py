"""SAP ASE / Sybase ADK artifact metadata stores."""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec.adapters.sybase.adk._common import (
    JSON_COLUMN_TYPE,
    SYBASE_ADK_EXTENSION_OPTIONS,
    drop_if_exists_sql,
    resolve_sybase_json_codecs,
    wrap_create_table_sql,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    is_sybase_table_missing,
    sybase_ensure_utc,
    sybase_json_dict,
    sybase_row_value,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adk.artifact import _ADKArtifactStoreCore
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
    from vertebra.extensions.sqlspec.adk import StoredArtifact
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SybaseAsyncADKArtifactStore",
    "SybaseSyncADKArtifactStore",
)


class _SybaseADKArtifactSQLMixin(_ADKArtifactStoreCore):
    """Shared SAP ASE DDL and query builders for synchronous and asynchronous ADK artifact stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_sybase"
    extension_config_options: ClassVar[frozenset[str]] = SYBASE_ADK_EXTENSION_OPTIONS
    _transactional_artifact_delete: ClassVar[bool] = True

    _artifact_table: str

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_sybase_json_codecs(config)

    def _build_artifact_table_ddl(self) -> str:
        create_sql = (
            f"CREATE TABLE {sybase_table_ref(self._artifact_table)} ("
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "session_id VARCHAR(128) DEFAULT '' NOT NULL, "
            "filename VARCHAR(512) NOT NULL, "
            "version INT NOT NULL, "
            "mime_type VARCHAR(255) NULL, "
            "canonical_uri TEXT NOT NULL, "
            f"custom_metadata {JSON_COLUMN_TYPE} NULL, "
            "size BIGINT NULL, "
            "updated BIGDATETIME NULL, "
            "signed_url TEXT NULL, "
            "created_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL, "
            "PRIMARY KEY (app_name, user_id, session_id, filename, version)"
            ")"
        )
        return wrap_create_table_sql(self._artifact_table, create_sql)

    def _build_drop_artifact_table_sql(self) -> list[str]:
        return [drop_if_exists_sql(self._artifact_table)]

    def _insert_artifact_sql_and_params(self, record: "StoredArtifact") -> tuple[str, tuple[Any, ...]]:
        session_val = record["session_id"] if record["session_id"] is not None else ""
        meta = record.get("custom_metadata")
        meta_json = self._json_serializer(meta) if meta is not None else None
        table_ref = sybase_table_ref(self._artifact_table)
        key_tuple = (
            record["app_name"],
            record["user_id"],
            session_val,
            record["filename"],
            int(record["version"]),
        )
        sql = (
            f"IF EXISTS (SELECT 1 FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ?) "
            f"UPDATE {table_ref} SET mime_type = ?, canonical_uri = ?, custom_metadata = ? "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ? "
            f"ELSE INSERT INTO {table_ref} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            *key_tuple,
            record.get("mime_type"),
            record["canonical_uri"],
            meta_json,
            *key_tuple,
            *key_tuple,
            record.get("mime_type"),
            record["canonical_uri"],
            meta_json,
            sybase_ensure_utc(record["created_at"]),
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
        session_val = session_id if session_id is not None else ""
        now_dt = reference.updated or datetime.now(UTC)
        meta_json = self._json_serializer(custom_metadata) if custom_metadata is not None else None
        updated_dt = sybase_ensure_utc(reference.updated) if reference.updated is not None else None
        created_dt = sybase_ensure_utc(now_dt)
        table_ref = sybase_table_ref(self._artifact_table)
        key_tuple = (app_name, user_id, session_val, filename, int(reference.version))
        sql = (
            f"IF EXISTS (SELECT 1 FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ?) "
            f"UPDATE {table_ref} SET mime_type = ?, canonical_uri = ?, custom_metadata = ?, "
            "size = ?, updated = ?, signed_url = ? "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ? "
            f"ELSE INSERT INTO {table_ref} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, size, updated, signed_url, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            *key_tuple,
            reference.content_type,
            reference.uri,
            meta_json,
            reference.size,
            updated_dt,
            reference.signed_url,
            *key_tuple,
            *key_tuple,
            reference.content_type,
            reference.uri,
            meta_json,
            reference.size,
            updated_dt,
            reference.signed_url,
            created_dt,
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
        include_ref_cols: bool,
    ) -> tuple[str, tuple[Any, ...]]:
        session_val = session_id if session_id is not None else ""
        table_ref = sybase_table_ref(self._artifact_table)
        cols = (
            "*"
            if include_ref_cols
            else "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        )
        if version is not None:
            sql = (
                f"SELECT TOP 1 {cols} FROM {table_ref} "
                "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ?"
            )
            return sql, (app_name, user_id, session_val, filename, version)
        sql = (
            f"SELECT TOP 1 {cols} FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version DESC"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = sybase_table_ref(self._artifact_table)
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
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        session_val = session_id if session_id is not None else ""
        sql = (
            "SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at "
            f"FROM {sybase_table_ref(self._artifact_table)} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version ASC"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_artifact_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        session_val = session_id if session_id is not None else ""
        sql = (
            f"DELETE FROM {sybase_table_ref(self._artifact_table)} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _get_next_version_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        session_val = session_id if session_id is not None else ""
        sql = (
            f"SELECT MAX(version) FROM {sybase_table_ref(self._artifact_table)} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        cutoff = sybase_ensure_utc(before)
        table_ref = sybase_table_ref(self._artifact_table)
        cols = "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        if app_name is not None:
            select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < ? AND app_name = ? ORDER BY created_at ASC"
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ? AND app_name = ?"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < ? ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ?"
        return select_sql, delete_sql, (cutoff,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_sybase_table_missing(exc)

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return sybase_row_value(row, name, index)

    def _decode_artifact_row(self, row: Any) -> "StoredArtifact":
        return self._row_to_stored_artifact(row, deserializer=self._json_deserializer)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _row_to_stored_artifact(row: Any, *, deserializer: Any = decode_json) -> "StoredArtifact":
        session_raw = sybase_row_value(row, "session_id", 2)
        custom_raw = sybase_row_value(row, "custom_metadata", 7)
        mime_raw = sybase_row_value(row, "mime_type", 5)
        return cast(
            "StoredArtifact",
            {
                "app_name": str(sybase_row_value(row, "app_name", 0)),
                "user_id": str(sybase_row_value(row, "user_id", 1)),
                "session_id": str(session_raw) if session_raw else None,
                "filename": str(sybase_row_value(row, "filename", 3)),
                "version": int(sybase_row_value(row, "version", 4)),
                "mime_type": str(mime_raw) if mime_raw is not None else None,
                "canonical_uri": str(sybase_row_value(row, "canonical_uri", 6)),
                "custom_metadata": sybase_json_dict(custom_raw, deserializer=deserializer)
                if custom_raw is not None
                else None,
                "created_at": sybase_ensure_utc(sybase_row_value(row, "created_at", 8)),
            },
        )

    @staticmethod
    def _row_to_artifact_reference(row: Any) -> ArtifactReference:
        mime_raw = sybase_row_value(row, "mime_type")
        size_raw = sybase_row_value(row, "size")
        updated_raw = sybase_row_value(row, "updated")
        signed_raw = sybase_row_value(row, "signed_url")
        return ArtifactReference(
            uri=str(sybase_row_value(row, "canonical_uri")),
            version=int(sybase_row_value(row, "version")),
            content_type=str(mime_raw) if mime_raw is not None else None,
            size=int(size_raw) if size_raw is not None else None,
            updated=sybase_ensure_utc(updated_raw) if updated_raw is not None else None,
            signed_url=str(signed_raw) if signed_raw is not None else None,
        )


class SybaseSyncADKArtifactStore(_SybaseADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous SAP ASE / Sybase ADK artifact metadata store supporting ``ArtifactReference``."""

    __slots__ = ()

    def __init__(self, config: "SybaseSyncConfig", *, read_config: "SybaseSyncConfig | None" = None) -> None:
        """Initialize the synchronous SAP ASE / Sybase ADK artifact store."""
        super().__init__(config, read_config=read_config)


class SybaseAsyncADKArtifactStore(_SybaseADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous SAP ASE / Sybase ADK artifact metadata store supporting ``ArtifactReference``."""

    __slots__ = ()

    def __init__(self, config: "SybaseAsyncConfig", *, read_config: "SybaseAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous SAP ASE / Sybase ADK artifact store."""
        super().__init__(config, read_config=read_config)
