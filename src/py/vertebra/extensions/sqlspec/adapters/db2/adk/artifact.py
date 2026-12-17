"""IBM Db2 LUW ADK artifact metadata stores."""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec.adapters.db2.adk._common import (
    DB2_ADK_EXTENSION_OPTIONS,
    JSON_COLUMN_TYPE,
    create_table_if_not_exists_sql,
    db2_naive_utc,
    resolve_db2_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_ensure_utc,
    db2_json_dict,
    db2_row_value,
    db2_table_ref,
    is_db2_table_missing,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.db2.config import DB2AsyncConfig, DB2SyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DB2AsyncADKArtifactStore",
    "DB2SyncADKArtifactStore",
)


class _DB2ADKArtifactSQLMixin:
    """Shared IBM Db2 DDL and query builders for synchronous and asynchronous ADK artifact stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_db2"
    extension_config_options: ClassVar[frozenset[str]] = DB2_ADK_EXTENSION_OPTIONS
    _transactional_artifact_delete: ClassVar[bool] = True

    _config: Any
    _artifact_table: str
    _json_serializer: Any
    _json_deserializer: Any

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_db2_json_codecs(config)

    def _build_artifact_table_ddl(self) -> str:
        ddl = (
            f"CREATE TABLE {db2_table_ref(self._artifact_table)} ("
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "session_id VARCHAR(128) NOT NULL DEFAULT '', "
            "filename VARCHAR(512) NOT NULL, "
            "version INTEGER NOT NULL, "
            "mime_type VARCHAR(255), "
            "canonical_uri VARCHAR(2048) NOT NULL, "
            f"custom_metadata {JSON_COLUMN_TYPE}, "
            "size BIGINT, "
            "updated TIMESTAMP, "
            "signed_url VARCHAR(2048), "
            "created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
            "PRIMARY KEY (app_name, user_id, session_id, filename, version)"
            ")"
        )
        return create_table_if_not_exists_sql(ddl)

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        session_val = record["session_id"] if record["session_id"] is not None else ""
        meta = record.get("custom_metadata")
        sql = (
            f"MERGE INTO {db2_table_ref(self._artifact_table)} AS target "
            "USING (VALUES ("
            "CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), "
            "CAST(? AS VARCHAR(512)), CAST(? AS INTEGER), CAST(? AS VARCHAR(255)), "
            f"CAST(? AS VARCHAR(2048)), CAST(? AS {JSON_COLUMN_TYPE}), CAST(? AS TIMESTAMP)"
            ")) AS src ("
            "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
            ") "
            "ON (target.app_name = src.app_name AND target.user_id = src.user_id "
            "AND target.session_id = src.session_id AND target.filename = src.filename AND target.version = src.version) "
            "WHEN MATCHED THEN UPDATE SET mime_type = src.mime_type, canonical_uri = src.canonical_uri, "
            "custom_metadata = src.custom_metadata "
            "WHEN NOT MATCHED THEN INSERT ("
            "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
            ") VALUES ("
            "src.app_name, src.user_id, src.session_id, src.filename, src.version, "
            "src.mime_type, src.canonical_uri, src.custom_metadata, src.created_at"
            ")"
        )
        params = (
            record["app_name"],
            record["user_id"],
            session_val,
            record["filename"],
            int(record["version"]),
            record.get("mime_type"),
            record["canonical_uri"],
            self._json_serializer(meta) if meta is not None else None,
            db2_naive_utc(record["created_at"]),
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
        sql = (
            f"MERGE INTO {db2_table_ref(self._artifact_table)} AS target "
            "USING (VALUES ("
            "CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), "
            "CAST(? AS VARCHAR(512)), CAST(? AS INTEGER), CAST(? AS VARCHAR(255)), "
            f"CAST(? AS VARCHAR(2048)), CAST(? AS {JSON_COLUMN_TYPE}), CAST(? AS BIGINT), "
            "CAST(? AS TIMESTAMP), CAST(? AS VARCHAR(2048)), CAST(? AS TIMESTAMP)"
            ")) AS src ("
            "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, size, updated, signed_url, created_at"
            ") "
            "ON (target.app_name = src.app_name AND target.user_id = src.user_id "
            "AND target.session_id = src.session_id AND target.filename = src.filename AND target.version = src.version) "
            "WHEN MATCHED THEN UPDATE SET mime_type = src.mime_type, canonical_uri = src.canonical_uri, "
            "custom_metadata = src.custom_metadata, size = src.size, updated = src.updated, signed_url = src.signed_url "
            "WHEN NOT MATCHED THEN INSERT ("
            "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, size, updated, signed_url, created_at"
            ") VALUES ("
            "src.app_name, src.user_id, src.session_id, src.filename, src.version, src.mime_type, "
            "src.canonical_uri, src.custom_metadata, src.size, src.updated, src.signed_url, src.created_at"
            ")"
        )
        params = (
            app_name,
            user_id,
            session_val,
            filename,
            int(reference.version),
            reference.content_type,
            reference.uri,
            self._json_serializer(custom_metadata) if custom_metadata is not None else None,
            reference.size,
            db2_naive_utc(reference.updated) if reference.updated is not None else None,
            reference.signed_url,
            db2_naive_utc(now_dt),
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
        table_ref = db2_table_ref(self._artifact_table)
        cols = (
            "canonical_uri, version, mime_type, size, updated, signed_url"
            if include_ref_cols
            else "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        )
        if version is not None:
            sql = (
                f"SELECT {cols} FROM {table_ref} "
                "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ? "
                "FETCH FIRST 1 ROWS ONLY"
            )
            return sql, (app_name, user_id, session_val, filename, version)
        sql = (
            f"SELECT {cols} FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? "
            "ORDER BY version DESC FETCH FIRST 1 ROWS ONLY"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._artifact_table)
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
            f"FROM {db2_table_ref(self._artifact_table)} "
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
            f"DELETE FROM {db2_table_ref(self._artifact_table)} "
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
            f"SELECT MAX(version) FROM {db2_table_ref(self._artifact_table)} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        cutoff = db2_naive_utc(before)
        table_ref = db2_table_ref(self._artifact_table)
        cols = "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        if app_name is not None:
            select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < ? AND app_name = ? ORDER BY created_at ASC"
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ? AND app_name = ?"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < ? ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ?"
        return select_sql, delete_sql, (cutoff,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_db2_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(row, deserializer=self._json_deserializer)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _row_to_stored_artifact(row: Any, *, deserializer: Any = decode_json) -> StoredArtifact:
        session_raw = db2_row_value(row, "session_id", 2)
        custom_raw = db2_row_value(row, "custom_metadata", 7)
        mime_raw = db2_row_value(row, "mime_type", 5)
        return cast(
            "StoredArtifact",
            {
                "app_name": str(db2_row_value(row, "app_name", 0)),
                "user_id": str(db2_row_value(row, "user_id", 1)),
                "session_id": str(session_raw) if session_raw else None,
                "filename": str(db2_row_value(row, "filename", 3)),
                "version": int(db2_row_value(row, "version", 4)),
                "mime_type": str(mime_raw) if mime_raw is not None else None,
                "canonical_uri": str(db2_row_value(row, "canonical_uri", 6)),
                "custom_metadata": db2_json_dict(custom_raw, deserializer=deserializer)
                if custom_raw is not None
                else None,
                "created_at": db2_ensure_utc(db2_row_value(row, "created_at", 8)),
            },
        )

    @staticmethod
    def _row_to_artifact_reference(row: Any) -> ArtifactReference:
        mime_raw = db2_row_value(row, "mime_type", 2)
        size_raw = db2_row_value(row, "size", 3)
        updated_raw = db2_row_value(row, "updated", 4)
        signed_raw = db2_row_value(row, "signed_url", 5)
        return ArtifactReference(
            uri=str(db2_row_value(row, "canonical_uri", 0)),
            version=int(db2_row_value(row, "version", 1)),
            content_type=str(mime_raw) if mime_raw is not None else None,
            size=int(size_raw) if size_raw is not None else None,
            updated=db2_ensure_utc(updated_raw) if updated_raw is not None else None,
            signed_url=str(signed_raw) if signed_raw is not None else None,
        )


class DB2SyncADKArtifactStore(_DB2ADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous IBM Db2 ADK artifact metadata store supporting ``ArtifactReference``."""

    __slots__ = ()

    def __init__(self, config: "DB2SyncConfig", *, read_config: "DB2SyncConfig | None" = None) -> None:
        """Initialize the synchronous IBM Db2 ADK artifact store."""
        super().__init__(config, read_config=read_config)


class DB2AsyncADKArtifactStore(_DB2ADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous IBM Db2 ADK artifact metadata store supporting ``ArtifactReference``."""

    __slots__ = ()

    def __init__(self, config: "DB2AsyncConfig", *, read_config: "DB2AsyncConfig | None" = None) -> None:
        """Initialize the asynchronous IBM Db2 ADK artifact store."""
        super().__init__(config, read_config=read_config)
