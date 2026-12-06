"""Oracle ADK artifact metadata stores."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
    adk_settings,
    resolve_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk._common import (
    detect_storage_mode_async,
    detect_storage_mode_sync,
    plsql_ignore_exists,
)
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    is_oracle_table_missing,
    oracle_ensure_utc,
    oracle_json_column_ddl,
    oracle_json_dumps,
    oracle_json_loads,
    oracle_row_value,
    oracle_table_ref,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.oracle.config import OracleAsyncConfig, OracleSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "OracleAsyncADKArtifactStore",
    "OracleSyncADKArtifactStore",
)


class _OracleADKArtifactSQLMixin:
    """Shared Oracle DDL and named-bind SQL builders for sync/async ADK artifact stores."""

    __slots__ = ()

    _unpack_params: ClassVar[bool] = False

    if TYPE_CHECKING:
        _artifact_table: str
        _json_deserializer: Any
        _json_serializer: Any
        _json_storage_override: str | None

    def _init_common(self: Any, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_json_codecs(config)
        self._json_storage_override = adk_settings(config).get("json_storage")

    def _build_artifact_table_ddl(self, storage_mode: str) -> str:
        return self._artifact_table_ddl(self._artifact_table, storage_mode)

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._artifact_table)
        meta_raw = (
            oracle_json_dumps(record["custom_metadata"], serializer=self._json_serializer)
            if record.get("custom_metadata") is not None
            else None
        )
        sql = (
            f"MERGE INTO {table_ref} target "
            "USING (SELECT :app_name AS app_name, :user_id AS user_id, :session_id AS session_id, "
            ":filename AS filename, :version AS version, :mime_type AS mime_type, "
            ":canonical_uri AS canonical_uri, :custom_metadata AS custom_metadata, :created_at AS created_at FROM DUAL) src "
            "ON (target.app_name = src.app_name AND target.user_id = src.user_id "
            "AND target.session_id = src.session_id AND target.filename = src.filename AND target.version = src.version) "
            "WHEN MATCHED THEN UPDATE SET target.mime_type = src.mime_type, target.canonical_uri = src.canonical_uri, "
            "target.custom_metadata = src.custom_metadata "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, session_id, filename, version, mime_type, "
            "canonical_uri, custom_metadata, created_at) "
            "VALUES (src.app_name, src.user_id, src.session_id, src.filename, src.version, src.mime_type, "
            "src.canonical_uri, src.custom_metadata, src.created_at)"
        )
        params: dict[str, Any] = {
            "app_name": record["app_name"],
            "user_id": record["user_id"],
            "session_id": record.get("session_id") or "",
            "filename": record["filename"],
            "version": record["version"],
            "mime_type": record.get("mime_type"),
            "canonical_uri": record["canonical_uri"],
            "custom_metadata": meta_raw,
            "created_at": oracle_ensure_utc(record.get("created_at")),
        }
        return sql, params

    def _insert_artifact_ref_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        reference: ArtifactReference,
        session_id: str | None,
        custom_metadata: dict[str, Any] | None,
    ) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._artifact_table)
        meta_raw = oracle_json_dumps(custom_metadata, serializer=self._json_serializer) if custom_metadata else None
        sql = (
            f"MERGE INTO {table_ref} target "
            "USING (SELECT :app_name AS app_name, :user_id AS user_id, :session_id AS session_id, "
            ":filename AS filename, :version AS version, :mime_type AS mime_type, "
            ":canonical_uri AS canonical_uri, :custom_metadata AS custom_metadata, "
            ":size_val AS size_val, :updated_at AS updated_at, :signed_url AS signed_url FROM DUAL) src "
            "ON (target.app_name = src.app_name AND target.user_id = src.user_id "
            "AND target.session_id = src.session_id AND target.filename = src.filename AND target.version = src.version) "
            "WHEN MATCHED THEN UPDATE SET target.mime_type = src.mime_type, target.canonical_uri = src.canonical_uri, "
            "target.custom_metadata = src.custom_metadata, target.size = src.size_val, "
            "target.updated = src.updated_at, target.signed_url = src.signed_url "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, session_id, filename, version, mime_type, "
            "canonical_uri, custom_metadata, size, updated, signed_url, created_at) "
            "VALUES (src.app_name, src.user_id, src.session_id, src.filename, src.version, src.mime_type, "
            "src.canonical_uri, src.custom_metadata, src.size_val, src.updated_at, src.signed_url, SYSTIMESTAMP)"
        )
        params: dict[str, Any] = {
            "app_name": app_name,
            "user_id": user_id,
            "session_id": session_id or "",
            "filename": filename,
            "version": int(reference.version) if reference.version is not None else 0,
            "mime_type": reference.content_type,
            "canonical_uri": reference.uri,
            "custom_metadata": meta_raw,
            "size_val": reference.size,
            "updated_at": oracle_ensure_utc(reference.updated) if reference.updated is not None else None,
            "signed_url": reference.signed_url,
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
        include_ref_cols: bool,
    ) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._artifact_table)
        cols = (
            "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, size, updated, signed_url, created_at"
            if include_ref_cols
            else "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, created_at"
        )
        params: dict[str, Any] = {
            "app_name": app_name,
            "user_id": user_id,
            "session_id": session_id or "",
            "filename": filename,
        }
        if version is not None:
            params["version"] = version
            sql = (
                f"SELECT {cols} FROM {table_ref} "
                "WHERE app_name = :app_name AND user_id = :user_id AND session_id = :session_id "
                "AND filename = :filename AND version = :version"
            )
            return sql, params
        sql = (
            f"SELECT {cols} FROM {table_ref} "
            "WHERE app_name = :app_name AND user_id = :user_id AND session_id = :session_id "
            "AND filename = :filename ORDER BY version DESC FETCH FIRST 1 ROWS ONLY"
        )
        return sql, params

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._artifact_table)
        if session_id is not None:
            sql = (
                f"SELECT DISTINCT filename FROM {table_ref} "
                "WHERE app_name = :app_name AND user_id = :user_id "
                "AND session_id IN ('', :session_id) ORDER BY filename ASC"
            )
            return sql, {"app_name": app_name, "user_id": user_id, "session_id": session_id}
        sql = (
            f"SELECT DISTINCT filename FROM {table_ref} "
            "WHERE app_name = :app_name AND user_id = :user_id AND session_id = '' ORDER BY filename ASC"
        )
        return sql, {"app_name": app_name, "user_id": user_id}

    def _list_artifact_versions_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, str]]:
        table_ref = oracle_table_ref(self._artifact_table)
        sql = (
            f"SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table_ref} "
            "WHERE app_name = :app_name AND user_id = :user_id AND session_id = :session_id "
            "AND filename = :filename ORDER BY version ASC"
        )
        return sql, {"app_name": app_name, "user_id": user_id, "session_id": session_id or "", "filename": filename}

    def _delete_artifact_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, str]]:
        table_ref = oracle_table_ref(self._artifact_table)
        sql = (
            f"DELETE FROM {table_ref} WHERE app_name = :app_name AND user_id = :user_id "
            "AND session_id = :session_id AND filename = :filename"
        )
        return sql, {"app_name": app_name, "user_id": user_id, "session_id": session_id or "", "filename": filename}

    def _get_next_version_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, dict[str, str]]:
        table_ref = oracle_table_ref(self._artifact_table)
        sql = (
            f"SELECT MAX(version) FROM {table_ref} "
            "WHERE app_name = :app_name AND user_id = :user_id AND session_id = :session_id AND filename = :filename"
        )
        return sql, {"app_name": app_name, "user_id": user_id, "session_id": session_id or "", "filename": filename}

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._artifact_table)
        cutoff = oracle_ensure_utc(before)
        cols = "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        if app_name is not None:
            select_sql = (
                f"SELECT {cols} FROM {table_ref} "
                "WHERE created_at < :before_ts AND app_name = :app_name ORDER BY created_at ASC"
            )
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < :before_ts AND app_name = :app_name"
            return select_sql, delete_sql, {"before_ts": cutoff, "app_name": app_name}
        select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < :before_ts ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < :before_ts"
        return select_sql, delete_sql, {"before_ts": cutoff}

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_oracle_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(row, deserializer=self._json_deserializer)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _artifact_table_ddl(artifact_table: str, storage_mode: str) -> str:
        """Build PL/SQL idempotent DDL for Oracle ADK artifacts and object references."""
        table_ref = oracle_table_ref(artifact_table)
        meta_col = oracle_json_column_ddl("custom_metadata", storage_mode, not_null=False)
        return plsql_ignore_exists(
            f"CREATE TABLE {table_ref} ("
            "app_name VARCHAR2(128) NOT NULL, "
            "user_id VARCHAR2(128) NOT NULL, "
            "session_id VARCHAR2(128) DEFAULT '' NOT NULL, "
            "filename VARCHAR2(512) NOT NULL, "
            "version NUMBER(10) NOT NULL, "
            "mime_type VARCHAR2(255), "
            "canonical_uri VARCHAR2(4000) NOT NULL, "
            f"{meta_col}, "
            "size NUMBER(19), "
            "updated TIMESTAMP WITH TIME ZONE, "
            "signed_url VARCHAR2(4000), "
            "created_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL, "
            "PRIMARY KEY (app_name, user_id, session_id, filename, version)"
            ")"
        )

    @staticmethod
    def _row_to_stored_artifact(row: Any, *, deserializer: Any = None) -> StoredArtifact:
        """Decode an Oracle artifact row into a ``StoredArtifact`` dictionary."""
        sess_raw = oracle_row_value(row, "session_id", 2)
        mime_raw = oracle_row_value(row, "mime_type", 5)
        meta_raw = oracle_row_value(row, "custom_metadata", 7)
        return cast(
            "StoredArtifact",
            {
                "app_name": str(oracle_row_value(row, "app_name", 0)),
                "user_id": str(oracle_row_value(row, "user_id", 1)),
                "session_id": str(sess_raw) if sess_raw else None,
                "filename": str(oracle_row_value(row, "filename", 3)),
                "version": int(oracle_row_value(row, "version", 4)),
                "mime_type": str(mime_raw) if mime_raw is not None else None,
                "canonical_uri": str(oracle_row_value(row, "canonical_uri", 6)),
                "custom_metadata": oracle_json_loads(meta_raw, deserializer=deserializer)
                if meta_raw is not None
                else None,
                "created_at": oracle_ensure_utc(oracle_row_value(row, "created_at", 8)),
            },
        )

    @staticmethod
    def _row_to_artifact_reference(row: Any) -> ArtifactReference:
        """Decode an Oracle artifact row into a ``vertebra.storage.ArtifactReference``."""
        mime_raw = oracle_row_value(row, "mime_type", 5)
        size_raw = oracle_row_value(row, "size", 8)
        updated_raw = oracle_row_value(row, "updated", 9)
        signed_raw = oracle_row_value(row, "signed_url", 10)
        return ArtifactReference(
            uri=str(oracle_row_value(row, "canonical_uri", 6)),
            version=int(oracle_row_value(row, "version", 4)),
            content_type=str(mime_raw) if mime_raw is not None else None,
            size=int(size_raw) if size_raw is not None else None,
            updated=oracle_ensure_utc(updated_raw) if updated_raw is not None else None,
            signed_url=str(signed_raw) if signed_raw is not None else None,
        )


class OracleSyncADKArtifactStore(_OracleADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous Oracle ADK artifact metadata store returning ``ArtifactReference``."""

    __slots__ = ("_json_storage_override",)

    def __init__(self, config: OracleSyncConfig, *, read_config: OracleSyncConfig | None = None) -> None:
        """Initialize synchronous Oracle artifact metadata store."""
        super().__init__(config, read_config=read_config)

    def create_table(self) -> None:
        """Create the Oracle artifact metadata table idempotently."""
        mode = detect_storage_mode_sync(self._config, self._json_storage_override)
        with self._config.provide_session() as driver:
            driver.execute_script(self._build_artifact_table_ddl(mode))
            driver.commit()


class OracleAsyncADKArtifactStore(_OracleADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous Oracle ADK artifact metadata store returning ``ArtifactReference``."""

    __slots__ = ("_json_storage_override",)

    def __init__(self, config: OracleAsyncConfig, *, read_config: OracleAsyncConfig | None = None) -> None:
        """Initialize asynchronous Oracle artifact metadata store."""
        super().__init__(config, read_config=read_config)

    async def create_table(self) -> None:
        """Asynchronously create Oracle artifact metadata table idempotently."""
        mode = await detect_storage_mode_async(self._config, self._json_storage_override)
        async with self._config.provide_session() as driver:
            await driver.execute_script(self._build_artifact_table_ddl(mode))
            await driver.commit()
