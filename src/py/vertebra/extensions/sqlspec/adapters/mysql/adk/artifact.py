"""MySQL and MariaDB ADK artifact metadata stores."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.utils.serializers import from_json

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
    adk_settings,
    ensure_utc,
)
from vertebra.extensions.sqlspec.adapters.mysql.adk._common import (
    MYSQL_ADK_EXTENSION_OPTIONS,
    naive_utc,
    resolve_mysql_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.mysql.core import (
    is_mysql_table_missing,
    mysql_json_dict,
    mysql_table_options,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from sqlspec.extensions.adk.artifact import StoredArtifact

    from vertebra.extensions.sqlspec.adapters.mysql.config import MySQLAsyncConfig, MySQLSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "MySQLAsyncADKArtifactStore",
    "MySQLSyncADKArtifactStore",
)


class _MySQLADKArtifactSQLMixin:
    """Shared MySQL DDL and query builders for synchronous and asynchronous ADK artifact stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mysql"
    extension_config_options: ClassVar[frozenset[str]] = MYSQL_ADK_EXTENSION_OPTIONS
    _transactional_artifact_delete: ClassVar[bool] = True

    _config: Any
    _artifact_table: str
    _json_serializer: Any
    _json_deserializer: Any

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_mysql_json_codecs(config)

    def _build_artifact_table_ddl(self) -> str:
        adk_cfg = adk_settings(self._config)
        table_options = mysql_table_options(adk_cfg, "artifact_table_options")
        return (
            f"CREATE TABLE IF NOT EXISTS {self._artifact_table} (\n"
            "    app_name VARCHAR(128) NOT NULL,\n"
            "    user_id VARCHAR(128) NOT NULL,\n"
            "    session_id VARCHAR(128) NOT NULL DEFAULT '',\n"
            "    filename VARCHAR(512) NOT NULL,\n"
            "    version INTEGER NOT NULL,\n"
            "    mime_type VARCHAR(255),\n"
            "    canonical_uri TEXT NOT NULL,\n"
            "    custom_metadata JSON,\n"
            "    size BIGINT,\n"
            "    updated DATETIME(6),\n"
            "    signed_url TEXT,\n"
            "    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\n"
            "    PRIMARY KEY (app_name, user_id, session_id, filename, version)\n"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci{table_options};"
        )

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        session_val = record["session_id"] if record["session_id"] is not None else ""
        meta = record.get("custom_metadata")
        sql = (
            f"INSERT INTO {self._artifact_table} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON DUPLICATE KEY UPDATE mime_type = VALUES(mime_type), canonical_uri = VALUES(canonical_uri), "
            "custom_metadata = VALUES(custom_metadata)"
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
            naive_utc(record["created_at"]),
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
            f"INSERT INTO {self._artifact_table} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, size, updated, signed_url, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON DUPLICATE KEY UPDATE mime_type = VALUES(mime_type), canonical_uri = VALUES(canonical_uri), "
            "custom_metadata = VALUES(custom_metadata), size = VALUES(size), updated = VALUES(updated), "
            "signed_url = VALUES(signed_url)"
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
            naive_utc(reference.updated) if reference.updated is not None else None,
            reference.signed_url,
            naive_utc(now_dt),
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
        cols = (
            "*"
            if include_ref_cols
            else "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        )
        if version is not None:
            sql = (
                f"SELECT {cols} FROM {self._artifact_table} "
                "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ? LIMIT 1"
            )
            return sql, (app_name, user_id, session_val, filename, version)
        sql = (
            f"SELECT {cols} FROM {self._artifact_table} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? "
            "ORDER BY version DESC LIMIT 1"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        if session_id is not None:
            sql = (
                f"SELECT DISTINCT filename FROM {self._artifact_table} "
                "WHERE app_name = ? AND user_id = ? AND session_id IN ('', ?) ORDER BY filename ASC"
            )
            return sql, (app_name, user_id, session_id)
        sql = (
            f"SELECT DISTINCT filename FROM {self._artifact_table} "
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
            f"FROM {self._artifact_table} "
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
            f"DELETE FROM {self._artifact_table} WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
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
            f"SELECT MAX(version) FROM {self._artifact_table} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        cutoff = naive_utc(before)
        cols = "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        if app_name is not None:
            select_sql = (
                f"SELECT {cols} FROM {self._artifact_table} "
                "WHERE created_at < ? AND app_name = ? ORDER BY created_at ASC"
            )
            delete_sql = f"DELETE FROM {self._artifact_table} WHERE created_at < ? AND app_name = ?"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT {cols} FROM {self._artifact_table} WHERE created_at < ? ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {self._artifact_table} WHERE created_at < ?"
        return select_sql, delete_sql, (cutoff,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_mysql_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(row, deserializer=self._json_deserializer)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _row_to_stored_artifact(row: Mapping[str, Any], *, deserializer: Any = from_json) -> StoredArtifact:
        """Decode a MySQL artifact row mapping into a ``StoredArtifact``."""
        session_raw = row.get("session_id")
        custom_raw = row.get("custom_metadata")
        return cast(
            "StoredArtifact",
            {
                "app_name": str(row["app_name"]),
                "user_id": str(row["user_id"]),
                "session_id": str(session_raw) if session_raw else None,
                "filename": str(row["filename"]),
                "version": int(row["version"]),
                "mime_type": str(row["mime_type"]) if row.get("mime_type") is not None else None,
                "canonical_uri": str(row["canonical_uri"]),
                "custom_metadata": mysql_json_dict(custom_raw, deserializer=deserializer)
                if custom_raw is not None
                else None,
                "created_at": ensure_utc(row["created_at"]),
            },
        )

    @staticmethod
    def _row_to_artifact_reference(row: Mapping[str, Any]) -> ArtifactReference:
        """Decode a MySQL artifact row mapping into an ``ArtifactReference``."""
        raw_updated = row.get("updated")
        return ArtifactReference(
            uri=str(row["canonical_uri"]),
            version=int(row["version"]),
            content_type=str(row["mime_type"]) if row.get("mime_type") is not None else None,
            size=int(row["size"]) if row.get("size") is not None else None,
            updated=ensure_utc(raw_updated) if raw_updated is not None else None,
            signed_url=str(row["signed_url"]) if row.get("signed_url") is not None else None,
        )


class MySQLSyncADKArtifactStore(_MySQLADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous MySQL ADK artifact metadata store supporting ``ArtifactReference`` records."""

    __slots__ = ()

    def __init__(self, config: MySQLSyncConfig, *, read_config: MySQLSyncConfig | None = None) -> None:
        """Initialize the synchronous MySQL ADK artifact store."""
        super().__init__(config, read_config=read_config)


class MySQLAsyncADKArtifactStore(_MySQLADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous MySQL ADK artifact metadata store supporting ``ArtifactReference`` records."""

    __slots__ = ()

    def __init__(self, config: MySQLAsyncConfig, *, read_config: MySQLAsyncConfig | None = None) -> None:
        """Initialize the asynchronous MySQL ADK artifact store."""
        super().__init__(config, read_config=read_config)
