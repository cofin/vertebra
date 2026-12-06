"""PostgreSQL ADK artifact metadata stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
)
from vertebra.extensions.sqlspec.adapters.postgres.core import (
    POSTGRES_JSON_FALLBACK,
    is_pg_table_missing,
    pg_ensure_utc,
    pg_json_dumps,
    pg_json_loads,
    pg_row_value,
    pg_table_ref,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from datetime import datetime

    from vertebra.extensions.sqlspec.adapters.postgres.config import PostgresAsyncConfig, PostgresSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "PostgresAsyncADKArtifactStore",
    "PostgresSyncADKArtifactStore",
)


class _PostgresADKArtifactSQLMixin:
    """Shared PostgreSQL DDL and query builders for sync/async ADK artifact stores."""

    __slots__ = ()

    if TYPE_CHECKING:
        _artifact_table: str
        _json_deserializer: Any
        _json_serializer: Any

    def _build_artifact_table_ddl(self) -> str:
        return self._artifact_table_ddl(self._artifact_table)

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        table_ref = pg_table_ref(self._artifact_table)
        meta_raw = (
            pg_json_dumps(record["custom_metadata"], serializer=self._json_serializer)
            if record.get("custom_metadata") is not None
            else None
        )
        sql = (
            f"INSERT INTO {table_ref} (app_name, user_id, session_id, filename, version, mime_type, "
            "canonical_uri, custom_metadata, created_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9) "
            "ON CONFLICT (app_name, user_id, session_id, filename, version) DO UPDATE SET "
            "mime_type = EXCLUDED.mime_type, canonical_uri = EXCLUDED.canonical_uri, "
            "custom_metadata = EXCLUDED.custom_metadata"
        )
        params = (
            record["app_name"],
            record["user_id"],
            record.get("session_id") or "",
            record["filename"],
            record["version"],
            record.get("mime_type"),
            record["canonical_uri"],
            meta_raw,
            pg_ensure_utc(record.get("created_at")),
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
        table_ref = pg_table_ref(self._artifact_table)
        meta_raw = pg_json_dumps(custom_metadata, serializer=self._json_serializer) if custom_metadata else None
        sql = (
            f"INSERT INTO {table_ref} (app_name, user_id, session_id, filename, version, mime_type, "
            "canonical_uri, custom_metadata, size, updated, signed_url, created_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10, $11, CURRENT_TIMESTAMP) "
            "ON CONFLICT (app_name, user_id, session_id, filename, version) DO UPDATE SET "
            "mime_type = EXCLUDED.mime_type, canonical_uri = EXCLUDED.canonical_uri, "
            "custom_metadata = EXCLUDED.custom_metadata, size = EXCLUDED.size, "
            "updated = EXCLUDED.updated, signed_url = EXCLUDED.signed_url"
        )
        params = (
            app_name,
            user_id,
            session_id or "",
            filename,
            int(reference.version) if reference.version is not None else 0,
            reference.content_type,
            reference.uri,
            meta_raw,
            reference.size,
            pg_ensure_utc(reference.updated) if reference.updated is not None else None,
            reference.signed_url,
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
        table_ref = pg_table_ref(self._artifact_table)
        sess_val = session_id or ""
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
                "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4 AND version = $5"
            )
            return sql, (app_name, user_id, sess_val, filename, version)
        sql = (
            f"SELECT {cols} FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4 "
            "ORDER BY version DESC LIMIT 1"
        )
        return sql, (app_name, user_id, sess_val, filename)

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = pg_table_ref(self._artifact_table)
        if session_id is not None:
            sql = (
                f"SELECT DISTINCT filename FROM {table_ref} "
                "WHERE app_name = $1 AND user_id = $2 AND session_id IN ('', $3) ORDER BY filename ASC"
            )
            return sql, (app_name, user_id, session_id)
        sql = (
            f"SELECT DISTINCT filename FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = '' ORDER BY filename ASC"
        )
        return sql, (app_name, user_id)

    def _list_artifact_versions_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = pg_table_ref(self._artifact_table)
        sql = (
            f"SELECT app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            f"custom_metadata, created_at FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4 ORDER BY version ASC"
        )
        return sql, (app_name, user_id, session_id or "", filename)

    def _delete_artifact_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = pg_table_ref(self._artifact_table)
        sql = f"DELETE FROM {table_ref} WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4"
        return sql, (app_name, user_id, session_id or "", filename)

    def _get_next_version_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = pg_table_ref(self._artifact_table)
        sql = (
            f"SELECT MAX(version) FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4"
        )
        return sql, (app_name, user_id, session_id or "", filename)

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        table_ref = pg_table_ref(self._artifact_table)
        cutoff = pg_ensure_utc(before)
        cols = "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        if app_name is not None:
            select_sql = (
                f"SELECT {cols} FROM {table_ref} WHERE created_at < $1 AND app_name = $2 ORDER BY created_at ASC"
            )
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < $1 AND app_name = $2"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < $1 ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < $1"
        return select_sql, delete_sql, (cutoff,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_pg_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(row, deserializer=self._json_deserializer)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _artifact_table_ddl(artifact_table: str) -> str:
        """Build PostgreSQL DDL for ADK artifacts and object storage references."""
        table_ref = pg_table_ref(artifact_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "session_id VARCHAR(128) NOT NULL DEFAULT '', "
            "filename VARCHAR(512) NOT NULL, "
            "version INTEGER NOT NULL, "
            "mime_type VARCHAR(255), "
            "canonical_uri TEXT NOT NULL, "
            f"custom_metadata {POSTGRES_JSON_FALLBACK}, "
            "size BIGINT, "
            "updated TIMESTAMPTZ, "
            "signed_url TEXT, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "PRIMARY KEY (app_name, user_id, session_id, filename, version)"
            ");"
        )

    @staticmethod
    def _row_to_stored_artifact(row: Any, *, deserializer: Any = None) -> StoredArtifact:
        """Decode a PostgreSQL artifact row into a ``StoredArtifact`` dictionary."""
        session_raw = pg_row_value(row, "session_id", 2)
        mime_raw = pg_row_value(row, "mime_type", 5)
        meta_raw = pg_row_value(row, "custom_metadata", 7)
        return cast(
            "StoredArtifact",
            {
                "app_name": str(pg_row_value(row, "app_name", 0)),
                "user_id": str(pg_row_value(row, "user_id", 1)),
                "session_id": str(session_raw) if session_raw else None,
                "filename": str(pg_row_value(row, "filename", 3)),
                "version": int(pg_row_value(row, "version", 4)),
                "mime_type": str(mime_raw) if mime_raw is not None else None,
                "canonical_uri": str(pg_row_value(row, "canonical_uri", 6)),
                "custom_metadata": pg_json_loads(meta_raw, deserializer=deserializer) if meta_raw is not None else None,
                "created_at": pg_ensure_utc(pg_row_value(row, "created_at", 8)),
            },
        )

    @staticmethod
    def _row_to_artifact_reference(row: Any) -> ArtifactReference:
        """Decode an artifact row into a ``vertebra.storage.ArtifactReference``."""
        mime_raw = pg_row_value(row, "mime_type", 5)
        size_raw = pg_row_value(row, "size", 8)
        updated_raw = pg_row_value(row, "updated", 9)
        signed_raw = pg_row_value(row, "signed_url", 10)
        return ArtifactReference(
            uri=str(pg_row_value(row, "canonical_uri", 6)),
            version=int(pg_row_value(row, "version", 4)),
            content_type=str(mime_raw) if mime_raw is not None else None,
            size=int(size_raw) if size_raw is not None else None,
            updated=pg_ensure_utc(updated_raw) if updated_raw is not None else None,
            signed_url=str(signed_raw) if signed_raw is not None else None,
        )


class PostgresSyncADKArtifactStore(_PostgresADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous PostgreSQL ADK artifact metadata store returning ``ArtifactReference``."""

    __slots__ = ()

    def __init__(self, config: PostgresSyncConfig, *, read_config: PostgresSyncConfig | None = None) -> None:
        """Initialize the synchronous PostgreSQL ADK artifact store."""
        super().__init__(config, read_config=read_config)


class PostgresAsyncADKArtifactStore(_PostgresADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous PostgreSQL ADK artifact metadata store returning ``ArtifactReference``."""

    __slots__ = ()

    def __init__(self, config: PostgresAsyncConfig, *, read_config: PostgresAsyncConfig | None = None) -> None:
        """Initialize the asynchronous PostgreSQL ADK artifact store."""
        super().__init__(config, read_config=read_config)
