"""DuckDB ADK artifact metadata stores."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
    ensure_utc,
)
from vertebra.extensions.sqlspec.adapters.duckdb.adk._common import DUCKDB_ADK_EXTENSION_OPTIONS
from vertebra.extensions.sqlspec.adapters.duckdb.core import (
    duckdb_json_dict,
    format_duckdb_identifier,
    is_duckdb_table_missing,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.duckdb.config import DuckDBAsyncConfig, DuckDBSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DuckDBAsyncADKArtifactStore",
    "DuckDBSyncADKArtifactStore",
)


class _DuckDBADKArtifactSQLMixin:
    """Shared DuckDB DDL and SQL query builders for sync and async ADK artifact stores."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_duckdb"
    extension_config_options: ClassVar[frozenset[str]] = DUCKDB_ADK_EXTENSION_OPTIONS
    _transactional_artifact_delete: ClassVar[bool] = True

    if TYPE_CHECKING:
        _artifact_table: str

    def _build_artifact_table_ddl(self) -> str:
        table_ref = format_duckdb_identifier(self._artifact_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} (\n"
            "    app_name VARCHAR NOT NULL,\n"
            "    user_id VARCHAR NOT NULL,\n"
            "    session_id VARCHAR NOT NULL DEFAULT '',\n"
            "    filename VARCHAR NOT NULL,\n"
            "    version BIGINT NOT NULL,\n"
            "    mime_type VARCHAR,\n"
            "    canonical_uri VARCHAR NOT NULL,\n"
            "    custom_metadata VARCHAR,\n"
            "    size BIGINT,\n"
            "    updated TIMESTAMPTZ,\n"
            "    signed_url VARCHAR,\n"
            "    created_at TIMESTAMPTZ NOT NULL,\n"
            "    PRIMARY KEY (app_name, user_id, session_id, filename, version)\n"
            ");"
        )

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        table_ref = format_duckdb_identifier(self._artifact_table)
        session_val = record.get("session_id") or ""
        meta = record.get("custom_metadata")
        sql = (
            f"INSERT INTO {table_ref} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            record["app_name"],
            record["user_id"],
            session_val,
            record["filename"],
            int(record["version"]),
            record.get("mime_type"),
            record["canonical_uri"],
            encode_json(meta) if meta is not None else None,
            ensure_utc(record.get("created_at")).isoformat(),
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
        table_ref = format_duckdb_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        now_dt = reference.updated or datetime.now(UTC)
        sql = (
            f"INSERT INTO {table_ref} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, size, updated, signed_url, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            app_name,
            user_id,
            session_val,
            filename,
            int(reference.version),
            reference.content_type,
            reference.uri,
            encode_json(custom_metadata) if custom_metadata is not None else None,
            reference.size,
            ensure_utc(reference.updated).isoformat() if reference.updated is not None else None,
            reference.signed_url,
            ensure_utc(now_dt).isoformat(),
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
        table_ref = format_duckdb_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        if version is not None:
            sql = (
                f"SELECT * FROM {table_ref} "
                "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ? LIMIT 1"
            )
            return sql, (app_name, user_id, session_val, filename, int(version))
        sql = (
            f"SELECT * FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version DESC LIMIT 1"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = format_duckdb_identifier(self._artifact_table)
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
        table_ref = format_duckdb_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        sql = (
            f"SELECT * FROM {table_ref} "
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
        table_ref = format_duckdb_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        sql = f"DELETE FROM {table_ref} WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        return sql, (app_name, user_id, session_val, filename)

    def _get_next_version_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = format_duckdb_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        sql = (
            f"SELECT MAX(version) FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        table_ref = format_duckdb_identifier(self._artifact_table)
        cutoff = ensure_utc(before).isoformat()
        if app_name is not None:
            select_sql = f"SELECT * FROM {table_ref} WHERE created_at < ? AND app_name = ? ORDER BY created_at ASC"
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ? AND app_name = ?"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT * FROM {table_ref} WHERE created_at < ? ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ?"
        return select_sql, delete_sql, (cutoff,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_duckdb_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_artifact_record(row)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _ensure_optional_utc(value: Any) -> datetime | None:
        if value is None:
            return None
        return ensure_utc(value)

    @staticmethod
    def _row_to_artifact_reference(row: Mapping[str, Any]) -> ArtifactReference:
        size_val = row.get("size")
        updated_val = row.get("updated") or row.get("created_at")
        return ArtifactReference(
            uri=str(row["canonical_uri"]),
            version=int(row["version"]),
            content_type=str(row["mime_type"]) if row.get("mime_type") is not None else None,
            size=int(size_val) if size_val is not None else None,
            updated=_DuckDBADKArtifactSQLMixin._ensure_optional_utc(updated_val),
            signed_url=str(row["signed_url"]) if row.get("signed_url") is not None else None,
        )

    @staticmethod
    def _row_to_artifact_record(row: Mapping[str, Any]) -> StoredArtifact:
        meta_raw = row.get("custom_metadata")
        return cast(
            "StoredArtifact",
            {
                "app_name": str(row["app_name"]),
                "user_id": str(row["user_id"]),
                "session_id": str(row["session_id"]) if row.get("session_id") else None,
                "filename": str(row["filename"]),
                "version": int(row["version"]),
                "mime_type": str(row["mime_type"]) if row.get("mime_type") is not None else None,
                "canonical_uri": str(row["canonical_uri"]),
                "custom_metadata": duckdb_json_dict(meta_raw) if meta_raw is not None else None,
                "created_at": ensure_utc(row.get("created_at")),
            },
        )


class DuckDBSyncADKArtifactStore(_DuckDBADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous DuckDB ADK artifact metadata store backed by `ArtifactReference`."""

    __slots__ = ()

    def __init__(self, config: DuckDBSyncConfig, *, read_config: DuckDBSyncConfig | None = None) -> None:
        """Initialize the synchronous DuckDB ADK artifact store."""
        super().__init__(config, read_config=read_config)


class DuckDBAsyncADKArtifactStore(_DuckDBADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous DuckDB ADK artifact metadata store backed by `ArtifactReference`."""

    __slots__ = ()

    def __init__(self, config: DuckDBAsyncConfig, *, read_config: DuckDBAsyncConfig | None = None) -> None:
        """Initialize the asynchronous DuckDB ADK artifact store."""
        super().__init__(config, read_config=read_config)
