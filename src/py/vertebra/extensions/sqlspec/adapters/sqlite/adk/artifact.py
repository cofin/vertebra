"""SQLite ADK artifact metadata stores."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.utils.serializers import from_json, to_json

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
)
from vertebra.extensions.sqlspec.adapters.sqlite.adk._common import _SQLiteADKCommonMixin
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    datetime_to_julian,
    julian_to_datetime,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from sqlspec.extensions.adk.artifact import StoredArtifact

    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SQLiteAsyncADKArtifactStore",
    "SQLiteSyncADKArtifactStore",
)


class _SQLiteADKArtifactSQLMixin(_SQLiteADKCommonMixin):
    """Shared SQLite DDL and query builders for synchronous and asynchronous ADK artifact stores."""

    __slots__ = ()

    _transactional_artifact_delete: ClassVar[bool] = True

    if TYPE_CHECKING:
        _artifact_table: str

    def _build_artifact_table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._artifact_table} (\n"
            "    app_name TEXT NOT NULL,\n"
            "    user_id TEXT NOT NULL,\n"
            "    session_id TEXT NOT NULL DEFAULT '',\n"
            "    filename TEXT NOT NULL,\n"
            "    version INTEGER NOT NULL,\n"
            "    mime_type TEXT,\n"
            "    canonical_uri TEXT NOT NULL,\n"
            "    custom_metadata TEXT,\n"
            "    size INTEGER,\n"
            "    updated REAL,\n"
            "    signed_url TEXT,\n"
            "    created_at REAL NOT NULL,\n"
            "    PRIMARY KEY (app_name, user_id, session_id, filename, version)\n"
            ");"
        )

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        session_val = record["session_id"] if record["session_id"] is not None else ""
        meta = record.get("custom_metadata")
        sql = (
            f"INSERT INTO {self._artifact_table} "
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
            to_json(meta) if meta is not None else None,
            datetime_to_julian(record["created_at"]),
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
            to_json(custom_metadata) if custom_metadata is not None else None,
            reference.size,
            datetime_to_julian(reference.updated) if reference.updated is not None else None,
            reference.signed_url,
            datetime_to_julian(now_dt),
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
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version DESC LIMIT 1"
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
            f"FROM {self._artifact_table} WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version ASC"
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
        cutoff = datetime_to_julian(before)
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

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(row)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _row_to_stored_artifact(row: Mapping[str, Any]) -> StoredArtifact:
        """Convert a SQLite artifact row mapping into a ``StoredArtifact`` record."""
        raw_session = row.get("session_id")
        raw_meta = row.get("custom_metadata")
        return cast(
            "StoredArtifact",
            {
                "app_name": str(row["app_name"]),
                "user_id": str(row["user_id"]),
                "session_id": str(raw_session) if raw_session else None,
                "filename": str(row["filename"]),
                "version": int(row["version"]),
                "mime_type": row.get("mime_type"),
                "canonical_uri": str(row["canonical_uri"]),
                "custom_metadata": from_json(raw_meta) if raw_meta else None,
                "created_at": julian_to_datetime(row["created_at"]) or datetime.now(UTC),
            },
        )

    @staticmethod
    def _row_to_artifact_reference(row: Mapping[str, Any]) -> ArtifactReference:
        """Convert a SQLite artifact row mapping into an ``ArtifactReference``."""
        updated_val = row.get("updated") if row.get("updated") is not None else row.get("created_at")
        raw_size = row.get("size")
        return ArtifactReference(
            uri=str(row["canonical_uri"]),
            version=int(row["version"]),
            content_type=str(row["mime_type"]) if row.get("mime_type") is not None else None,
            size=int(raw_size) if raw_size is not None else None,
            updated=julian_to_datetime(updated_val) if updated_val is not None else None,
            signed_url=str(row["signed_url"]) if row.get("signed_url") is not None else None,
        )


class SQLiteSyncADKArtifactStore(_SQLiteADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous SQLite ADK artifact metadata store supporting ``ArtifactReference`` records."""

    __slots__ = ("_configured_driver_ids", "_pragma_statements")

    def __init__(self, config: SQLiteSyncConfig, *, read_config: SQLiteSyncConfig | None = None) -> None:
        """Initialize the synchronous SQLite ADK artifact store."""
        super().__init__(config, read_config=read_config)


class SQLiteAsyncADKArtifactStore(_SQLiteADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous SQLite ADK artifact metadata store supporting ``ArtifactReference`` records."""

    __slots__ = ("_configured_driver_ids", "_pragma_statements")

    def __init__(self, config: SQLiteAsyncConfig, *, read_config: SQLiteAsyncConfig | None = None) -> None:
        """Initialize the asynchronous SQLite ADK artifact store."""
        super().__init__(config, read_config=read_config)
