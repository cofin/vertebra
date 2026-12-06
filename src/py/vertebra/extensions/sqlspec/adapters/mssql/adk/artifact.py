"""SQL Server (MSSQL) ADK artifact metadata stores."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.utils.serializers import from_json

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk._common import (
    JSON_FALLBACK_TYPE,
    MSSQL_ADK_EXTENSION_OPTIONS,
    detect_json_type_async,
    detect_json_type_sync,
    resolve_json_init,
    resolve_mssql_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.mssql.core import (
    escape_sql_literal,
    is_mssql_table_missing,
    mssql_constraint_ref,
    mssql_ensure_utc,
    mssql_json_dict,
    mssql_row_value,
    mssql_table_ref,
    split_schema_and_table,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from sqlspec.extensions.adk.artifact import StoredArtifact

    from vertebra.extensions.sqlspec.adapters.mssql.config import MSSQLAsyncConfig, MSSQLSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "MSSQLAsyncADKArtifactStore",
    "MSSQLSyncADKArtifactStore",
)


class _MSSQLADKArtifactSQLMixin:
    """Shared T-SQL DDL and query builders for synchronous and asynchronous ADK artifact stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mssql"
    extension_config_options: ClassVar[frozenset[str]] = MSSQL_ADK_EXTENSION_OPTIONS
    _transactional_artifact_delete: ClassVar[bool] = True

    _config: Any
    _artifact_table: str
    _json_serializer: Any
    _json_deserializer: Any
    _native_json: bool | None
    _json_column_type: str | None

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_mssql_json_codecs(config)
        self._native_json, self._json_column_type = resolve_json_init(config)

    def _build_artifact_table_ddl(self) -> str:
        json_col_type = self._json_column_type or JSON_FALLBACK_TYPE
        schema_name, table_name = split_schema_and_table(self._artifact_table)
        return (
            "IF NOT EXISTS ("
            f"SELECT 1 FROM sys.tables WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ")\nBEGIN\n"
            f"    CREATE TABLE {mssql_table_ref(self._artifact_table)} (\n"
            "        app_name NVARCHAR(128) NOT NULL,\n"
            "        user_id NVARCHAR(128) NOT NULL,\n"
            "        session_id NVARCHAR(128) NOT NULL DEFAULT N'',\n"
            "        filename NVARCHAR(512) NOT NULL,\n"
            "        version INT NOT NULL,\n"
            "        mime_type NVARCHAR(255) NULL,\n"
            "        canonical_uri NVARCHAR(MAX) NOT NULL,\n"
            f"        custom_metadata {json_col_type} NULL,\n"
            "        size BIGINT NULL,\n"
            "        updated DATETIMEOFFSET(6) NULL,\n"
            "        signed_url NVARCHAR(MAX) NULL,\n"
            f"        created_at DATETIMEOFFSET(6) NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._artifact_table, 'created_at')} DEFAULT SYSDATETIMEOFFSET(),\n"
            f"        CONSTRAINT {mssql_constraint_ref('pk', self._artifact_table, 'artifact')} PRIMARY KEY (app_name, user_id, session_id, filename, version)\n"
            "    );\n"
            "END;"
        )

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        session_val = record["session_id"] if record["session_id"] is not None else ""
        meta = record.get("custom_metadata")
        sql = (
            f"MERGE INTO {mssql_table_ref(self._artifact_table)} WITH (HOLDLOCK) AS target "
            "USING (SELECT ? AS app_name, ? AS user_id, ? AS session_id, ? AS filename, ? AS version, "
            "? AS mime_type, ? AS canonical_uri, ? AS custom_metadata, ? AS created_at) AS src "
            "ON (target.app_name = src.app_name AND target.user_id = src.user_id "
            "AND target.session_id = src.session_id AND target.filename = src.filename AND target.version = src.version) "
            "WHEN MATCHED THEN UPDATE SET mime_type = src.mime_type, canonical_uri = src.canonical_uri, "
            "custom_metadata = src.custom_metadata "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            "VALUES (src.app_name, src.user_id, src.session_id, src.filename, src.version, src.mime_type, src.canonical_uri, src.custom_metadata, src.created_at);"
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
            mssql_ensure_utc(record["created_at"]),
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
            f"MERGE INTO {mssql_table_ref(self._artifact_table)} WITH (HOLDLOCK) AS target "
            "USING (SELECT ? AS app_name, ? AS user_id, ? AS session_id, ? AS filename, ? AS version, "
            "? AS mime_type, ? AS canonical_uri, ? AS custom_metadata, ? AS size, ? AS updated, ? AS signed_url, ? AS created_at) AS src "
            "ON (target.app_name = src.app_name AND target.user_id = src.user_id "
            "AND target.session_id = src.session_id AND target.filename = src.filename AND target.version = src.version) "
            "WHEN MATCHED THEN UPDATE SET mime_type = src.mime_type, canonical_uri = src.canonical_uri, "
            "custom_metadata = src.custom_metadata, size = src.size, updated = src.updated, signed_url = src.signed_url "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, size, updated, signed_url, created_at) "
            "VALUES (src.app_name, src.user_id, src.session_id, src.filename, src.version, src.mime_type, src.canonical_uri, src.custom_metadata, src.size, src.updated, src.signed_url, src.created_at);"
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
            mssql_ensure_utc(reference.updated) if reference.updated is not None else None,
            reference.signed_url,
            mssql_ensure_utc(now_dt),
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
        table_ref = mssql_table_ref(self._artifact_table)
        cols = (
            "*"
            if include_ref_cols
            else "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        )
        if version is not None:
            sql = (
                f"SELECT TOP (1) {cols} FROM {table_ref} "
                "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? AND version = ?"
            )
            return sql, (app_name, user_id, session_val, filename, version)
        sql = (
            f"SELECT TOP (1) {cols} FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ? ORDER BY version DESC"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = mssql_table_ref(self._artifact_table)
        if session_id is not None:
            sql = (
                f"SELECT DISTINCT filename FROM {table_ref} "
                "WHERE app_name = ? AND user_id = ? AND session_id IN (N'', ?) ORDER BY filename ASC"
            )
            return sql, (app_name, user_id, session_id)
        sql = (
            f"SELECT DISTINCT filename FROM {table_ref} "
            "WHERE app_name = ? AND user_id = ? AND session_id = N'' ORDER BY filename ASC"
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
            f"FROM {mssql_table_ref(self._artifact_table)} "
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
            f"DELETE FROM {mssql_table_ref(self._artifact_table)} "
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
            f"SELECT MAX(version) FROM {mssql_table_ref(self._artifact_table)} "
            "WHERE app_name = ? AND user_id = ? AND session_id = ? AND filename = ?"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        cutoff = mssql_ensure_utc(before)
        table_ref = mssql_table_ref(self._artifact_table)
        cols = "app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at"
        if app_name is not None:
            select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < ? AND app_name = ? ORDER BY created_at ASC"
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ? AND app_name = ?"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT {cols} FROM {table_ref} WHERE created_at < ? ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < ?"
        return select_sql, delete_sql, (cutoff,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_mssql_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        return self._row_to_stored_artifact(row, deserializer=self._json_deserializer)

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        return self._row_to_artifact_reference(row)

    @staticmethod
    def _row_to_stored_artifact(row: Any, *, deserializer: Any = from_json) -> StoredArtifact:
        session_raw = mssql_row_value(row, "session_id", 2)
        custom_raw = mssql_row_value(row, "custom_metadata", 7)
        mime_raw = mssql_row_value(row, "mime_type", 5)
        return cast(
            "StoredArtifact",
            {
                "app_name": str(mssql_row_value(row, "app_name", 0)),
                "user_id": str(mssql_row_value(row, "user_id", 1)),
                "session_id": str(session_raw) if session_raw else None,
                "filename": str(mssql_row_value(row, "filename", 3)),
                "version": int(mssql_row_value(row, "version", 4)),
                "mime_type": str(mime_raw) if mime_raw is not None else None,
                "canonical_uri": str(mssql_row_value(row, "canonical_uri", 6)),
                "custom_metadata": mssql_json_dict(custom_raw, deserializer=deserializer)
                if custom_raw is not None
                else None,
                "created_at": mssql_ensure_utc(mssql_row_value(row, "created_at", 8)),
            },
        )

    @staticmethod
    def _row_to_artifact_reference(row: Any) -> ArtifactReference:
        mime_raw = mssql_row_value(row, "mime_type")
        size_raw = mssql_row_value(row, "size")
        updated_raw = mssql_row_value(row, "updated")
        signed_raw = mssql_row_value(row, "signed_url")
        return ArtifactReference(
            uri=str(mssql_row_value(row, "canonical_uri")),
            version=int(mssql_row_value(row, "version")),
            content_type=str(mime_raw) if mime_raw is not None else None,
            size=int(size_raw) if size_raw is not None else None,
            updated=mssql_ensure_utc(updated_raw) if updated_raw is not None else None,
            signed_url=str(signed_raw) if signed_raw is not None else None,
        )


class MSSQLSyncADKArtifactStore(_MSSQLADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous SQL Server ADK artifact metadata store supporting ``ArtifactReference``."""

    __slots__ = ("_json_column_type", "_native_json")

    def __init__(self, config: MSSQLSyncConfig, *, read_config: MSSQLSyncConfig | None = None) -> None:
        """Initialize the synchronous SQL Server ADK artifact store."""
        super().__init__(config, read_config=read_config)

    def prepare_schema_sync(self, driver: Any) -> None:
        """Resolve the SQL Server JSON column type on the supplied synchronous driver."""
        if self._json_column_type is None:
            self._json_column_type = detect_json_type_sync(driver, self._native_json)

    def create_table(self) -> None:
        """Create the SQL Server artifact metadata table if absent."""
        with self._config.provide_session() as driver:
            self.prepare_schema_sync(driver)
            driver.execute_script(self._build_artifact_table_ddl())
            driver.commit()


class MSSQLAsyncADKArtifactStore(_MSSQLADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous SQL Server ADK artifact metadata store supporting ``ArtifactReference``."""

    __slots__ = ("_json_column_type", "_native_json")

    def __init__(self, config: MSSQLAsyncConfig, *, read_config: MSSQLAsyncConfig | None = None) -> None:
        """Initialize the asynchronous SQL Server ADK artifact store."""
        super().__init__(config, read_config=read_config)

    async def prepare_schema_async(self, driver: Any) -> None:
        """Resolve the SQL Server JSON column type on the supplied asynchronous driver."""
        if self._json_column_type is None:
            self._json_column_type = await detect_json_type_async(driver, self._native_json)

    async def create_table(self) -> None:
        """Create the SQL Server artifact metadata table asynchronously."""
        async with self._config.provide_session() as driver:
            await self.prepare_schema_async(driver)
            await driver.execute_script(self._build_artifact_table_ddl())
            await driver.commit()
