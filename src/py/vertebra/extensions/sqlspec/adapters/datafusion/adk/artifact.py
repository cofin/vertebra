"""Apache DataFusion ADK artifact metadata stores."""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.migrations.schema import DropStatement

from vertebra.extensions.sqlspec.adapters.datafusion.adk._common import (
    DATAFUSION_ADK_EXTENSION_OPTIONS,
    drop_if_exists_sql,
    resolve_datafusion_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    datafusion_ensure_utc,
    datafusion_json_dict,
    is_datafusion_table_missing,
    quote_datafusion_identifier,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKArtifactStore,
    AdapterSyncADKArtifactStore,
    StoredArtifact,
    ensure_utc,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.datafusion.config import DataFusionAsyncConfig, DataFusionSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DataFusionAsyncADKArtifactStore",
    "DataFusionSyncADKArtifactStore",
)


class _DataFusionADKArtifactSQLMixin:
    """Shared Apache DataFusion DDL and `$1` SQL query builders for ADK artifact stores."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_datafusion"
    extension_config_options: ClassVar[frozenset[str]] = DATAFUSION_ADK_EXTENSION_OPTIONS
    _commit_after_write: ClassVar[bool] = False
    _transactional_artifact_delete: ClassVar[bool] = False

    if TYPE_CHECKING:
        _artifact_table: str
        _json_deserializer: Any
        _json_serializer: Any

    def downgrade_drops(self) -> list[DropStatement]:
        """Return DataFusion `DROP TABLE IF EXISTS` downgrade statements for the artifact table."""
        return [DropStatement(drop_if_exists_sql(self._artifact_table))]

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_datafusion_json_codecs(config)

    def _build_drop_artifact_table_sql(self) -> list[str]:
        return [drop_if_exists_sql(self._artifact_table)]

    def _build_artifact_table_ddl(self) -> str:
        table_ref = quote_datafusion_identifier(self._artifact_table)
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
            "    updated TIMESTAMP,\n"
            "    signed_url VARCHAR,\n"
            "    created_at TIMESTAMP NOT NULL\n"
            ")"
        )

    def _delete_artifact_version_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
        filename: str,
        version: int,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = quote_datafusion_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        sql = (
            f"DELETE FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4 AND version = $5"
        )
        return sql, (app_name, user_id, session_val, filename, int(version))

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, tuple[Any, ...]]:
        table_ref = quote_datafusion_identifier(self._artifact_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        session_val = record.get("session_id") or ""
        meta = record.get("custom_metadata")
        sql = (
            f"INSERT INTO {table_ref} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, custom_metadata, created_at) "
            "VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS VARCHAR), CAST($4 AS VARCHAR), "
            "CAST($5 AS BIGINT), CAST($6 AS VARCHAR), CAST($7 AS VARCHAR), CAST($8 AS VARCHAR), CAST($9 AS TIMESTAMP))"
        )
        params = (
            record["app_name"],
            record["user_id"],
            session_val,
            record["filename"],
            int(record["version"]),
            record.get("mime_type"),
            record["canonical_uri"],
            serializer(meta) if meta is not None else None,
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
        table_ref = quote_datafusion_identifier(self._artifact_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        session_val = session_id if session_id is not None else ""
        now_dt = reference.updated or datetime.now(UTC)
        sql = (
            f"INSERT INTO {table_ref} "
            "(app_name, user_id, session_id, filename, version, mime_type, canonical_uri, "
            "custom_metadata, size, updated, signed_url, created_at) "
            "VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS VARCHAR), CAST($4 AS VARCHAR), "
            "CAST($5 AS BIGINT), CAST($6 AS VARCHAR), CAST($7 AS VARCHAR), CAST($8 AS VARCHAR), "
            "CAST($9 AS BIGINT), CAST($10 AS TIMESTAMP), CAST($11 AS VARCHAR), CAST($12 AS TIMESTAMP))"
        )
        params = (
            app_name,
            user_id,
            session_val,
            filename,
            int(reference.version),
            reference.content_type,
            reference.uri,
            serializer(custom_metadata) if custom_metadata is not None else None,
            reference.size,
            datafusion_ensure_utc(reference.updated).isoformat() if reference.updated is not None else None,
            reference.signed_url,
            datafusion_ensure_utc(now_dt).isoformat(),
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
        table_ref = quote_datafusion_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        if version is not None:
            sql = (
                f"SELECT * FROM {table_ref} "
                "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4 AND version = $5 LIMIT 1"
            )
            return sql, (app_name, user_id, session_val, filename, int(version))
        sql = (
            f"SELECT * FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4 ORDER BY version DESC LIMIT 1"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _list_artifact_keys_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = quote_datafusion_identifier(self._artifact_table)
        if session_id is not None:
            sql = (
                f"SELECT DISTINCT filename FROM {table_ref} "
                "WHERE app_name = $1 AND user_id = $2 AND (session_id = '' OR session_id = $3) "
                "ORDER BY filename ASC"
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
        table_ref = quote_datafusion_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        sql = (
            f"SELECT * FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4 ORDER BY version ASC"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_artifact_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = quote_datafusion_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        sql = f"DELETE FROM {table_ref} WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4"
        return sql, (app_name, user_id, session_val, filename)

    def _get_next_version_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
    ) -> tuple[str, tuple[str, str, str, str]]:
        table_ref = quote_datafusion_identifier(self._artifact_table)
        session_val = session_id if session_id is not None else ""
        sql = (
            f"SELECT MAX(version) FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND session_id = $3 AND filename = $4"
        )
        return sql, (app_name, user_id, session_val, filename)

    def _delete_older_than_sqls_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        table_ref = quote_datafusion_identifier(self._artifact_table)
        cutoff = datafusion_ensure_utc(before).isoformat()
        if app_name is not None:
            select_sql = (
                f"SELECT * FROM {table_ref} "
                "WHERE created_at < CAST($1 AS TIMESTAMP) AND app_name = $2 ORDER BY created_at ASC"
            )
            delete_sql = f"DELETE FROM {table_ref} WHERE created_at < CAST($1 AS TIMESTAMP) AND app_name = $2"
            return select_sql, delete_sql, (cutoff, app_name)
        select_sql = f"SELECT * FROM {table_ref} WHERE created_at < CAST($1 AS TIMESTAMP) ORDER BY created_at ASC"
        delete_sql = f"DELETE FROM {table_ref} WHERE created_at < CAST($1 AS TIMESTAMP)"
        return select_sql, delete_sql, (cutoff,)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_datafusion_table_missing(exc)

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        deserializer = getattr(self, "_json_deserializer", None) or decode_json
        return self._row_to_artifact_record(row, deserializer=deserializer)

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
            updated=_DataFusionADKArtifactSQLMixin._ensure_optional_utc(updated_val),
            signed_url=str(row["signed_url"]) if row.get("signed_url") is not None else None,
        )

    @staticmethod
    def _row_to_artifact_record(
        row: Mapping[str, Any],
        *,
        deserializer: Callable[[str], Any] = decode_json,
    ) -> StoredArtifact:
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
                "custom_metadata": (
                    datafusion_json_dict(meta_raw, deserializer=deserializer) if meta_raw is not None else None
                ),
                "created_at": ensure_utc(row.get("created_at")),
            },
        )


class DataFusionSyncADKArtifactStore(_DataFusionADKArtifactSQLMixin, AdapterSyncADKArtifactStore):
    """Synchronous Apache DataFusion ADK artifact metadata store backed by `ArtifactReference`."""

    __slots__ = ()

    def __init__(self, config: "DataFusionSyncConfig", *, read_config: "DataFusionSyncConfig | None" = None) -> None:
        """Initialize the synchronous DataFusion ADK artifact store."""
        super().__init__(config, read_config=read_config)

    def insert_artifact(self, record: StoredArtifact) -> None:
        """Upsert an ADK artifact metadata record via delete-then-insert."""
        del_sql, del_params = self._delete_artifact_version_sql_and_params(
            record["app_name"],
            record["user_id"],
            record.get("session_id"),
            record["filename"],
            int(record["version"]),
        )
        ins_sql, ins_params = self._insert_artifact_sql_and_params(record)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(del_sql, *del_params)
            driver.execute(ins_sql, *ins_params)

    def insert_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        reference: ArtifactReference,
        *,
        session_id: str | None = None,
        custom_metadata: dict[str, Any] | None = None,
    ) -> None:
        """Upsert an `ArtifactReference` record via delete-then-insert."""
        del_sql, del_params = self._delete_artifact_version_sql_and_params(
            app_name,
            user_id,
            session_id,
            filename,
            int(reference.version),
        )
        ins_sql, ins_params = self._insert_artifact_ref_sql_and_params(
            app_name, user_id, filename, reference, session_id, custom_metadata
        )
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(del_sql, *del_params)
            driver.execute(ins_sql, *ins_params)


class DataFusionAsyncADKArtifactStore(_DataFusionADKArtifactSQLMixin, AdapterAsyncADKArtifactStore):
    """Asynchronous Apache DataFusion ADK artifact metadata store backed by `ArtifactReference`."""

    __slots__ = ()

    def __init__(self, config: "DataFusionAsyncConfig", *, read_config: "DataFusionAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous DataFusion ADK artifact store."""
        super().__init__(config, read_config=read_config)

    async def insert_artifact(self, record: StoredArtifact) -> None:
        """Asynchronously upsert an ADK artifact metadata record via delete-then-insert."""
        del_sql, del_params = self._delete_artifact_version_sql_and_params(
            record["app_name"],
            record["user_id"],
            record.get("session_id"),
            record["filename"],
            int(record["version"]),
        )
        ins_sql, ins_params = self._insert_artifact_sql_and_params(record)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(del_sql, *del_params)
            await driver.execute(ins_sql, *ins_params)

    async def insert_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        reference: ArtifactReference,
        *,
        session_id: str | None = None,
        custom_metadata: dict[str, Any] | None = None,
    ) -> None:
        """Asynchronously upsert an `ArtifactReference` record via delete-then-insert."""
        del_sql, del_params = self._delete_artifact_version_sql_and_params(
            app_name,
            user_id,
            session_id,
            filename,
            int(reference.version),
        )
        ins_sql, ins_params = self._insert_artifact_ref_sql_and_params(
            app_name, user_id, filename, reference, session_id, custom_metadata
        )
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(del_sql, *del_params)
            await driver.execute(ins_sql, *ins_params)
