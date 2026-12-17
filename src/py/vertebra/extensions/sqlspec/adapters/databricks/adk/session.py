"""Databricks SQL Delta Lake ADK session and event stores."""

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec.adapters.databricks.adk._common import (
    DATABRICKS_ADK_DIALECT,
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
    quote_databricks_identifier,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteStatement,
    WriteThenSelectStatements,
    merge_scoped_state,
)
from vertebra.extensions.sqlspec.adk.session import _ADKSessionStoreCore
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.extensions.adk import StoredEvent, StoredSession

    from vertebra.extensions.sqlspec.adapters.databricks.config import DatabricksAsyncConfig, DatabricksSyncConfig
else:
    _adk_mod = ensure_module("sqlspec.extensions.adk", package="google-adk")
    StoredEvent = _adk_mod.StoredEvent
    StoredSession = _adk_mod.StoredSession
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DatabricksAsyncADKStore",
    "DatabricksSyncADKStore",
)


class _DatabricksADKSessionSQLMixin(_ADKSessionStoreCore):
    """Shared Delta Lake DDL and query builders for sync and async Databricks ADK session stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _adk_dialect = DATABRICKS_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_databricks"
    extension_config_options: ClassVar[frozenset[str]] = DATABRICKS_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 3
    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = True
    _ignore_missing_on_delete_session: ClassVar[bool] = True

    if TYPE_CHECKING:
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_databricks_json_codecs(config)

    def _quote_table(self, name: str) -> str:
        return qualify_databricks_table(self._config, name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name, config=self._config)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_databricks_table_missing(exc)

    def _encode_session_timestamp(self, dt: datetime) -> datetime:
        return databricks_ensure_utc(dt)

    def _decode_timestamp(self, value: Any) -> datetime:
        if value is None:
            return datetime.now(UTC)
        return databricks_ensure_utc(value)

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return databricks_row_value(row, name, index)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return databricks_json_dict(raw, deserializer=self._json_deserializer)

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        state = databricks_json_dict(databricks_row_value(row, "state", 3), deserializer=self._json_deserializer)
        return cast(
            "StoredSession",
            {
                "id": str(databricks_row_value(row, "id", 0) or ""),
                "app_name": str(databricks_row_value(row, "app_name", 1) or ""),
                "user_id": str(databricks_row_value(row, "user_id", 2) or ""),
                "state": merge_scoped_state(state, app_state, user_state) if merge_scopes else state,
                "create_time": self._decode_timestamp(databricks_row_value(row, "create_time", 4)),
                "update_time": self._decode_timestamp(databricks_row_value(row, "update_time", 5)),
            },
        )

    def _decode_event_row(self, row: Any) -> StoredEvent:
        inv = databricks_row_value(row, "invocation_id", 4)
        raw_event = databricks_row_value(row, "event_data", 6)
        if raw_event is None and isinstance(row, Mapping):
            raw_event = row.get("event_json")
        return cast(
            "StoredEvent",
            {
                "id": str(databricks_row_value(row, "id", 0) or ""),
                "app_name": str(databricks_row_value(row, "app_name", 1) or ""),
                "user_id": str(databricks_row_value(row, "user_id", 2) or ""),
                "session_id": str(databricks_row_value(row, "session_id", 3) or ""),
                "invocation_id": str(inv) if inv is not None else "",
                "timestamp": self._decode_timestamp(databricks_row_value(row, "timestamp", 5)),
                "event_data": databricks_json_dict(raw_event, deserializer=self._json_deserializer),
            },
        )

    def _build_sessions_ddl(self) -> str:
        table_ref = self._quote_table(self._session_table)
        owner_col = f"{self._owner_id_column_ddl}, " if self._owner_id_column_ddl else ""
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id STRING NOT NULL, "
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            f"{owner_col}"
            "state STRING NOT NULL, "
            "create_time TIMESTAMP NOT NULL, "
            "update_time TIMESTAMP NOT NULL"
            ")"
        )

    def _build_events_ddl(self) -> str:
        table_ref = self._quote_table(self._events_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id STRING NOT NULL, "
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            "session_id STRING NOT NULL, "
            "invocation_id STRING, "
            "timestamp TIMESTAMP NOT NULL, "
            "event_data STRING NOT NULL"
            ")"
        )

    def _build_app_states_ddl(self) -> str:
        table_ref = self._quote_table(self._app_state_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name STRING NOT NULL, "
            "state STRING NOT NULL, "
            "update_time TIMESTAMP NOT NULL"
            ")"
        )

    def _build_user_states_ddl(self) -> str:
        table_ref = self._quote_table(self._user_state_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            "state STRING NOT NULL, "
            "update_time TIMESTAMP NOT NULL"
            ")"
        )

    def _build_metadata_ddl(self) -> str:
        table_ref = self._quote_table(self._metadata_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "`key` STRING NOT NULL, "
            "value STRING NOT NULL, "
            "update_time TIMESTAMP NOT NULL"
            ")"
        )

    def _all_table_ddls(self) -> tuple[str, ...]:
        return (
            self._build_sessions_ddl(),
            self._build_events_ddl(),
            self._build_app_states_ddl(),
            self._build_user_states_ddl(),
            self._build_metadata_ddl(),
        )

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteStatement:
        table_ref = self._quote_table(self._session_table)
        state_json = encode_json_text(dict(state), serializer=self._json_serializer)
        now_dt = databricks_ensure_utc(now)
        if self._owner_id_column_name:
            owner_col = quote_databricks_identifier(self._owner_id_column_name)
            sql = (
                f"INSERT INTO {table_ref} (id, app_name, user_id, {owner_col}, state, create_time, update_time) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)"
            )
            return WriteStatement(sql=sql, params=(session_id, app_name, user_id, owner_id, state_json, now_dt, now_dt))
        sql = (
            f"INSERT INTO {table_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )
        return WriteStatement(sql=sql, params=(session_id, app_name, user_id, state_json, now_dt, now_dt))

    def _synthesize_created_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        stored_time: datetime,
        app_state: dict[str, Any] | None,
        user_state: dict[str, Any] | None,
    ) -> StoredSession:
        return cast(
            "StoredSession",
            {
                "id": session_id,
                "app_name": app_name,
                "user_id": user_id,
                "state": merge_scoped_state(dict(state), app_state, user_state),
                "create_time": stored_time,
                "update_time": stored_time,
            },
        )

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        table_ref = self._quote_table(self._session_table)
        touch_sql = f"UPDATE {table_ref} SET update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?"
        touch_params = (databricks_ensure_utc(now), app_name, user_id, session_id)
        return self._write_then_get_session(app_name, user_id, session_id, touch_sql, touch_params)

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        now: datetime | str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._quote_table(self._session_table)
        sql = f"UPDATE {table_ref} SET state = ?, update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?"
        now_dt = databricks_ensure_utc(now) if now is not None else datetime.now(UTC)
        params = (
            encode_json_text(dict(state), serializer=self._json_serializer),
            now_dt,
            app_name,
            user_id,
            session_id,
        )
        return sql, params

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> WriteThenSelectStatements:
        update_sql, update_params = self._update_session_state_sql_and_params(
            app_name, user_id, session_id, dict(state), now=now
        )
        return self._write_then_get_session(app_name, user_id, session_id, update_sql, update_params)

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        events_ref = self._quote_table(self._events_table)
        sessions_ref = self._quote_table(self._session_table)
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        sql = (
            f"INSERT INTO {events_ref} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT ?, ?, ?, ?, ?, ?, ? "
            f"FROM {sessions_ref} "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record.get("invocation_id") or "",
            databricks_ensure_utc(event_record["timestamp"]),
            encode_json_text(event_record.get("event_data", {}), serializer=self._json_serializer),
            app_name,
            user_id,
            session_id,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        events_ref = self._quote_table(self._events_table)
        sql = (
            f"INSERT INTO {events_ref} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record.get("invocation_id") or "",
            databricks_ensure_utc(event_record["timestamp"]),
            encode_json_text(event_record.get("event_data", {}), serializer=self._json_serializer),
        )
        return sql, params

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, tuple[Any, ...]]:
        if limit is not None and (isinstance(limit, bool) or limit < 0):
            msg = "limit must be non-negative"
            raise ValueError(msg)
        events_ref = self._quote_table(self._events_table)
        where = "app_name = ? AND user_id = ? AND session_id = ?"
        params: list[Any] = [app_name, user_id, session_id]
        if after_timestamp is not None:
            where += " AND timestamp > ?"
            params.append(databricks_ensure_utc(after_timestamp))
        order_direction = "DESC" if limit is not None else "ASC"
        limit_sql = ""
        if limit is not None:
            limit_sql = " LIMIT ?"
            params.append(limit)
        sql = (
            "SELECT id, app_name, user_id, session_id, invocation_id, timestamp, event_data "
            f"FROM {events_ref} WHERE {where} ORDER BY timestamp {order_direction}{limit_sql}"
        )
        return sql, tuple(params)

    def _upsert_app_state_sql_and_params(
        self, app_name: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._quote_table(self._app_state_table)
        now_dt = databricks_ensure_utc(now) if now is not None else datetime.now(UTC)
        sql = (
            f"MERGE INTO {table_ref} t "
            "USING (SELECT ? AS app_name, ? AS state, ? AS update_time) s "
            "ON t.app_name = s.app_name "
            "WHEN MATCHED THEN UPDATE SET state = s.state, update_time = s.update_time "
            "WHEN NOT MATCHED THEN INSERT (app_name, state, update_time) "
            "VALUES (s.app_name, s.state, s.update_time)"
        )
        return sql, (app_name, encode_json_text(state, serializer=self._json_serializer), now_dt)

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._quote_table(self._user_state_table)
        now_dt = databricks_ensure_utc(now) if now is not None else datetime.now(UTC)
        sql = (
            f"MERGE INTO {table_ref} t "
            "USING (SELECT ? AS app_name, ? AS user_id, ? AS state, ? AS update_time) s "
            "ON t.app_name = s.app_name AND t.user_id = s.user_id "
            "WHEN MATCHED THEN UPDATE SET state = s.state, update_time = s.update_time "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, state, update_time) "
            "VALUES (s.app_name, s.user_id, s.state, s.update_time)"
        )
        return sql, (app_name, user_id, encode_json_text(state, serializer=self._json_serializer), now_dt)

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str, datetime]]:
        table_ref = self._quote_table(self._metadata_table)
        now_dt = datetime.now(UTC)
        sql = (
            f"MERGE INTO {table_ref} t "
            "USING (SELECT ? AS `key`, ? AS value, ? AS update_time) s "
            "ON t.`key` = s.`key` "
            "WHEN MATCHED THEN UPDATE SET value = s.value, update_time = s.update_time "
            "WHEN NOT MATCHED THEN INSERT (`key`, value, update_time) "
            "VALUES (s.`key`, s.value, s.update_time)"
        )
        return sql, (key, value, now_dt)


class DatabricksSyncADKStore(_DatabricksADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous Databricks Delta Lake ADK session, event, scoped state, and metadata store."""

    __slots__ = ()

    def __init__(self, config: "DatabricksSyncConfig", *, read_config: "DatabricksSyncConfig | None" = None) -> None:
        """Initialize the synchronous Databricks ADK session store."""
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create all Databricks Delta Lake ADK session, event, state, and metadata tables."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            for ddl in self._all_table_ddls():
                driver.execute(ddl)

    def _provide_state_read_session_sync(self) -> "AbstractContextManager[Any]":
        return self._provide_replica_session(primary=False)


class DatabricksAsyncADKStore(_DatabricksADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous Databricks Delta Lake ADK session, event, scoped state, and metadata store."""

    __slots__ = ()

    def __init__(self, config: "DatabricksAsyncConfig", *, read_config: "DatabricksAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous Databricks ADK session store."""
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        """Create all Databricks Delta Lake ADK session, event, state, and metadata tables asynchronously."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            for ddl in self._all_table_ddls():
                await driver.execute(ddl)

    def _provide_state_read_session_async(self) -> "AbstractAsyncContextManager[Any]":
        return self._provide_replica_session(primary=False)
