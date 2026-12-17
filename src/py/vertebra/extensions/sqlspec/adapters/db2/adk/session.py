"""IBM Db2 LUW ADK session, event, app/user state, and metadata stores."""

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.extensions.sqlspec.adapters.db2.adk._common import (
    DB2_ADK_DIALECT,
    DB2_ADK_EXTENSION_OPTIONS,
    JSON_COLUMN_TYPE,
    create_table_if_not_exists_sql,
    db2_naive_utc,
    drop_if_exists_sql,
    existing_index_names_async,
    existing_index_names_sync,
    missing_index_ddls,
    resolve_db2_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_ensure_utc,
    db2_json_dict,
    db2_row_value,
    db2_table_ref,
    is_db2_table_missing,
    quote_db2_identifier,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteThenSelectStatements,
    explicit_write_tx_async,
    explicit_write_tx_sync,
    merge_scoped_state,
)
from vertebra.extensions.sqlspec.adk.session import _ADKSessionStoreCore
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.extensions.adk import StoredEvent, StoredSession

    from vertebra.extensions.sqlspec.adapters.db2.config import DB2AsyncConfig, DB2SyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DB2AsyncADKStore",
    "DB2SyncADKStore",
)


class _DB2ADKSessionSQLMixin(_ADKSessionStoreCore):
    """Shared IBM Db2 DDL and query builders for synchronous and asynchronous ADK session stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _adk_dialect = DB2_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_db2"
    extension_config_options: ClassVar[frozenset[str]] = DB2_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2
    _session_reload_failed_template: ClassVar[str] = "Failed to reload newly created DB2 ADK session {session_id}"

    _owner_id_column_ddl: str | None
    _owner_id_column_name: str | None

    def _quote_table(self, name: str) -> str:
        return db2_table_ref(name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name)

    def _encode_session_timestamp(self, dt: "datetime") -> "datetime":
        return db2_naive_utc(dt)

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_db2_json_codecs(config)

    def _create_table_ddls(self) -> tuple[str, ...]:
        return (
            self._build_sessions_ddl(),
            self._build_events_ddl(),
            self._build_app_states_ddl(),
            self._build_user_states_ddl(),
            self._build_metadata_ddl(),
        )

    def _merge_state_plan(
        self,
        row: Any | None,
        keys: tuple[str, ...],
        delta: Mapping[str, Any],
        update_sql: str,
        insert_sql: str,
        now: Any = None,
    ) -> tuple[str, tuple[Any, ...], dict[str, Any]]:
        ts = db2_naive_utc(now) if now is not None else db2_naive_utc(datetime.now(UTC))
        if row is not None:
            current = db2_json_dict(db2_row_value(row, "state", 0), deserializer=self._json_deserializer)
            merged = {**current, **delta}
            return update_sql, (self._json_serializer(merged), ts, *keys), merged
        merged = dict(delta)
        return insert_sql, (*keys, self._json_serializer(merged), ts), merged

    def _build_sessions_ddl(self) -> str:
        owner_line = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        ddl = (
            f"CREATE TABLE {db2_table_ref(self._session_table)} ("
            "id VARCHAR(128) NOT NULL PRIMARY KEY, "
            "app_name VARCHAR(128) NOT NULL, "
            f"user_id VARCHAR(128) NOT NULL{owner_line}, "
            f"state {JSON_COLUMN_TYPE} NOT NULL, "
            "create_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
            "update_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP"
            ")"
        )
        return create_table_if_not_exists_sql(ddl)

    def _build_events_ddl(self) -> str:
        ddl = (
            f"CREATE TABLE {db2_table_ref(self._events_table)} ("
            "id VARCHAR(128) NOT NULL PRIMARY KEY, "
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "session_id VARCHAR(128) NOT NULL, "
            "invocation_id VARCHAR(256), "
            "timestamp TIMESTAMP NOT NULL, "
            f"event_data {JSON_COLUMN_TYPE} NOT NULL, "
            f"FOREIGN KEY (session_id) REFERENCES {db2_table_ref(self._session_table)}(id) ON DELETE CASCADE"
            ")"
        )
        return create_table_if_not_exists_sql(ddl)

    def _build_app_states_ddl(self) -> str:
        ddl = (
            f"CREATE TABLE {db2_table_ref(self._app_state_table)} ("
            "app_name VARCHAR(128) NOT NULL PRIMARY KEY, "
            f"state {JSON_COLUMN_TYPE} NOT NULL, "
            "update_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP"
            ")"
        )
        return create_table_if_not_exists_sql(ddl)

    def _build_user_states_ddl(self) -> str:
        ddl = (
            f"CREATE TABLE {db2_table_ref(self._user_state_table)} ("
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            f"state {JSON_COLUMN_TYPE} NOT NULL, "
            "update_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
            "PRIMARY KEY (app_name, user_id)"
            ")"
        )
        return create_table_if_not_exists_sql(ddl)

    def _build_metadata_ddl(self) -> str:
        ddl = (
            f"CREATE TABLE {db2_table_ref(self._metadata_table)} ("
            "key VARCHAR(128) NOT NULL PRIMARY KEY, "
            "value VARCHAR(512) NOT NULL"
            ")"
        )
        return create_table_if_not_exists_sql(ddl)

    def _session_index_specs(self) -> list[tuple[str, str, str]]:
        _, sess_name = split_db2_table_name(self._session_table)
        _, ev_name = split_db2_table_name(self._events_table)
        return [
            (f"IDX_{sess_name}_APP_USER", self._session_table, "app_name, user_id"),
            (f"IDX_{sess_name}_UPD_TIME", self._session_table, "update_time DESC"),
            (f"IDX_{ev_name}_SCOPE", self._events_table, "app_name, user_id, session_id, timestamp ASC"),
            (f"IDX_{ev_name}_SESSION", self._events_table, "session_id, timestamp ASC"),
            (f"IDX_{ev_name}_INVOC", self._events_table, "invocation_id"),
            (f"IDX_{ev_name}_TS", self._events_table, "timestamp ASC"),
            (f"IDX_{ev_name}_APP_TS", self._events_table, "app_name, timestamp ASC"),
        ]

    def _create_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None,
        now: Any = None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._session_table)
        state_json = self._json_serializer(state)
        ts = db2_naive_utc(now) if now is not None else db2_naive_utc(datetime.now(UTC))
        if self._owner_id_column_name:
            sql = (
                f"INSERT INTO {table_ref} "
                f"(id, app_name, user_id, {quote_db2_identifier(self._owner_id_column_name)}, state, create_time, update_time) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)"
            )
            return sql, (session_id, app_name, user_id, owner_id, state_json, ts, ts)
        sql = (
            f"INSERT INTO {table_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )
        return sql, (session_id, app_name, user_id, state_json, ts, ts)

    def _get_session_touch_sql(self) -> str:
        return (
            f"UPDATE {db2_table_ref(self._session_table)} SET update_time = ? "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _update_session_state_sql(self) -> str:
        return (
            f"UPDATE {db2_table_ref(self._session_table)} SET state = ?, update_time = ? "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _append_event_sql_and_params(self, event_record: "StoredEvent") -> tuple[str, tuple[Any, ...]]:
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        sql = (
            f"INSERT INTO {db2_table_ref(self._events_table)} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), "
            f"CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(256)), CAST(? AS TIMESTAMP), CAST(? AS {JSON_COLUMN_TYPE}) "
            f"FROM {db2_table_ref(self._session_table)} "
            "WHERE id = ? AND app_name = ? AND user_id = ?"
        )
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record.get("invocation_id"),
            db2_naive_utc(event_record["timestamp"]),
            self._json_serializer(event_record["event_data"]),
            session_id,
            app_name,
            user_id,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: "StoredEvent") -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {db2_table_ref(self._events_table)} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record.get("invocation_id"),
            db2_naive_utc(event_record["timestamp"]),
            self._json_serializer(event_record["event_data"]),
        )
        return sql, params

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: "datetime | None",
        limit: int | None,
    ) -> tuple[str, tuple[Any, ...]]:
        params: list[Any] = [app_name, user_id, session_id]
        after_clause = ""
        if after_timestamp is not None:
            after_clause = " AND e.timestamp > ?"
            params.append(db2_naive_utc(after_timestamp))
        order_direction = "DESC" if limit is not None else "ASC"
        limit_clause = ""
        if limit is not None:
            limit_clause = " OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY"
            params.append(limit)
        sql = (
            "SELECT e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, e.timestamp, e.event_data "
            f"FROM {db2_table_ref(self._events_table)} e "
            f"JOIN {db2_table_ref(self._session_table)} s "
            "ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE s.app_name = ? AND s.user_id = ? AND s.id = ?{after_clause} "
            f"ORDER BY e.timestamp {order_direction}{limit_clause}"
        )
        return sql, tuple(params)

    def _select_app_state_for_update_sql(self) -> str:
        return f"SELECT state FROM {db2_table_ref(self._app_state_table)} WHERE app_name = ? FOR UPDATE WITH RS"

    def _insert_app_state_sql(self) -> str:
        return f"INSERT INTO {db2_table_ref(self._app_state_table)} (app_name, state, update_time) VALUES (?, ?, ?)"

    def _update_app_state_sql(self) -> str:
        return f"UPDATE {db2_table_ref(self._app_state_table)} SET state = ?, update_time = ? WHERE app_name = ?"

    def _select_user_state_for_update_sql(self) -> str:
        return (
            f"SELECT state FROM {db2_table_ref(self._user_state_table)} "
            "WHERE app_name = ? AND user_id = ? FOR UPDATE WITH RS"
        )

    def _insert_user_state_sql(self) -> str:
        return (
            f"INSERT INTO {db2_table_ref(self._user_state_table)} (app_name, user_id, state, update_time) "
            "VALUES (?, ?, ?, ?)"
        )

    def _update_user_state_sql(self) -> str:
        return (
            f"UPDATE {db2_table_ref(self._user_state_table)} SET state = ?, update_time = ? "
            "WHERE app_name = ? AND user_id = ?"
        )

    def _upsert_state_sql(self, table: str, key_columns: tuple[str, ...]) -> str:
        cast_values = ", ".join(
            ["CAST(? AS VARCHAR(128))" for _ in key_columns]
            + [f"CAST(? AS {JSON_COLUMN_TYPE})", "CAST(? AS TIMESTAMP)"]
        )
        source_cols = ", ".join((*key_columns, "state", "update_time"))
        insert_cols = ", ".join((*key_columns, "state", "update_time"))
        insert_vals = ", ".join(f"source.{col}" for col in (*key_columns, "state", "update_time"))
        match_clause = " AND ".join(f"target.{col} = source.{col}" for col in key_columns)
        return (
            f"MERGE INTO {db2_table_ref(table)} AS target "
            f"USING (VALUES ({cast_values})) AS source ({source_cols}) "
            f"ON ({match_clause}) "
            "WHEN MATCHED THEN UPDATE SET state = source.state, update_time = source.update_time "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
        )

    def _upsert_metadata_sql(self) -> str:
        return (
            f"MERGE INTO {db2_table_ref(self._metadata_table)} AS target "
            "USING (VALUES (CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(512)))) AS source (key, value) "
            "ON (target.key = source.key) "
            "WHEN MATCHED THEN UPDATE SET value = source.value "
            "WHEN NOT MATCHED THEN INSERT (key, value) VALUES (source.key, source.value)"
        )

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_db2_table_missing(exc)

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> "StoredSession":
        rec = self._row_to_session(row, deserializer=self._json_deserializer)
        if merge_scopes:
            rec["state"] = merge_scoped_state(rec["state"], app_state, user_state)
        return rec

    def _decode_event_row(self, row: Any) -> "StoredEvent":
        return self._row_to_event(row, deserializer=self._json_deserializer)

    def _update_session_state_sql_and_params(
        self, app_name: str, user_id: str, session_id: str, state: dict[str, Any]
    ) -> tuple[str, tuple[Any, ...]]:
        ts = db2_naive_utc(datetime.now(UTC))
        return self._update_session_state_sql(), (self._json_serializer(state), ts, app_name, user_id, session_id)

    def _upsert_app_state_sql_and_params(
        self, app_name: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        sql = self._upsert_state_sql(self._app_state_table, ("app_name",))
        payload = self._json_serializer(state)
        ts = db2_naive_utc(now) if now is not None else db2_naive_utc(datetime.now(UTC))
        return sql, (app_name, payload, ts)

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        sql = self._upsert_state_sql(self._user_state_table, ("app_name", "user_id"))
        payload = self._json_serializer(state)
        ts = db2_naive_utc(now) if now is not None else db2_naive_utc(datetime.now(UTC))
        return sql, (app_name, user_id, payload, ts)

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        return self._upsert_metadata_sql(), (key, value)

    def _begin_session_write_sync(self, driver: Any) -> "AbstractContextManager[None]":
        return explicit_write_tx_sync(driver, self._commit_sync)

    def _begin_session_write_async(self, driver: Any) -> "AbstractAsyncContextManager[None]":
        return explicit_write_tx_async(driver, self._commit_async)

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteThenSelectStatements:
        insert_sql, insert_params = self._create_session_sql_and_params(
            session_id, app_name, user_id, dict(state), owner_id, now
        )
        return self._write_then_get_session(app_name, user_id, session_id, insert_sql, insert_params)

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        ts = db2_naive_utc(now) if now is not None else db2_naive_utc(datetime.now(UTC))
        return self._write_then_get_session(
            app_name, user_id, session_id, self._get_session_touch_sql(), (ts, app_name, user_id, session_id)
        )

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> WriteThenSelectStatements:
        ts = db2_naive_utc(now) if now is not None else db2_naive_utc(datetime.now(UTC))
        return self._write_then_get_session(
            app_name,
            user_id,
            session_id,
            self._update_session_state_sql(),
            (self._json_serializer(dict(state)), ts, app_name, user_id, session_id),
        )

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return db2_row_value(row, name, index)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return db2_json_dict(raw, deserializer=self._json_deserializer)

    @staticmethod
    def _row_to_session(row: Any, *, deserializer: Any = decode_json) -> "StoredSession":
        return {
            "id": str(db2_row_value(row, "id", 0)),
            "app_name": str(db2_row_value(row, "app_name", 1)),
            "user_id": str(db2_row_value(row, "user_id", 2)),
            "state": db2_json_dict(db2_row_value(row, "state", 3), deserializer=deserializer),
            "create_time": db2_ensure_utc(db2_row_value(row, "create_time", 4)),
            "update_time": db2_ensure_utc(db2_row_value(row, "update_time", 5)),
        }

    @staticmethod
    def _row_to_event(row: Any, *, deserializer: Any = decode_json) -> "StoredEvent":
        inv = db2_row_value(row, "invocation_id", 4)
        return {
            "id": str(db2_row_value(row, "id", 0)),
            "app_name": str(db2_row_value(row, "app_name", 1)),
            "user_id": str(db2_row_value(row, "user_id", 2)),
            "session_id": str(db2_row_value(row, "session_id", 3)),
            "invocation_id": str(inv) if inv is not None else "",
            "timestamp": db2_ensure_utc(db2_row_value(row, "timestamp", 5)),
            "event_data": db2_json_dict(db2_row_value(row, "event_data", 6), deserializer=deserializer),
        }


class DB2SyncADKStore(_DB2ADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous IBM Db2 ADK session, event, app/user state, and metadata store."""

    __slots__ = ()

    def __init__(self, config: "DB2SyncConfig", *, read_config: "DB2SyncConfig | None" = None) -> None:
        """Initialize the synchronous IBM Db2 ADK store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing ADK session and event companion indexes without committing."""
        index_specs = self._session_index_specs()
        existing = existing_index_names_sync(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            driver.execute(ddl)

    def create_tables(self) -> None:
        """Create idempotent IBM Db2 ADK tables and missing indexes via ``DataDictionary`` inspection."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            for ddl in self._create_table_ddls():
                driver.execute_script(ddl)
            self.reconcile_companion_objects_sync(driver)
            driver.commit()
        self.reconcile_schema(assume_existing=True)

    def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl()

    def _events_table_ddl(self) -> str:
        return self._build_events_ddl()

    def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl()

    def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl()

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        row = driver.select_one_or_none(self._select_app_state_for_update_sql(), app_name)
        sql, params, merged = self._merge_state_plan(
            row, (app_name,), delta, self._update_app_state_sql(), self._insert_app_state_sql(), now
        )
        driver.execute(sql, *params)
        return merged

    def _merge_user_state_delta_sync(
        self,
        driver: Any,
        app_name: str,
        user_id: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        row = driver.select_one_or_none(self._select_user_state_for_update_sql(), app_name, user_id)
        sql, params, merged = self._merge_state_plan(
            row, (app_name, user_id), delta, self._update_user_state_sql(), self._insert_user_state_sql(), now
        )
        driver.execute(sql, *params)
        return merged


class DB2AsyncADKStore(_DB2ADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous IBM Db2 ADK session, event, app/user state, and metadata store."""

    __slots__ = ()

    def __init__(self, config: "DB2AsyncConfig", *, read_config: "DB2AsyncConfig | None" = None) -> None:
        """Initialize the asynchronous IBM Db2 ADK store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing ADK session and event companion indexes asynchronously without committing."""
        index_specs = self._session_index_specs()
        existing = await existing_index_names_async(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            await driver.execute(ddl)

    async def create_tables(self) -> None:
        """Create idempotent IBM Db2 ADK tables and missing indexes asynchronously."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            for ddl in self._create_table_ddls():
                await driver.execute_script(ddl)
            await self.reconcile_companion_objects_async(driver)
            await driver.commit()
        await self.reconcile_schema(assume_existing=True)

    async def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl()

    async def _events_table_ddl(self) -> str:
        return self._build_events_ddl()

    async def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl()

    async def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl()

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        row = await driver.select_one_or_none(self._select_app_state_for_update_sql(), app_name)
        sql, params, merged = self._merge_state_plan(
            row, (app_name,), delta, self._update_app_state_sql(), self._insert_app_state_sql(), now
        )
        await driver.execute(sql, *params)
        return merged

    async def _merge_user_state_delta_async(
        self,
        driver: Any,
        app_name: str,
        user_id: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        row = await driver.select_one_or_none(self._select_user_state_for_update_sql(), app_name, user_id)
        sql, params, merged = self._merge_state_plan(
            row, (app_name, user_id), delta, self._update_user_state_sql(), self._insert_user_state_sql(), now
        )
        await driver.execute(sql, *params)
        return merged
