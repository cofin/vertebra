"""SAP ASE / Sybase ADK session and event stores."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.extensions.sqlspec.adapters.sybase.adk._common import (
    JSON_COLUMN_TYPE,
    SYBASE_ADK_DIALECT,
    SYBASE_ADK_EXTENSION_OPTIONS,
    drop_if_exists_sql,
    existing_index_names_async,
    existing_index_names_sync,
    missing_index_ddls,
    resolve_sybase_json_codecs,
    wrap_create_table_sql,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    is_sybase_table_missing,
    quote_bracket_identifier,
    split_schema_and_table,
    sybase_ensure_utc,
    sybase_json_dict,
    sybase_row_value,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteThenSelectStatements,
    adk_bind_args,
    explicit_write_tx_async,
    explicit_write_tx_sync,
    merge_scoped_state,
    returns_when_table_missing,
    returns_when_table_missing_async,
    rows_affected,
)
from vertebra.extensions.sqlspec.adk.session import _ADKSessionStoreCore
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from collections.abc import Sequence
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from datetime import datetime

    from sqlspec.extensions.adk import SessionOrderBy, StoredEvent, StoredSession
    from sqlspec.extensions.adk.store import normalize_session_list_options

    from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")
    _adk_store_mod = ensure_module("sqlspec.extensions.adk.store", package="google-adk")
    normalize_session_list_options = _adk_store_mod.normalize_session_list_options

__all__ = (
    "SybaseAsyncADKStore",
    "SybaseSyncADKStore",
)


class _SybaseADKSessionSQLMixin(_ADKSessionStoreCore):
    """Shared SAP ASE DDL and query builders for synchronous and asynchronous ADK session stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _adk_dialect = SYBASE_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_sybase"
    extension_config_options: ClassVar[frozenset[str]] = SYBASE_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2
    _session_reload_failed_template: ClassVar[str] = "Failed to reload newly created Sybase ADK session {session_id}"

    _owner_id_column_ddl: str | None
    _owner_id_column_name: str | None

    def _quote_table(self, name: str) -> str:
        return sybase_table_ref(name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name)

    def _encode_session_timestamp(self, dt: "datetime") -> "datetime":
        return sybase_ensure_utc(dt)

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_sybase_json_codecs(config)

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
    ) -> tuple[str, tuple[Any, ...], dict[str, Any]]:
        if row is not None:
            current = sybase_json_dict(sybase_row_value(row, "state", 0), deserializer=self._json_deserializer)
            merged = {**current, **delta}
            return update_sql, (self._json_serializer(merged), *keys), merged
        merged = dict(delta)
        return insert_sql, (*keys, self._json_serializer(merged)), merged

    def _build_sessions_ddl(self) -> str:
        owner_line = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        create_sql = (
            f"CREATE TABLE {sybase_table_ref(self._session_table)} ("
            "id VARCHAR(128) NOT NULL PRIMARY KEY, "
            "app_name VARCHAR(128) NOT NULL, "
            f"user_id VARCHAR(128) NOT NULL{owner_line}, "
            f"state {JSON_COLUMN_TYPE} NOT NULL, "
            "create_time BIGDATETIME DEFAULT GETUTCDATE() NOT NULL, "
            "update_time BIGDATETIME DEFAULT GETUTCDATE() NOT NULL"
            ")"
        )
        return wrap_create_table_sql(self._session_table, create_sql)

    def _build_events_ddl(self) -> str:
        create_sql = (
            f"CREATE TABLE {sybase_table_ref(self._events_table)} ("
            "id VARCHAR(128) NOT NULL PRIMARY KEY, "
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "session_id VARCHAR(128) NOT NULL, "
            "invocation_id VARCHAR(256) NULL, "
            "timestamp BIGDATETIME NOT NULL, "
            f"event_data {JSON_COLUMN_TYPE} NOT NULL, "
            f"FOREIGN KEY (session_id) REFERENCES {sybase_table_ref(self._session_table)}(id)"
            ")"
        )
        return wrap_create_table_sql(self._events_table, create_sql)

    def _build_app_states_ddl(self) -> str:
        create_sql = (
            f"CREATE TABLE {sybase_table_ref(self._app_state_table)} ("
            "app_name VARCHAR(128) NOT NULL PRIMARY KEY, "
            f"state {JSON_COLUMN_TYPE} NOT NULL, "
            "update_time BIGDATETIME DEFAULT GETUTCDATE() NOT NULL"
            ")"
        )
        return wrap_create_table_sql(self._app_state_table, create_sql)

    def _build_user_states_ddl(self) -> str:
        create_sql = (
            f"CREATE TABLE {sybase_table_ref(self._user_state_table)} ("
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            f"state {JSON_COLUMN_TYPE} NOT NULL, "
            "update_time BIGDATETIME DEFAULT GETUTCDATE() NOT NULL, "
            "PRIMARY KEY (app_name, user_id)"
            ")"
        )
        return wrap_create_table_sql(self._user_state_table, create_sql)

    def _build_metadata_ddl(self) -> str:
        create_sql = (
            f"CREATE TABLE {sybase_table_ref(self._metadata_table)} ("
            "[key] VARCHAR(128) NOT NULL PRIMARY KEY, "
            "value VARCHAR(512) NOT NULL"
            ")"
        )
        return wrap_create_table_sql(self._metadata_table, create_sql)

    def _session_index_specs(self) -> list[tuple[str, str, str]]:
        _, sess_name = split_schema_and_table(self._session_table)
        _, ev_name = split_schema_and_table(self._events_table)
        return [
            (f"idx_{sess_name}_app_user", self._session_table, "app_name, user_id"),
            (f"idx_{sess_name}_update_time", self._session_table, "update_time DESC"),
            (f"idx_{ev_name}_scope", self._events_table, "app_name, user_id, session_id, timestamp ASC"),
            (f"idx_{ev_name}_session", self._events_table, "session_id, timestamp ASC"),
            (f"idx_{ev_name}_invocation", self._events_table, "invocation_id"),
            (f"idx_{ev_name}_timestamp", self._events_table, "timestamp ASC"),
            (f"idx_{ev_name}_app_timestamp", self._events_table, "app_name, timestamp ASC"),
        ]

    def _list_sessions_sql_and_params(
        self,
        app_name: str,
        user_id: str | None = None,
        *,
        order_by: "SessionOrderBy" = "update_time",
        descending: bool = True,
        limit: int | None = None,
        offset: int | None = None,
    ) -> tuple[str, tuple[Any, ...]] | None:
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return None
        params: list[Any] = [app_name]
        where = "app_name = ?"
        if user_id is not None:
            params.append(user_id)
            where += " AND user_id = ?"
        sql = (
            "SELECT id, app_name, user_id, state, create_time, update_time "
            f"FROM {self._quote_table(self._session_table)} WHERE {where} "
            f"ORDER BY {column} {direction}, id {direction}"
        )
        if page_limit is not None:
            sql += f" ROWS LIMIT {int(page_limit)} OFFSET {int(page_offset)}"
        elif page_offset > 0:
            sql += f" ROWS OFFSET {int(page_offset)}"
        return sql, tuple(params)

    def _delete_idle_sessions_sqls_and_params(
        self,
        updated_before: "datetime",
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        events_ref = sybase_table_ref(self._events_table)
        session_ref = sybase_table_ref(self._session_table)
        where = "WHERE update_time < ?"
        params: list[Any] = [self._encode_session_timestamp(updated_before)]
        if app_name is not None:
            where += " AND app_name = ?"
            params.append(app_name)
        delete_events_sql = f"DELETE FROM {events_ref} WHERE session_id IN (SELECT id FROM {session_ref} {where})"
        delete_sessions_sql = f"DELETE FROM {session_ref} {where}"
        return delete_events_sql, delete_sessions_sql, tuple(params)

    def _delete_session_sqls_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> "Sequence[tuple[str, Sequence[Any] | Mapping[str, Any]]]":
        events_where, events_params = self._session_where(app_name, user_id, session_id, events=True)
        sess_where, sess_params = self._session_where(app_name, user_id, session_id)
        return (
            (f"DELETE FROM {self._quote_table(self._events_table)} WHERE {events_where}", events_params),
            (f"DELETE FROM {self._quote_table(self._session_table)} WHERE {sess_where}", sess_params),
        )

    def _create_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = sybase_table_ref(self._session_table)
        state_json = self._json_serializer(state)
        if self._owner_id_column_name:
            sql = (
                f"INSERT INTO {table_ref} "
                f"(id, app_name, user_id, {quote_bracket_identifier(self._owner_id_column_name)}, state, create_time, update_time) "
                "VALUES (?, ?, ?, ?, ?, GETUTCDATE(), GETUTCDATE())"
            )
            return sql, (session_id, app_name, user_id, owner_id, state_json)
        sql = (
            f"INSERT INTO {table_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (?, ?, ?, ?, GETUTCDATE(), GETUTCDATE())"
        )
        return sql, (session_id, app_name, user_id, state_json)

    def _get_session_touch_sql(self) -> str:
        return (
            f"UPDATE {sybase_table_ref(self._session_table)} SET update_time = GETUTCDATE() "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _update_session_state_sql(self) -> str:
        return (
            f"UPDATE {sybase_table_ref(self._session_table)} SET state = ?, update_time = GETUTCDATE() "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _append_event_sql_and_params(self, event_record: "StoredEvent") -> tuple[str, tuple[Any, ...]]:
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        sql = (
            f"INSERT INTO {sybase_table_ref(self._events_table)} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT ?, ?, ?, ?, ?, ?, ? "
            f"FROM {sybase_table_ref(self._session_table)} "
            "WHERE id = ? AND app_name = ? AND user_id = ?"
        )
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record.get("invocation_id"),
            sybase_ensure_utc(event_record["timestamp"]),
            self._json_serializer(event_record["event_data"]),
            session_id,
            app_name,
            user_id,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: "StoredEvent") -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {sybase_table_ref(self._events_table)} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record.get("invocation_id"),
            sybase_ensure_utc(event_record["timestamp"]),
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
        top_clause = f"TOP {int(limit)} " if limit is not None else ""
        params: list[Any] = [app_name, user_id, session_id]
        after_clause = ""
        if after_timestamp is not None:
            after_clause = " AND e.timestamp > ?"
            params.append(sybase_ensure_utc(after_timestamp))
        order_direction = "DESC" if limit is not None else "ASC"
        sql = (
            f"SELECT {top_clause}e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, e.timestamp, e.event_data "
            f"FROM {sybase_table_ref(self._events_table)} e "
            f"JOIN {sybase_table_ref(self._session_table)} s "
            "ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE s.app_name = ? AND s.user_id = ? AND s.id = ?{after_clause} "
            f"ORDER BY e.timestamp {order_direction}"
        )
        return sql, tuple(params)

    def _select_app_state_for_update_sql(self) -> str:
        return f"SELECT TOP 1 state FROM {sybase_table_ref(self._app_state_table)} HOLDLOCK WHERE app_name = ?"

    def _insert_app_state_sql(self) -> str:
        return (
            f"INSERT INTO {sybase_table_ref(self._app_state_table)} (app_name, state, update_time) "
            "VALUES (?, ?, GETUTCDATE())"
        )

    def _update_app_state_sql(self) -> str:
        return (
            f"UPDATE {sybase_table_ref(self._app_state_table)} SET state = ?, update_time = GETUTCDATE() "
            "WHERE app_name = ?"
        )

    def _select_user_state_for_update_sql(self) -> str:
        return (
            f"SELECT TOP 1 state FROM {sybase_table_ref(self._user_state_table)} HOLDLOCK "
            "WHERE app_name = ? AND user_id = ?"
        )

    def _insert_user_state_sql(self) -> str:
        return (
            f"INSERT INTO {sybase_table_ref(self._user_state_table)} (app_name, user_id, state, update_time) "
            "VALUES (?, ?, ?, GETUTCDATE())"
        )

    def _update_user_state_sql(self) -> str:
        return (
            f"UPDATE {sybase_table_ref(self._user_state_table)} SET state = ?, update_time = GETUTCDATE() "
            "WHERE app_name = ? AND user_id = ?"
        )

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_sybase_table_missing(exc)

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
        return self._update_session_state_sql(), (self._json_serializer(state), app_name, user_id, session_id)

    def _upsert_app_state_sql_and_params(
        self, app_name: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        _ = now
        table_ref = sybase_table_ref(self._app_state_table)
        payload = self._json_serializer(state)
        sql = (
            f"IF EXISTS (SELECT 1 FROM {table_ref} WHERE app_name = ?) "
            f"UPDATE {table_ref} SET state = ?, update_time = GETUTCDATE() WHERE app_name = ? "
            f"ELSE INSERT INTO {table_ref} (app_name, state, update_time) VALUES (?, ?, GETUTCDATE())"
        )
        return sql, (app_name, payload, app_name, app_name, payload)

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        _ = now
        table_ref = sybase_table_ref(self._user_state_table)
        payload = self._json_serializer(state)
        sql = (
            f"IF EXISTS (SELECT 1 FROM {table_ref} WHERE app_name = ? AND user_id = ?) "
            f"UPDATE {table_ref} SET state = ?, update_time = GETUTCDATE() WHERE app_name = ? AND user_id = ? "
            f"ELSE INSERT INTO {table_ref} (app_name, user_id, state, update_time) VALUES (?, ?, ?, GETUTCDATE())"
        )
        return sql, (app_name, user_id, payload, app_name, user_id, app_name, user_id, payload)

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str, str, str, str]]:
        table_ref = sybase_table_ref(self._metadata_table)
        sql = (
            f"IF EXISTS (SELECT 1 FROM {table_ref} WHERE [key] = ?) "
            f"UPDATE {table_ref} SET value = ? WHERE [key] = ? "
            f"ELSE INSERT INTO {table_ref} ([key], value) VALUES (?, ?)"
        )
        return sql, (key, value, key, key, value)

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
        _ = now
        insert_sql, insert_params = self._create_session_sql_and_params(
            session_id, app_name, user_id, dict(state), owner_id
        )
        return self._write_then_get_session(app_name, user_id, session_id, insert_sql, insert_params)

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        _ = now
        return self._write_then_get_session(
            app_name, user_id, session_id, self._get_session_touch_sql(), (app_name, user_id, session_id)
        )

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> WriteThenSelectStatements:
        _ = now
        return self._write_then_get_session(
            app_name,
            user_id,
            session_id,
            self._update_session_state_sql(),
            (self._json_serializer(dict(state)), app_name, user_id, session_id),
        )

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return sybase_row_value(row, name, index)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return sybase_json_dict(raw, deserializer=self._json_deserializer)

    @staticmethod
    def _row_to_session(row: Any, *, deserializer: Any = decode_json) -> "StoredSession":
        return {
            "id": str(sybase_row_value(row, "id", 0)),
            "app_name": str(sybase_row_value(row, "app_name", 1)),
            "user_id": str(sybase_row_value(row, "user_id", 2)),
            "state": sybase_json_dict(sybase_row_value(row, "state", 3), deserializer=deserializer),
            "create_time": sybase_ensure_utc(sybase_row_value(row, "create_time", 4)),
            "update_time": sybase_ensure_utc(sybase_row_value(row, "update_time", 5)),
        }

    @staticmethod
    def _row_to_event(row: Any, *, deserializer: Any = decode_json) -> "StoredEvent":
        inv = sybase_row_value(row, "invocation_id", 4)
        return {
            "id": str(sybase_row_value(row, "id", 0)),
            "app_name": str(sybase_row_value(row, "app_name", 1)),
            "user_id": str(sybase_row_value(row, "user_id", 2)),
            "session_id": str(sybase_row_value(row, "session_id", 3)),
            "invocation_id": str(inv) if inv is not None else "",
            "timestamp": sybase_ensure_utc(sybase_row_value(row, "timestamp", 5)),
            "event_data": sybase_json_dict(sybase_row_value(row, "event_data", 6), deserializer=deserializer),
        }


class SybaseSyncADKStore(_SybaseADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous SAP ASE / Sybase ADK session, event, app/user state, and metadata store."""

    __slots__ = ()

    def __init__(self, config: "SybaseSyncConfig", *, read_config: "SybaseSyncConfig | None" = None) -> None:
        """Initialize the synchronous SAP ASE / Sybase ADK store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing ADK session and event companion indexes without committing."""
        index_specs = self._session_index_specs()
        existing = existing_index_names_sync(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            driver.execute(ddl)

    def create_tables(self) -> None:
        """Create idempotent SAP ASE ADK tables and missing indexes via DataDictionary inspection."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            for ddl in self._create_table_ddls():
                driver.execute_script(ddl)
            self.reconcile_companion_objects_sync(driver)
            driver.commit()
        self.reconcile_schema(assume_existing=True)

    @returns_when_table_missing(0)
    def delete_idle_sessions(self, updated_before: "datetime", app_name: str | None = None) -> int:
        """Delete child events and sessions whose ``update_time`` predates ``updated_before``."""
        delete_events_sql, delete_sessions_sql, params = self._delete_idle_sessions_sqls_and_params(
            updated_before, app_name
        )
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            with self._begin_session_write_sync(driver):
                driver.execute(delete_events_sql, *adk_bind_args(params, unpack=self._unpack_params))
                res = driver.execute(delete_sessions_sql, *adk_bind_args(params, unpack=self._unpack_params))
            return rows_affected(res)

    def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl()

    def _events_table_ddl(self) -> str:
        return self._build_events_ddl()

    def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl()

    def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl()

    def _metadata_table_ddl(self) -> str:
        return self._build_metadata_ddl()

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        _ = now
        row = driver.select_one_or_none(self._select_app_state_for_update_sql(), app_name)
        sql, params, merged = self._merge_state_plan(
            row, (app_name,), delta, self._update_app_state_sql(), self._insert_app_state_sql()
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
        _ = now
        row = driver.select_one_or_none(self._select_user_state_for_update_sql(), app_name, user_id)
        sql, params, merged = self._merge_state_plan(
            row, (app_name, user_id), delta, self._update_user_state_sql(), self._insert_user_state_sql()
        )
        driver.execute(sql, *params)
        return merged


class SybaseAsyncADKStore(_SybaseADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous SAP ASE / Sybase ADK session, event, app/user state, and metadata store."""

    __slots__ = ()

    def __init__(self, config: "SybaseAsyncConfig", *, read_config: "SybaseAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous SAP ASE / Sybase ADK store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing ADK session and event companion indexes asynchronously without committing."""
        index_specs = self._session_index_specs()
        existing = await existing_index_names_async(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            await driver.execute(ddl)

    async def create_tables(self) -> None:
        """Create idempotent SAP ASE ADK tables and missing indexes asynchronously."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            for ddl in self._create_table_ddls():
                await driver.execute_script(ddl)
            await self.reconcile_companion_objects_async(driver)
            await driver.commit()
        await self.reconcile_schema(assume_existing=True)

    @returns_when_table_missing_async(0)
    async def delete_idle_sessions(self, updated_before: "datetime", app_name: str | None = None) -> int:
        """Asynchronously delete child events and sessions whose ``update_time`` predates ``updated_before``."""
        delete_events_sql, delete_sessions_sql, params = self._delete_idle_sessions_sqls_and_params(
            updated_before, app_name
        )
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            async with self._begin_session_write_async(driver):
                await driver.execute(delete_events_sql, *adk_bind_args(params, unpack=self._unpack_params))
                res = await driver.execute(delete_sessions_sql, *adk_bind_args(params, unpack=self._unpack_params))
            return rows_affected(res)

    async def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl()

    async def _events_table_ddl(self) -> str:
        return self._build_events_ddl()

    async def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl()

    async def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl()

    async def _metadata_table_ddl(self) -> str:
        return self._build_metadata_ddl()

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        _ = now
        row = await driver.select_one_or_none(self._select_app_state_for_update_sql(), app_name)
        sql, params, merged = self._merge_state_plan(
            row, (app_name,), delta, self._update_app_state_sql(), self._insert_app_state_sql()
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
        _ = now
        row = await driver.select_one_or_none(self._select_user_state_for_update_sql(), app_name, user_id)
        sql, params, merged = self._merge_state_plan(
            row, (app_name, user_id), delta, self._update_user_state_sql(), self._insert_user_state_sql()
        )
        await driver.execute(sql, *params)
        return merged
