"""SQL Server (MSSQL) ADK session and event stores."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.extensions.adk import (
    StoredEvent,
    StoredSession,
    normalize_session_list_options,
)

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteThenSelectStatements,
    explicit_write_tx_async,
    explicit_write_tx_sync,
    merge_scoped_state,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk._common import (
    JSON_FALLBACK_TYPE,
    MSSQL_ADK_EXTENSION_OPTIONS,
    detect_json_type_async,
    detect_json_type_sync,
    drop_if_exists_sql,
    existing_index_names_async,
    existing_index_names_sync,
    missing_index_ddls,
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
    quote_bracket_identifier,
    split_schema_and_table,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from datetime import datetime

    from sqlspec.extensions.adk import SessionOrderBy

    from vertebra.extensions.sqlspec.adapters.mssql.config import MSSQLAsyncConfig, MSSQLSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "MSSQLAsyncADKStore",
    "MSSQLSyncADKStore",
)

_logger = logging.getLogger(__name__)


class _MSSQLADKSessionSQLMixin:
    """Shared T-SQL DDL and query builders for synchronous and asynchronous ADK session stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mssql"
    extension_config_options: ClassVar[frozenset[str]] = MSSQL_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2
    _session_reload_failed_template: ClassVar[str] = "Failed to reload newly created MSSQL ADK session {session_id}"

    _config: Any
    _session_table: str
    _events_table: str
    _app_state_table: str
    _user_state_table: str
    _metadata_table: str
    _owner_id_column_ddl: str | None
    _owner_id_column_name: str | None
    _json_serializer: Any
    _json_deserializer: Any
    _native_json: bool | None
    _json_column_type: str | None

    if TYPE_CHECKING:

        def _commit_sync(self, driver: Any) -> None: ...

        async def _commit_async(self, driver: Any) -> None: ...

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_mssql_json_codecs(config)
        self._native_json, self._json_column_type = resolve_json_init(config)

    def _create_table_ddls(self) -> tuple[str, ...]:
        json_type = self._json_column_type or JSON_FALLBACK_TYPE
        return (
            self._build_sessions_ddl(json_type),
            self._build_events_ddl(json_type),
            self._build_app_states_ddl(json_type),
            self._build_user_states_ddl(json_type),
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
            current = mssql_json_dict(mssql_row_value(row, "state", 0), deserializer=self._json_deserializer)
            merged = {**current, **delta}
            return update_sql, (self._json_serializer(merged), *keys), merged
        merged = dict(delta)
        return insert_sql, (*keys, self._json_serializer(merged)), merged

    def _build_sessions_ddl(self, json_col_type: str) -> str:
        owner_line = f",\n        {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        schema_name, table_name = split_schema_and_table(self._session_table)
        return (
            "IF NOT EXISTS ("
            f"SELECT 1 FROM sys.tables WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ")\nBEGIN\n"
            f"    CREATE TABLE {mssql_table_ref(self._session_table)} (\n"
            f"        row_id UNIQUEIDENTIFIER NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._session_table, 'row_id')} DEFAULT NEWSEQUENTIALID(),\n"
            "        id NVARCHAR(128) NOT NULL,\n"
            "        app_name NVARCHAR(128) NOT NULL,\n"
            f"        user_id NVARCHAR(128) NOT NULL{owner_line},\n"
            f"        state {json_col_type} NOT NULL,\n"
            f"        create_time DATETIMEOFFSET(6) NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._session_table, 'create_time')} DEFAULT SYSDATETIMEOFFSET(),\n"
            f"        update_time DATETIMEOFFSET(6) NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._session_table, 'update_time')} DEFAULT SYSDATETIMEOFFSET(),\n"
            f"        CONSTRAINT {mssql_constraint_ref('pk', self._session_table, 'row_id')} PRIMARY KEY (row_id),\n"
            f"        CONSTRAINT {mssql_constraint_ref('uq', self._session_table, 'id')} UNIQUE (id)\n"
            "    );\n"
            "END;"
        )

    def _build_events_ddl(self, json_col_type: str) -> str:
        schema_name, table_name = split_schema_and_table(self._events_table)
        return (
            "IF NOT EXISTS ("
            f"SELECT 1 FROM sys.tables WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ")\nBEGIN\n"
            f"    CREATE TABLE {mssql_table_ref(self._events_table)} (\n"
            f"        row_id UNIQUEIDENTIFIER NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._events_table, 'row_id')} DEFAULT NEWSEQUENTIALID(),\n"
            "        id NVARCHAR(128) NOT NULL,\n"
            "        app_name NVARCHAR(128) NOT NULL,\n"
            "        user_id NVARCHAR(128) NOT NULL,\n"
            "        session_id NVARCHAR(128) NOT NULL,\n"
            "        invocation_id NVARCHAR(256),\n"
            "        timestamp DATETIMEOFFSET(6) NOT NULL,\n"
            f"        event_data {json_col_type} NOT NULL,\n"
            f"        CONSTRAINT {mssql_constraint_ref('pk', self._events_table, 'row_id')} PRIMARY KEY (row_id),\n"
            f"        CONSTRAINT {mssql_constraint_ref('uq', self._events_table, 'id')} UNIQUE (id),\n"
            f"        CONSTRAINT {mssql_constraint_ref('fk', self._events_table, 'session')} FOREIGN KEY (session_id) "
            f"REFERENCES {mssql_table_ref(self._session_table)}(id) ON DELETE CASCADE\n"
            "    );\n"
            "END;"
        )

    def _build_app_states_ddl(self, json_col_type: str) -> str:
        schema_name, table_name = split_schema_and_table(self._app_state_table)
        return (
            "IF NOT EXISTS ("
            f"SELECT 1 FROM sys.tables WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ")\nBEGIN\n"
            f"    CREATE TABLE {mssql_table_ref(self._app_state_table)} (\n"
            "        app_name NVARCHAR(128) NOT NULL,\n"
            f"        state {json_col_type} NOT NULL,\n"
            f"        update_time DATETIMEOFFSET(6) NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._app_state_table, 'update_time')} DEFAULT SYSDATETIMEOFFSET(),\n"
            f"        CONSTRAINT {mssql_constraint_ref('pk', self._app_state_table, 'app_name')} PRIMARY KEY (app_name)\n"
            "    );\n"
            "END;"
        )

    def _build_user_states_ddl(self, json_col_type: str) -> str:
        schema_name, table_name = split_schema_and_table(self._user_state_table)
        return (
            "IF NOT EXISTS ("
            f"SELECT 1 FROM sys.tables WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ")\nBEGIN\n"
            f"    CREATE TABLE {mssql_table_ref(self._user_state_table)} (\n"
            "        app_name NVARCHAR(128) NOT NULL,\n"
            "        user_id NVARCHAR(128) NOT NULL,\n"
            f"        state {json_col_type} NOT NULL,\n"
            f"        update_time DATETIMEOFFSET(6) NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._user_state_table, 'update_time')} DEFAULT SYSDATETIMEOFFSET(),\n"
            f"        CONSTRAINT {mssql_constraint_ref('pk', self._user_state_table, 'app_user')} PRIMARY KEY (app_name, user_id)\n"
            "    );\n"
            "END;"
        )

    def _build_metadata_ddl(self) -> str:
        schema_name, table_name = split_schema_and_table(self._metadata_table)
        return (
            "IF NOT EXISTS ("
            f"SELECT 1 FROM sys.tables WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ")\nBEGIN\n"
            f"    CREATE TABLE {mssql_table_ref(self._metadata_table)} (\n"
            "        [key] NVARCHAR(128) NOT NULL,\n"
            "        value NVARCHAR(512) NOT NULL,\n"
            f"        CONSTRAINT {mssql_constraint_ref('pk', self._metadata_table, 'key')} PRIMARY KEY ([key])\n"
            "    );\n"
            "END;"
        )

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

    def _drop_app_states_table_sql(self) -> str:
        return drop_if_exists_sql(self._app_state_table)

    def _drop_user_states_table_sql(self) -> str:
        return drop_if_exists_sql(self._user_state_table)

    def _drop_metadata_table_sql(self) -> str:
        return drop_if_exists_sql(self._metadata_table)

    def _drop_tables_sql(self) -> list[str]:
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            drop_if_exists_sql(self._events_table),
            drop_if_exists_sql(self._session_table),
        ]

    def _create_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = mssql_table_ref(self._session_table)
        state_json = self._json_serializer(state)
        if self._owner_id_column_name:
            sql = (
                f"INSERT INTO {table_ref} "
                f"(id, app_name, user_id, {quote_bracket_identifier(self._owner_id_column_name)}, state, create_time, update_time) "
                "VALUES (?, ?, ?, ?, ?, SYSDATETIMEOFFSET(), SYSDATETIMEOFFSET())"
            )
            return sql, (session_id, app_name, user_id, owner_id, state_json)
        sql = (
            f"INSERT INTO {table_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (?, ?, ?, ?, SYSDATETIMEOFFSET(), SYSDATETIMEOFFSET())"
        )
        return sql, (session_id, app_name, user_id, state_json)

    def _get_session_touch_sql(self) -> str:
        return (
            f"UPDATE {mssql_table_ref(self._session_table)} SET update_time = SYSDATETIMEOFFSET() "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _get_session_select_sql(self) -> str:
        return (
            "SELECT TOP (1) id, app_name, user_id, state, create_time, update_time "
            f"FROM {mssql_table_ref(self._session_table)} WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _update_session_state_sql(self) -> str:
        return (
            f"UPDATE {mssql_table_ref(self._session_table)} SET state = ?, update_time = SYSDATETIMEOFFSET() "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _list_sessions_sql_and_params(
        self,
        app_name: str,
        user_id: str | None,
        order_by: SessionOrderBy,
        descending: bool,
        limit: int | None,
        offset: int | None,
    ) -> tuple[str, tuple[Any, ...]] | None:
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return None
        params: list[Any] = [app_name]
        where_clause = "app_name = ?"
        if user_id is not None:
            params.append(user_id)
            where_clause = f"{where_clause} AND user_id = ?"
        page_clause = ""
        if page_limit is not None:
            params.extend((page_offset, page_limit))
            page_clause = " OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        sql = (
            "SELECT id, app_name, user_id, state, create_time, update_time "
            f"FROM {mssql_table_ref(self._session_table)} "
            f"WHERE {where_clause} ORDER BY {column} {direction}, id {direction}{page_clause}"
        )
        return sql, tuple(params)

    def _delete_session_sql(self) -> str:
        return f"DELETE FROM {mssql_table_ref(self._session_table)} WHERE app_name = ? AND user_id = ? AND id = ?"

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        sql = (
            f"INSERT INTO {mssql_table_ref(self._events_table)} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT ?, ?, ?, ?, ?, ?, ? "
            f"FROM {mssql_table_ref(self._session_table)} "
            "WHERE id = ? AND app_name = ? AND user_id = ?"
        )
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record.get("invocation_id"),
            mssql_ensure_utc(event_record["timestamp"]),
            self._json_serializer(event_record["event_data"]),
            session_id,
            app_name,
            user_id,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {mssql_table_ref(self._events_table)} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record.get("invocation_id"),
            mssql_ensure_utc(event_record["timestamp"]),
            self._json_serializer(event_record["event_data"]),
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
        top_clause = "TOP (?) " if limit is not None else ""
        params: list[Any] = [limit] if limit is not None else []
        params.extend([app_name, user_id, session_id])
        after_clause = ""
        if after_timestamp is not None:
            after_clause = " AND e.timestamp > ?"
            params.append(mssql_ensure_utc(after_timestamp))
        order_direction = "DESC" if limit is not None else "ASC"
        sql = (
            f"SELECT {top_clause}e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, e.timestamp, e.event_data "
            f"FROM {mssql_table_ref(self._events_table)} e "
            f"JOIN {mssql_table_ref(self._session_table)} s "
            "ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE s.app_name = ? AND s.user_id = ? AND s.id = ?{after_clause} "
            f"ORDER BY e.timestamp {order_direction}"
        )
        return sql, tuple(params)

    def _delete_before_sql_and_params(
        self,
        table: str,
        column: str,
        threshold: datetime,
        app_name: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        sql = f"DELETE FROM {mssql_table_ref(table)} WHERE {column} < ?"
        params: list[Any] = [mssql_ensure_utc(threshold)]
        if app_name is not None:
            sql = f"{sql} AND app_name = ?"
            params.append(app_name)
        return sql, tuple(params)

    def _select_app_state_sql(self, *, for_update: bool = False) -> str:
        lock_hint = " WITH (UPDLOCK, HOLDLOCK)" if for_update else ""
        return f"SELECT TOP (1) state FROM {mssql_table_ref(self._app_state_table)}{lock_hint} WHERE app_name = ?"

    def _insert_app_state_sql(self) -> str:
        return (
            f"INSERT INTO {mssql_table_ref(self._app_state_table)} (app_name, state, update_time) "
            "VALUES (?, ?, SYSDATETIMEOFFSET())"
        )

    def _update_app_state_sql(self) -> str:
        return (
            f"UPDATE {mssql_table_ref(self._app_state_table)} SET state = ?, update_time = SYSDATETIMEOFFSET() "
            "WHERE app_name = ?"
        )

    def _select_user_state_sql(self, *, for_update: bool = False) -> str:
        lock_hint = " WITH (UPDLOCK, HOLDLOCK)" if for_update else ""
        return (
            f"SELECT TOP (1) state FROM {mssql_table_ref(self._user_state_table)}{lock_hint} "
            "WHERE app_name = ? AND user_id = ?"
        )

    def _insert_user_state_sql(self) -> str:
        return (
            f"INSERT INTO {mssql_table_ref(self._user_state_table)} (app_name, user_id, state, update_time) "
            "VALUES (?, ?, ?, SYSDATETIMEOFFSET())"
        )

    def _update_user_state_sql(self) -> str:
        return (
            f"UPDATE {mssql_table_ref(self._user_state_table)} SET state = ?, update_time = SYSDATETIMEOFFSET() "
            "WHERE app_name = ? AND user_id = ?"
        )

    def _upsert_state_sql(self, table: str, key_columns: tuple[str, ...]) -> str:
        source_keys = ", ".join(f"? AS {quote_bracket_identifier(col)}" for col in key_columns)
        source_cols = f"{source_keys}, ? AS state"
        insert_cols = ", ".join(quote_bracket_identifier(col) for col in (*key_columns, "state", "update_time"))
        insert_vals = ", ".join(f"source.{quote_bracket_identifier(col)}" for col in (*key_columns, "state"))
        match_clause = " AND ".join(
            f"target.{quote_bracket_identifier(col)} = source.{quote_bracket_identifier(col)}" for col in key_columns
        )
        return (
            f"MERGE INTO {mssql_table_ref(table)} WITH (HOLDLOCK) AS target "
            f"USING (SELECT {source_cols}) AS source "
            f"ON ({match_clause}) "
            "WHEN MATCHED THEN UPDATE SET state = source.state, update_time = SYSDATETIMEOFFSET() "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals}, SYSDATETIMEOFFSET());"
        )

    def _get_metadata_sql(self) -> str:
        return f"SELECT TOP (1) value FROM {mssql_table_ref(self._metadata_table)} WHERE [key] = ?"

    def _upsert_metadata_sql(self) -> str:
        return (
            f"MERGE INTO {mssql_table_ref(self._metadata_table)} WITH (HOLDLOCK) AS target "
            "USING (SELECT ? AS [key], ? AS value) AS source "
            "ON (target.[key] = source.[key]) "
            "WHEN MATCHED THEN UPDATE SET value = source.value "
            "WHEN NOT MATCHED THEN INSERT ([key], value) VALUES (source.[key], source.value);"
        )

    @staticmethod
    def _validate_event_scope(event_record: StoredEvent, app_name: str, user_id: str, session_id: str) -> None:
        if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
            app_name,
            user_id,
            session_id,
        ):
            msg = (
                "event_record scope "
                f"({event_record['app_name']!r}, {event_record['user_id']!r}, {event_record['session_id']!r}) "
                f"does not match ({app_name!r}, {user_id!r}, {session_id!r})"
            )
            raise ValueError(msg)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_mssql_table_missing(exc)

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        rec = self._row_to_session(row, deserializer=self._json_deserializer)
        if merge_scopes:
            rec["state"] = merge_scoped_state(rec["state"], app_state, user_state)
        return rec

    def _decode_event_row(self, row: Any) -> StoredEvent:
        return self._row_to_event(row, deserializer=self._json_deserializer)

    def _update_session_state_sql_and_params(
        self, app_name: str, user_id: str, session_id: str, state: dict[str, Any]
    ) -> tuple[str, tuple[Any, ...]]:
        return self._update_session_state_sql(), (self._json_serializer(state), app_name, user_id, session_id)

    def _delete_session_sqls_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[tuple[str, tuple[str, str, str]]]:
        return ((self._delete_session_sql(), (app_name, user_id, session_id)),)

    def _upsert_app_state_sql_and_params(self, app_name: str, state: dict[str, Any]) -> tuple[str, tuple[Any, ...]]:
        sql = self._upsert_state_sql(self._app_state_table, ("app_name",))
        payload = self._json_serializer(state)
        return sql, (app_name, payload)

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any]
    ) -> tuple[str, tuple[Any, ...]]:
        sql = self._upsert_state_sql(self._user_state_table, ("app_name", "user_id"))
        payload = self._json_serializer(state)
        return sql, (app_name, user_id, payload)

    def _get_metadata_sql_and_params(self, key: str) -> tuple[str, tuple[str]]:
        return self._get_metadata_sql(), (key,)

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        return self._upsert_metadata_sql(), (key, value)

    def _begin_session_write_sync(self, driver: Any) -> AbstractContextManager[None]:
        return explicit_write_tx_sync(driver, self._commit_sync)

    def _begin_session_write_async(self, driver: Any) -> AbstractAsyncContextManager[None]:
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
            session_id, app_name, user_id, dict(state), owner_id
        )
        return WriteThenSelectStatements(
            write_sql=insert_sql,
            write_params=insert_params,
            select_sql=self._get_session_select_sql(),
            select_params=(app_name, user_id, session_id),
        )

    def _get_session_sql_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[str, tuple[str, str, str]]:
        return self._get_session_select_sql(), (app_name, user_id, session_id)

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        return WriteThenSelectStatements(
            write_sql=self._get_session_touch_sql(),
            write_params=(app_name, user_id, session_id),
            select_sql=self._get_session_select_sql(),
            select_params=(app_name, user_id, session_id),
        )

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> WriteThenSelectStatements:
        return WriteThenSelectStatements(
            write_sql=self._update_session_state_sql(),
            write_params=(self._json_serializer(dict(state)), app_name, user_id, session_id),
            select_sql=self._get_session_select_sql(),
            select_params=(app_name, user_id, session_id),
        )

    def _get_app_state_sql_and_params(self, app_name: str) -> tuple[str, tuple[str]]:
        return self._select_app_state_sql(), (app_name,)

    def _get_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, tuple[str, str]]:
        return self._select_user_state_sql(), (app_name, user_id)

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return mssql_row_value(row, name, index)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return mssql_json_dict(raw, deserializer=self._json_deserializer)

    @staticmethod
    def _row_to_session(row: Any, *, deserializer: Any = decode_json) -> StoredSession:
        return {
            "id": str(mssql_row_value(row, "id", 0)),
            "app_name": str(mssql_row_value(row, "app_name", 1)),
            "user_id": str(mssql_row_value(row, "user_id", 2)),
            "state": mssql_json_dict(mssql_row_value(row, "state", 3), deserializer=deserializer),
            "create_time": mssql_ensure_utc(mssql_row_value(row, "create_time", 4)),
            "update_time": mssql_ensure_utc(mssql_row_value(row, "update_time", 5)),
        }

    @staticmethod
    def _row_to_event(row: Any, *, deserializer: Any = decode_json) -> StoredEvent:
        inv = mssql_row_value(row, "invocation_id", 4)
        return {
            "id": str(mssql_row_value(row, "id", 0)),
            "app_name": str(mssql_row_value(row, "app_name", 1)),
            "user_id": str(mssql_row_value(row, "user_id", 2)),
            "session_id": str(mssql_row_value(row, "session_id", 3)),
            "invocation_id": str(inv) if inv is not None else "",
            "timestamp": mssql_ensure_utc(mssql_row_value(row, "timestamp", 5)),
            "event_data": mssql_json_dict(mssql_row_value(row, "event_data", 6), deserializer=deserializer),
        }


class MSSQLSyncADKStore(_MSSQLADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous SQL Server ADK session, event, app/user state, and metadata store."""

    __slots__ = ("_json_column_type", "_native_json")

    def __init__(self, config: MSSQLSyncConfig, *, read_config: MSSQLSyncConfig | None = None) -> None:
        """Initialize the synchronous SQL Server ADK store."""
        super().__init__(config, read_config=read_config)

    def prepare_schema_sync(self, driver: Any) -> None:
        """Resolve the SQL Server JSON column type on the supplied synchronous driver."""
        if self._json_column_type is None:
            self._json_column_type = detect_json_type_sync(driver, self._native_json)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing ADK session and event companion indexes without committing."""
        index_specs = self._session_index_specs()
        existing = existing_index_names_sync(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            driver.execute(ddl)

    def create_tables(self) -> None:
        """Create idempotent T-SQL ADK tables and missing indexes via DataDictionary inspection."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            self.prepare_schema_sync(driver)
            for ddl in self._create_table_ddls():
                driver.execute_script(ddl)
            self.reconcile_companion_objects_sync(driver)
            driver.commit()
        self.reconcile_schema(assume_existing=True)

    def _resolve_json_type(self) -> str:
        if self._json_column_type is not None:
            return self._json_column_type
        try:
            with self._config.provide_session() as driver:
                self._json_column_type = detect_json_type_sync(driver, self._native_json)
        except Exception:
            _logger.debug("Sync MSSQL ADK JSON column type detection failed", exc_info=True)
            return JSON_FALLBACK_TYPE
        return self._json_column_type

    def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl(self._resolve_json_type())

    def _events_table_ddl(self) -> str:
        return self._build_events_ddl(self._resolve_json_type())

    def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl(self._resolve_json_type())

    def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl(self._resolve_json_type())

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        row = driver.select_one_or_none(self._select_app_state_sql(for_update=True), app_name)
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
        row = driver.select_one_or_none(self._select_user_state_sql(for_update=True), app_name, user_id)
        sql, params, merged = self._merge_state_plan(
            row, (app_name, user_id), delta, self._update_user_state_sql(), self._insert_user_state_sql()
        )
        driver.execute(sql, *params)
        return merged


class MSSQLAsyncADKStore(_MSSQLADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous SQL Server ADK session, event, app/user state, and metadata store."""

    __slots__ = ("_json_column_type", "_native_json")

    def __init__(self, config: MSSQLAsyncConfig, *, read_config: MSSQLAsyncConfig | None = None) -> None:
        """Initialize the asynchronous SQL Server ADK store."""
        super().__init__(config, read_config=read_config)

    async def prepare_schema_async(self, driver: Any) -> None:
        """Resolve the SQL Server JSON column type on the supplied asynchronous driver."""
        if self._json_column_type is None:
            self._json_column_type = await detect_json_type_async(driver, self._native_json)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing ADK session and event companion indexes asynchronously without committing."""
        index_specs = self._session_index_specs()
        existing = await existing_index_names_async(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            await driver.execute(ddl)

    async def create_tables(self) -> None:
        """Create idempotent T-SQL ADK tables and missing indexes asynchronously."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            await self.prepare_schema_async(driver)
            for ddl in self._create_table_ddls():
                await driver.execute_script(ddl)
            await self.reconcile_companion_objects_async(driver)
            await driver.commit()
        await self.reconcile_schema(assume_existing=True)

    async def _resolve_json_type(self) -> str:
        if self._json_column_type is not None:
            return self._json_column_type
        try:
            async with self._config.provide_session() as driver:
                self._json_column_type = await detect_json_type_async(driver, self._native_json)
        except Exception:
            _logger.debug("Async MSSQL ADK JSON column type detection failed", exc_info=True)
            return JSON_FALLBACK_TYPE
        return self._json_column_type

    async def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl(await self._resolve_json_type())

    async def _events_table_ddl(self) -> str:
        return self._build_events_ddl(await self._resolve_json_type())

    async def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl(await self._resolve_json_type())

    async def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl(await self._resolve_json_type())

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        row = await driver.select_one_or_none(self._select_app_state_sql(for_update=True), app_name)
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
        row = await driver.select_one_or_none(self._select_user_state_sql(for_update=True), app_name, user_id)
        sql, params, merged = self._merge_state_plan(
            row, (app_name, user_id), delta, self._update_user_state_sql(), self._insert_user_state_sql()
        )
        await driver.execute(sql, *params)
        return merged
