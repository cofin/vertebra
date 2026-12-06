"""MySQL and MariaDB ADK session and event stores."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.extensions.adk import (
    StoredEvent,
    StoredSession,
    normalize_session_list_options,
)
from sqlspec.utils.serializers import from_json

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteThenSelectStatements,
    adk_settings,
    ensure_utc,
    explicit_write_tx_async,
    explicit_write_tx_sync,
    merge_scoped_state,
)
from vertebra.extensions.sqlspec.adapters.mysql.adk._common import (
    MYSQL_ADK_EXTENSION_OPTIONS,
    index_name,
    naive_utc,
    resolve_mysql_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.mysql.core import (
    is_mysql_table_missing,
    mysql_json_dict,
    mysql_json_for_storage,
    mysql_owner_id_column_parts,
    mysql_table_options,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from datetime import datetime

    from sqlspec.extensions.adk import SessionOrderBy
    from sqlspec.extensions.adk.converters import merge_scoped_state

    from vertebra.extensions.sqlspec.adapters.mysql.config import MySQLAsyncConfig, MySQLSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "MySQLAsyncADKStore",
    "MySQLSyncADKStore",
)


class _MySQLADKSessionSQLMixin:
    """Shared MySQL DDL and query builders for synchronous and asynchronous ADK session stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mysql"
    extension_config_options: ClassVar[frozenset[str]] = MYSQL_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2
    _session_reload_failed_template: ClassVar[str] = "Failed to reload newly created MySQL ADK session {session_id}"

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

    if TYPE_CHECKING:

        def _commit_sync(self, driver: Any) -> None: ...

        async def _commit_async(self, driver: Any) -> None: ...

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_mysql_json_codecs(config)

    def _merge_state_delta(self, row: Any | None, delta: Mapping[str, Any]) -> tuple[dict[str, Any], Any]:
        current = mysql_json_dict(row.get("state"), deserializer=self._json_deserializer) if row is not None else {}
        merged = {**current, **delta}
        return merged, self._json_serializer(merged)

    def _build_sessions_ddl(self) -> str:
        adk_cfg = adk_settings(self._config)
        table_options = mysql_table_options(adk_cfg, "session_table_options")
        owner_line = ""
        fk_clause = ""
        if self._owner_id_column_ddl:
            col_def, fk_def = mysql_owner_id_column_parts(self._owner_id_column_ddl)
            owner_line = f"\n    {col_def},"
            if fk_def:
                fk_clause = f",\n    {fk_def}"
        idx_app_user = index_name(self._session_table, "app_user")
        idx_update = index_name(self._session_table, "update_time")
        return (
            f"CREATE TABLE IF NOT EXISTS {self._session_table} (\n"
            "    id VARCHAR(128) PRIMARY KEY,\n"
            "    app_name VARCHAR(128) NOT NULL,\n"
            f"    user_id VARCHAR(128) NOT NULL,{owner_line}\n"
            "    state JSON NOT NULL,\n"
            "    create_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\n"
            "    update_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),\n"
            f"    INDEX {idx_app_user} (app_name, user_id),\n"
            f"    INDEX {idx_update} (update_time DESC){fk_clause}\n"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci{table_options};"
        )

    def _build_events_ddl(self) -> str:
        adk_cfg = adk_settings(self._config)
        generated_cols = ""
        generated_idxs = ""
        if adk_cfg.get("enable_event_generated_columns", False):
            generated_cols = (
                ",\n"
                "    author_gc VARCHAR(256) GENERATED ALWAYS AS (JSON_UNQUOTE(JSON_EXTRACT(event_data, '$.author'))) STORED,\n"
                "    node_path_gc VARCHAR(512) GENERATED ALWAYS AS (JSON_UNQUOTE(JSON_EXTRACT(event_data, '$.node_info.path'))) STORED"
            )
            generated_idxs = (
                f",\n    INDEX {index_name(self._events_table, 'author_gc')} (session_id, author_gc, timestamp ASC),\n"
                f"    INDEX {index_name(self._events_table, 'node_path_gc')} (session_id, node_path_gc, timestamp ASC)"
            )
        covering = ", invocation_id" if adk_cfg.get("enable_covering_indexes", False) else ""
        table_options = mysql_table_options(adk_cfg, "events_table_options")
        return (
            f"CREATE TABLE IF NOT EXISTS {self._events_table} (\n"
            "    id VARCHAR(128) PRIMARY KEY,\n"
            "    app_name VARCHAR(128) NOT NULL,\n"
            "    user_id VARCHAR(128) NOT NULL,\n"
            "    session_id VARCHAR(128) NOT NULL,\n"
            "    invocation_id VARCHAR(256) NOT NULL,\n"
            "    timestamp TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\n"
            f"    event_data JSON NOT NULL{generated_cols},\n"
            f"    FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE,\n"
            f"    INDEX {index_name(self._events_table, 'scope')} (app_name, user_id, session_id, timestamp ASC{covering}),\n"
            f"    INDEX {index_name(self._events_table, 'session')} (session_id, timestamp ASC{covering}),\n"
            f"    INDEX {index_name(self._events_table, 'app_timestamp')} (app_name, timestamp ASC){generated_idxs}\n"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci{table_options};"
        )

    def _build_app_states_ddl(self) -> str:
        adk_cfg = adk_settings(self._config)
        table_options = mysql_table_options(adk_cfg, "app_state_table_options")
        return (
            f"CREATE TABLE IF NOT EXISTS {self._app_state_table} (\n"
            "    app_name VARCHAR(128) PRIMARY KEY,\n"
            "    state JSON NOT NULL,\n"
            "    update_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)\n"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci{table_options};"
        )

    def _build_user_states_ddl(self) -> str:
        adk_cfg = adk_settings(self._config)
        table_options = mysql_table_options(adk_cfg, "user_state_table_options")
        return (
            f"CREATE TABLE IF NOT EXISTS {self._user_state_table} (\n"
            "    app_name VARCHAR(128) NOT NULL,\n"
            "    user_id VARCHAR(128) NOT NULL,\n"
            "    state JSON NOT NULL,\n"
            "    update_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),\n"
            "    PRIMARY KEY (app_name, user_id)\n"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci{table_options};"
        )

    def _build_metadata_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._metadata_table} (\n"
            "    `key` VARCHAR(128) PRIMARY KEY,\n"
            "    value VARCHAR(512) NOT NULL\n"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;"
        )

    def _drop_app_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {self._app_state_table}"

    def _drop_user_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {self._user_state_table}"

    def _drop_metadata_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {self._metadata_table}"

    def _drop_tables_sql(self) -> list[str]:
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            f"DROP TABLE IF EXISTS {self._events_table}",
            f"DROP TABLE IF EXISTS {self._session_table}",
        ]

    def _create_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None,
    ) -> tuple[str, tuple[Any, ...]]:
        state_json = self._json_serializer(state)
        if self._owner_id_column_name:
            sql = (
                f"INSERT INTO {self._session_table} "
                f"(id, app_name, user_id, {self._owner_id_column_name}, state, create_time, update_time) "
                "VALUES (?, ?, ?, ?, ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))"
            )
            return sql, (session_id, app_name, user_id, owner_id, state_json)
        sql = (
            f"INSERT INTO {self._session_table} "
            "(id, app_name, user_id, state, create_time, update_time) "
            "VALUES (?, ?, ?, ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))"
        )
        return sql, (session_id, app_name, user_id, state_json)

    def _get_session_select_sql(self) -> str:
        return (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {self._session_table} "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _get_session_touch_sql(self) -> str:
        return (
            f"UPDATE {self._session_table} SET update_time = UTC_TIMESTAMP(6) "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _update_session_state_sql(self) -> str:
        return (
            f"UPDATE {self._session_table} SET state = ?, update_time = UTC_TIMESTAMP(6) "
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
            params.extend((page_limit, page_offset))
            page_clause = " LIMIT ? OFFSET ?"
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {self._session_table} "
            f"WHERE {where_clause} ORDER BY {column} {direction}, id {direction}{page_clause}"
        )
        return sql, tuple(params)

    def _delete_session_sql(self) -> str:
        return f"DELETE FROM {self._session_table} WHERE app_name = ? AND user_id = ? AND id = ?"

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        sql = (
            f"INSERT INTO {self._events_table} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT ?, ?, ?, ?, ?, ?, ? "
            f"FROM {self._session_table} "
            "WHERE id = ? AND app_name = ? AND user_id = ?"
        )
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record["invocation_id"],
            naive_utc(event_record["timestamp"]),
            mysql_json_for_storage(event_record["event_data"], serializer=self._json_serializer),
            session_id,
            app_name,
            user_id,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {self._events_table} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record["invocation_id"],
            naive_utc(event_record["timestamp"]),
            mysql_json_for_storage(event_record["event_data"], serializer=self._json_serializer),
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
        clauses = ["s.app_name = ?", "s.user_id = ?", "s.id = ?"]
        params: list[Any] = [app_name, user_id, session_id]
        if after_timestamp is not None:
            clauses.append("e.timestamp > ?")
            params.append(naive_utc(after_timestamp))
        order_direction = "DESC" if limit is not None else "ASC"
        limit_sql = ""
        if limit is not None:
            limit_sql = " LIMIT ?"
            params.append(int(limit))
        sql = (
            "SELECT e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, e.timestamp, e.event_data "
            f"FROM {self._events_table} e "
            f"JOIN {self._session_table} s "
            "ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE {' AND '.join(clauses)} ORDER BY e.timestamp {order_direction}{limit_sql}"
        )
        return sql, tuple(params)

    def _delete_before_sql_and_params(
        self,
        table_name: str,
        column_name: str,
        threshold: datetime,
        app_name: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        sql = f"DELETE FROM {table_name} WHERE {column_name} < ?"
        params: list[Any] = [naive_utc(threshold)]
        if app_name is not None:
            sql = f"{sql} AND app_name = ?"
            params.append(app_name)
        return sql, tuple(params)

    def _ensure_app_state_row_sql(self) -> str:
        return (
            f"INSERT IGNORE INTO {self._app_state_table} (app_name, state, update_time) VALUES (?, ?, UTC_TIMESTAMP(6))"
        )

    def _select_app_state_sql(self) -> str:
        return f"SELECT state FROM {self._app_state_table} WHERE app_name = ?"

    def _select_app_state_for_update_sql(self) -> str:
        return f"SELECT state FROM {self._app_state_table} WHERE app_name = ? FOR UPDATE"

    def _update_app_state_sql(self) -> str:
        return f"UPDATE {self._app_state_table} SET state = ?, update_time = UTC_TIMESTAMP(6) WHERE app_name = ?"

    def _ensure_user_state_row_sql(self) -> str:
        return (
            f"INSERT IGNORE INTO {self._user_state_table} (app_name, user_id, state, update_time) "
            "VALUES (?, ?, ?, UTC_TIMESTAMP(6))"
        )

    def _select_user_state_sql(self) -> str:
        return f"SELECT state FROM {self._user_state_table} WHERE app_name = ? AND user_id = ?"

    def _select_user_state_for_update_sql(self) -> str:
        return f"SELECT state FROM {self._user_state_table} WHERE app_name = ? AND user_id = ? FOR UPDATE"

    def _update_user_state_sql(self) -> str:
        return (
            f"UPDATE {self._user_state_table} SET state = ?, update_time = UTC_TIMESTAMP(6) "
            "WHERE app_name = ? AND user_id = ?"
        )

    def _upsert_app_state_sql(self) -> str:
        return (
            f"INSERT INTO {self._app_state_table} (app_name, state, update_time) "
            "VALUES (?, ?, UTC_TIMESTAMP(6)) "
            "ON DUPLICATE KEY UPDATE state = VALUES(state), update_time = UTC_TIMESTAMP(6)"
        )

    def _upsert_user_state_sql(self) -> str:
        return (
            f"INSERT INTO {self._user_state_table} (app_name, user_id, state, update_time) "
            "VALUES (?, ?, ?, UTC_TIMESTAMP(6)) "
            "ON DUPLICATE KEY UPDATE state = VALUES(state), update_time = UTC_TIMESTAMP(6)"
        )

    def _get_metadata_sql(self) -> str:
        return f"SELECT value FROM {self._metadata_table} WHERE `key` = ?"

    def _set_metadata_sql(self) -> str:
        return f"INSERT INTO {self._metadata_table} (`key`, value) VALUES (?, ?) ON DUPLICATE KEY UPDATE value = VALUES(value)"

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
        return is_mysql_table_missing(exc)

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
        return self._upsert_app_state_sql(), (app_name, self._json_serializer(state))

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any]
    ) -> tuple[str, tuple[Any, ...]]:
        return self._upsert_user_state_sql(), (app_name, user_id, self._json_serializer(state))

    def _get_metadata_sql_and_params(self, key: str) -> tuple[str, tuple[str]]:
        return self._get_metadata_sql(), (key,)

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        return self._set_metadata_sql(), (key, value)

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

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return mysql_json_dict(raw, deserializer=self._json_deserializer)

    @staticmethod
    def _row_to_session(row: Mapping[str, Any], *, deserializer: Any = from_json) -> StoredSession:
        """Decode a MySQL session row mapping into a ``StoredSession``."""
        return {
            "id": str(row["id"]),
            "app_name": str(row["app_name"]),
            "user_id": str(row["user_id"]),
            "state": mysql_json_dict(row.get("state"), deserializer=deserializer),
            "create_time": ensure_utc(row["create_time"]),
            "update_time": ensure_utc(row["update_time"]),
        }

    @staticmethod
    def _row_to_event(row: Mapping[str, Any], *, deserializer: Any = from_json) -> StoredEvent:
        """Decode a MySQL event row mapping into a ``StoredEvent``."""
        return {
            "id": str(row["id"]),
            "app_name": str(row["app_name"]),
            "user_id": str(row["user_id"]),
            "session_id": str(row["session_id"]),
            "invocation_id": str(row["invocation_id"]),
            "timestamp": ensure_utc(row["timestamp"]),
            "event_data": mysql_json_dict(row.get("event_data"), deserializer=deserializer),
        }


class MySQLSyncADKStore(_MySQLADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous MySQL/MariaDB ADK session, event, state, and metadata store using ``?`` binds."""

    __slots__ = ()

    def __init__(self, config: MySQLSyncConfig, *, read_config: MySQLSyncConfig | None = None) -> None:
        """Initialize the synchronous MySQL ADK session/event store."""
        super().__init__(config, read_config=read_config)

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        driver.execute(self._ensure_app_state_row_sql(), app_name, self._json_serializer({}))
        row = driver.select_one_or_none(self._select_app_state_for_update_sql(), app_name)
        merged, encoded = self._merge_state_delta(row, delta)
        driver.execute(self._update_app_state_sql(), encoded, app_name)
        return merged

    def _merge_user_state_delta_sync(
        self,
        driver: Any,
        app_name: str,
        user_id: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        driver.execute(self._ensure_user_state_row_sql(), app_name, user_id, self._json_serializer({}))
        row = driver.select_one_or_none(self._select_user_state_for_update_sql(), app_name, user_id)
        merged, encoded = self._merge_state_delta(row, delta)
        driver.execute(self._update_user_state_sql(), encoded, app_name, user_id)
        return merged


class MySQLAsyncADKStore(_MySQLADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous MySQL/MariaDB ADK session, event, state, and metadata store using ``?`` binds."""

    __slots__ = ()

    def __init__(self, config: MySQLAsyncConfig, *, read_config: MySQLAsyncConfig | None = None) -> None:
        """Initialize the asynchronous MySQL ADK session/event store."""
        super().__init__(config, read_config=read_config)

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        await driver.execute(self._ensure_app_state_row_sql(), app_name, self._json_serializer({}))
        row = await driver.select_one_or_none(self._select_app_state_for_update_sql(), app_name)
        merged, encoded = self._merge_state_delta(row, delta)
        await driver.execute(self._update_app_state_sql(), encoded, app_name)
        return merged

    async def _merge_user_state_delta_async(
        self,
        driver: Any,
        app_name: str,
        user_id: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        await driver.execute(self._ensure_user_state_row_sql(), app_name, user_id, self._json_serializer({}))
        row = await driver.select_one_or_none(self._select_user_state_for_update_sql(), app_name, user_id)
        merged, encoded = self._merge_state_delta(row, delta)
        await driver.execute(self._update_user_state_sql(), encoded, app_name, user_id)
        return merged
