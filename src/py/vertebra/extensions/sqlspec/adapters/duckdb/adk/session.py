"""DuckDB ADK session and event stores."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlspec.extensions.adk import (
    StoredEvent,
    StoredSession,
    normalize_session_list_options,
)

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    ReturningStatement,
    WriteStatement,
    adk_settings,
    ensure_utc,
    explicit_write_tx_async,
    explicit_write_tx_sync,
    merge_scoped_state,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adapters.duckdb.adk._common import (
    DUCKDB_ADK_EXTENSION_OPTIONS,
    duckdb_index_name,
)
from vertebra.extensions.sqlspec.adapters.duckdb.core import (
    duckdb_json_dict,
    duckdb_row_value,
    format_duckdb_identifier,
    is_duckdb_table_missing,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.extensions.adk import SessionOrderBy

    from vertebra.extensions.sqlspec.adapters.duckdb.config import DuckDBAsyncConfig, DuckDBSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DuckDBAsyncADKStore",
    "DuckDBSyncADKStore",
)

_logger = logging.getLogger(__name__)


class _DuckDBADKSessionSQLMixin:
    """Shared DuckDB DDL and SQL query builders for sync and async ADK session stores."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_duckdb"
    _max_table_name_parts: ClassVar[int] = 2
    extension_config_options: ClassVar[frozenset[str]] = DUCKDB_ADK_EXTENSION_OPTIONS
    _session_not_found_template: ClassVar[str] = "Session not found: {session_id}"

    if TYPE_CHECKING:
        _session_table: str
        _events_table: str
        _app_state_table: str
        _user_state_table: str
        _metadata_table: str
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _config: Any

        def _commit_sync(self, driver: Any) -> None: ...

        async def _commit_async(self, driver: Any) -> None: ...

    def _session_index_statements(self) -> list[str]:
        session_ref = format_duckdb_identifier(self._session_table)
        return [
            f"CREATE INDEX IF NOT EXISTS {duckdb_index_name(self._session_table, 'app_user')} ON {session_ref}(app_name, user_id)",
            f"CREATE INDEX IF NOT EXISTS {duckdb_index_name(self._session_table, 'update_time')} ON {session_ref}(update_time DESC)",
        ]

    def _event_generated_column_index_statements(self) -> list[str]:
        adk_cfg = adk_settings(self._config)
        if not (
            adk_cfg.get("enable_event_generated_columns", False)
            and adk_cfg.get("enable_event_generated_column_indexes", False)
        ):
            return []
        events_ref = format_duckdb_identifier(self._events_table)
        return [
            f"CREATE INDEX IF NOT EXISTS {duckdb_index_name(self._events_table, 'author_gc')} ON {events_ref}(session_id, author_gc, timestamp ASC)",
            f"CREATE INDEX IF NOT EXISTS {duckdb_index_name(self._events_table, 'node_path_gc')} ON {events_ref}(session_id, node_path_gc, timestamp ASC)",
        ]

    def _event_index_statements(self) -> list[str]:
        events_ref = format_duckdb_identifier(self._events_table)
        return [
            f"CREATE INDEX IF NOT EXISTS {duckdb_index_name(self._events_table, 'session')} ON {events_ref}(session_id, timestamp ASC)",
            f"CREATE INDEX IF NOT EXISTS {duckdb_index_name(self._events_table, 'app_timestamp')} ON {events_ref}(app_name, timestamp ASC)",
            *self._event_generated_column_index_statements(),
        ]

    def _companion_index_statements(self) -> list[str]:
        return [*self._session_index_statements(), *self._event_index_statements()]

    def _build_sessions_ddl(self) -> str:
        session_ref = format_duckdb_identifier(self._session_table)
        owner_line = f",\n    {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        index_lines = ";\n".join(self._session_index_statements())
        return (
            f"CREATE TABLE IF NOT EXISTS {session_ref} (\n"
            "    id VARCHAR PRIMARY KEY,\n"
            "    app_name VARCHAR NOT NULL,\n"
            f"    user_id VARCHAR NOT NULL{owner_line},\n"
            "    state VARCHAR NOT NULL,\n"
            "    create_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
            "    update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
            ");\n"
            f"{index_lines};"
        )

    def _build_events_ddl(self) -> str:
        events_ref = format_duckdb_identifier(self._events_table)
        adk_cfg = adk_settings(self._config)
        gen_cols = ""
        if adk_cfg.get("enable_event_generated_columns", False):
            gen_cols = (
                ",\n    author_gc VARCHAR GENERATED ALWAYS AS "
                f"(NULLIF(regexp_extract(event_data, '{_DUCKDB_AUTHOR_EXTRACT_RE}', 1), '')) VIRTUAL,\n"
                "    node_path_gc VARCHAR GENERATED ALWAYS AS "
                f"(NULLIF(regexp_extract(event_data, '{_DUCKDB_NODE_PATH_EXTRACT_RE}', 1), '')) VIRTUAL"
            )
        index_lines = ";\n".join(self._event_index_statements())
        return (
            f"CREATE TABLE IF NOT EXISTS {events_ref} (\n"
            "    id VARCHAR PRIMARY KEY,\n"
            "    app_name VARCHAR NOT NULL,\n"
            "    user_id VARCHAR NOT NULL,\n"
            "    session_id VARCHAR NOT NULL,\n"
            "    invocation_id VARCHAR,\n"
            "    timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
            f"    event_data VARCHAR NOT NULL{gen_cols}\n"
            ");\n"
            f"{index_lines};"
        )

    def _build_app_states_ddl(self) -> str:
        app_ref = format_duckdb_identifier(self._app_state_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {app_ref} (\n"
            "    app_name VARCHAR PRIMARY KEY,\n"
            "    state VARCHAR NOT NULL,\n"
            "    update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
            ");"
        )

    def _build_user_states_ddl(self) -> str:
        user_ref = format_duckdb_identifier(self._user_state_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {user_ref} (\n"
            "    app_name VARCHAR NOT NULL,\n"
            "    user_id VARCHAR NOT NULL,\n"
            "    state VARCHAR NOT NULL,\n"
            "    update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
            "    PRIMARY KEY (app_name, user_id)\n"
            ");"
        )

    def _build_metadata_ddl(self) -> str:
        meta_ref = format_duckdb_identifier(self._metadata_table)
        return f"CREATE TABLE IF NOT EXISTS {meta_ref} (\n    key VARCHAR PRIMARY KEY,\n    value VARCHAR NOT NULL\n);"

    def _drop_app_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {format_duckdb_identifier(self._app_state_table)}"

    def _drop_user_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {format_duckdb_identifier(self._user_state_table)}"

    def _drop_metadata_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {format_duckdb_identifier(self._metadata_table)}"

    def _drop_tables_sql(self) -> list[str]:
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            f"DROP TABLE IF EXISTS {format_duckdb_identifier(self._events_table)}",
            f"DROP TABLE IF EXISTS {format_duckdb_identifier(self._session_table)}",
        ]

    @staticmethod
    def _validate_event_scope(event_record: StoredEvent, app_name: str, user_id: str, session_id: str) -> None:
        if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
            app_name,
            user_id,
            session_id,
        ):
            msg = (
                f"event_record scope ({event_record['app_name']!r}, {event_record['user_id']!r}, "
                f"{event_record['session_id']!r}) does not match target ({app_name!r}, {user_id!r}, {session_id!r})"
            )
            raise ValueError(msg)

    def _create_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None,
        now_iso: str,
    ) -> tuple[str, tuple[Any, ...]]:
        session_ref = format_duckdb_identifier(self._session_table)
        state_json = encode_json(state)
        if self._owner_id_column_name:
            owner_ident = format_duckdb_identifier(self._owner_id_column_name)
            sql = (
                f"INSERT INTO {session_ref} "
                f"(id, app_name, user_id, {owner_ident}, state, create_time, update_time) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)"
            )
            return sql, (session_id, app_name, user_id, owner_id, state_json, now_iso, now_iso)
        sql = (
            f"INSERT INTO {session_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )
        return sql, (session_id, app_name, user_id, state_json, now_iso, now_iso)

    def _get_session_select_sql(self) -> str:
        session_ref = format_duckdb_identifier(self._session_table)
        return (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {session_ref} "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _get_session_renew_sql(self) -> str:
        session_ref = format_duckdb_identifier(self._session_table)
        return (
            f"UPDATE {session_ref} SET update_time = ? "
            "WHERE app_name = ? AND user_id = ? AND id = ? "
            "RETURNING id, app_name, user_id, state, create_time, update_time"
        )

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
    ) -> tuple[str, tuple[Any, ...]]:
        session_ref = format_duckdb_identifier(self._session_table)
        now_iso = datetime.now(UTC).isoformat()
        sql = f"UPDATE {session_ref} SET state = ?, update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?"
        return sql, (encode_json(state), now_iso, app_name, user_id, session_id)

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
        table_ref = format_duckdb_identifier(self._session_table)
        params: list[Any] = [app_name]
        where = "WHERE app_name = ?"
        if user_id is not None:
            where += " AND user_id = ?"
            params.append(user_id)
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {table_ref} "
            f"{where} ORDER BY {column} {direction}, id {direction}"
        )
        if page_limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend((int(page_limit), int(page_offset)))
        return sql, tuple(params)

    def _delete_session_sqls(self) -> tuple[str, str]:
        events_ref = format_duckdb_identifier(self._events_table)
        session_ref = format_duckdb_identifier(self._session_table)
        delete_events_sql = f"DELETE FROM {events_ref} WHERE app_name = ? AND user_id = ? AND session_id = ?"
        delete_session_sql = f"DELETE FROM {session_ref} WHERE app_name = ? AND user_id = ? AND id = ?"
        return delete_events_sql, delete_session_sql

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        events_ref = format_duckdb_identifier(self._events_table)
        session_ref = format_duckdb_identifier(self._session_table)
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        sql = (
            f"INSERT INTO {events_ref} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT ?, ?, ?, ?, ?, ?, ? "
            f"WHERE EXISTS (SELECT 1 FROM {session_ref} WHERE id = ? AND app_name = ? AND user_id = ?) "
            "RETURNING 1 AS inserted"
        )
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record["invocation_id"],
            ensure_utc(event_record["timestamp"]).isoformat(),
            encode_json(event_record["event_data"]),
            session_id,
            app_name,
            user_id,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        events_ref = format_duckdb_identifier(self._events_table)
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
            event_record["invocation_id"],
            ensure_utc(event_record["timestamp"]).isoformat(),
            encode_json(event_record["event_data"]),
        )
        return sql, params

    def _update_session_returning_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        now_iso: str,
    ) -> tuple[str, tuple[Any, ...]]:
        session_ref = format_duckdb_identifier(self._session_table)
        sql = (
            f"UPDATE {session_ref} SET state = ?, update_time = ? "
            "WHERE app_name = ? AND user_id = ? AND id = ? "
            "RETURNING id, app_name, user_id, state, create_time, update_time"
        )
        return sql, (encode_json(state), now_iso, app_name, user_id, session_id)

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, tuple[Any, ...]]:
        events_ref = format_duckdb_identifier(self._events_table)
        session_ref = format_duckdb_identifier(self._session_table)
        clauses = ["s.app_name = ?", "s.user_id = ?", "s.id = ?"]
        params: list[Any] = [app_name, user_id, session_id]
        if after_timestamp is not None:
            clauses.append("e.timestamp > ?")
            params.append(after_timestamp.astimezone(UTC).isoformat())
        if limit is not None:
            order_and_limit = "ORDER BY e.timestamp DESC, e.rowid DESC LIMIT ?"
            params.append(int(limit))
        else:
            order_and_limit = "ORDER BY e.timestamp ASC"
        sql = (
            "SELECT e.id, e.session_id, e.invocation_id, e.timestamp, e.event_data, s.app_name, s.user_id "
            f"FROM {events_ref} e "
            f"JOIN {session_ref} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE {' AND '.join(clauses)} {order_and_limit}"
        )
        return sql, tuple(params)

    def _delete_before_sql_and_params(
        self,
        table_name: str,
        column: str,
        cutoff: datetime,
        app_name: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        ref = format_duckdb_identifier(table_name)
        where = f"WHERE {column} < ?"
        params: list[Any] = [cutoff.astimezone(UTC).isoformat()]
        if app_name is not None:
            where += " AND app_name = ?"
            params.append(app_name)
        return f"DELETE FROM {ref} {where} RETURNING 1 AS deleted", tuple(params)

    def _delete_idle_sessions_sqls_and_params(
        self,
        updated_before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, tuple[Any, ...]]:
        events_ref = format_duckdb_identifier(self._events_table)
        session_ref = format_duckdb_identifier(self._session_table)
        where = "WHERE update_time < ?"
        params: list[Any] = [updated_before.astimezone(UTC).isoformat()]
        if app_name is not None:
            where += " AND app_name = ?"
            params.append(app_name)
        delete_events_sql = f"DELETE FROM {events_ref} WHERE session_id IN (SELECT id FROM {session_ref} {where})"
        delete_sessions_sql = f"DELETE FROM {session_ref} {where} RETURNING 1 AS deleted"
        return delete_events_sql, delete_sessions_sql, tuple(params)

    @staticmethod
    def _select_state_sql(table_name: str, key_columns: tuple[str, ...]) -> str:
        table_ref = format_duckdb_identifier(table_name)
        where = " AND ".join(f"{format_duckdb_identifier(col)} = ?" for col in key_columns)
        return f"SELECT state FROM {table_ref} WHERE {where}"

    @staticmethod
    def _upsert_state_sql(table_name: str, key_columns: tuple[str, ...]) -> str:
        table_ref = format_duckdb_identifier(table_name)
        cols = ", ".join(format_duckdb_identifier(col) for col in (*key_columns, "state", "update_time"))
        placeholders = ", ".join("?" for _ in range(len(key_columns) + 2))
        conflict = ", ".join(format_duckdb_identifier(col) for col in key_columns)
        return (
            f"INSERT INTO {table_ref} ({cols}) VALUES ({placeholders}) "
            f"ON CONFLICT({conflict}) DO UPDATE SET state = excluded.state, update_time = excluded.update_time"
        )

    def _get_metadata_sql(self) -> str:
        meta_ref = format_duckdb_identifier(self._metadata_table)
        return f"SELECT value FROM {meta_ref} WHERE key = ?"

    def _set_metadata_sql(self) -> str:
        meta_ref = format_duckdb_identifier(self._metadata_table)
        return (
            f"INSERT INTO {meta_ref} (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value"
        )

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_duckdb_table_missing(exc)

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        deserializer = getattr(self, "_json_deserializer", None) or decode_json
        rec = self._row_to_session(row, deserializer=deserializer)
        if merge_scopes:
            rec["state"] = merge_scoped_state(rec["state"], app_state, user_state)
        return rec

    def _decode_event_row(self, row: Any) -> StoredEvent:
        deserializer = getattr(self, "_json_deserializer", None) or decode_json
        return self._row_to_event(row, deserializer=deserializer)

    def _delete_session_sqls_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> list[tuple[str, tuple[str, str, str]]]:
        delete_events_sql, delete_session_sql = self._delete_session_sqls()
        return [
            (delete_events_sql, (app_name, user_id, session_id)),
            (delete_session_sql, (app_name, user_id, session_id)),
        ]

    def _upsert_app_state_sql_and_params(self, app_name: str, state: dict[str, Any]) -> tuple[str, tuple[Any, ...]]:
        sql = self._upsert_state_sql(self._app_state_table, ("app_name",))
        serializer = getattr(self, "_json_serializer", None) or encode_json
        return sql, (app_name, serializer(state), datetime.now(UTC).isoformat())

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any]
    ) -> tuple[str, tuple[Any, ...]]:
        sql = self._upsert_state_sql(self._user_state_table, ("app_name", "user_id"))
        serializer = getattr(self, "_json_serializer", None) or encode_json
        return sql, (app_name, user_id, serializer(state), datetime.now(UTC).isoformat())

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        return self._set_metadata_sql(), (key, value)

    def _begin_session_write_sync(self, driver: Any) -> AbstractContextManager[None]:
        return explicit_write_tx_sync(driver, self._commit_sync)

    def _begin_session_write_async(self, driver: Any) -> AbstractAsyncContextManager[None]:
        return explicit_write_tx_async(driver, self._commit_async)

    def _encode_session_timestamp(self, dt: datetime) -> str:
        return dt.isoformat()

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteStatement:
        sql, params = self._create_session_sql_and_params(
            session_id, app_name, user_id, dict(state), owner_id, str(now)
        )
        return WriteStatement(sql=sql, params=params)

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

    def _get_session_sql_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[str, tuple[str, str, str]]:
        return self._get_session_select_sql(), (app_name, user_id, session_id)

    def _get_session_renew_plan(self, app_name: str, user_id: str, session_id: str, now: Any) -> ReturningStatement:
        return ReturningStatement(sql=self._get_session_renew_sql(), params=(now, app_name, user_id, session_id))

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> ReturningStatement:
        sql, params = self._update_session_returning_sql_and_params(
            app_name, user_id, session_id, dict(state), str(now)
        )
        return ReturningStatement(sql=sql, params=params)

    def _get_app_state_sql_and_params(self, app_name: str) -> tuple[str, tuple[str]]:
        return self._select_state_sql(self._app_state_table, ("app_name",)), (app_name,)

    def _get_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, tuple[str, str]]:
        return self._select_state_sql(self._user_state_table, ("app_name", "user_id")), (app_name, user_id)

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return duckdb_row_value(row, name, index)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return duckdb_json_dict(raw) if raw is not None else None

    def _merge_state_upsert_plan(
        self,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        existing: dict[str, Any] | None,
        delta: Mapping[str, Any],
        now_iso: str,
    ) -> tuple[dict[str, Any], str, tuple[Any, ...]]:
        merged = dict(existing) if existing else {}
        merged.update(delta)
        sql = self._upsert_state_sql(table_name, key_columns)
        return merged, sql, (*key_values, encode_json(merged), now_iso)

    @staticmethod
    def _row_to_session(row: Any, *, deserializer: Callable[[Any], Any] = decode_json) -> StoredSession:
        return cast(
            "StoredSession",
            {
                "id": str(duckdb_row_value(row, "id", 0)),
                "app_name": str(duckdb_row_value(row, "app_name", 1)),
                "user_id": str(duckdb_row_value(row, "user_id", 2)),
                "state": duckdb_json_dict(duckdb_row_value(row, "state", 3), deserializer=deserializer),
                "create_time": ensure_utc(duckdb_row_value(row, "create_time", 4)),
                "update_time": ensure_utc(duckdb_row_value(row, "update_time", 5)),
            },
        )

    @staticmethod
    def _row_to_event(row: Any, *, deserializer: Callable[[Any], Any] = decode_json) -> StoredEvent:
        inv = duckdb_row_value(row, "invocation_id", 2)
        return cast(
            "StoredEvent",
            {
                "id": str(duckdb_row_value(row, "id", 0)),
                "session_id": str(duckdb_row_value(row, "session_id", 1)),
                "invocation_id": str(inv) if inv is not None else None,
                "timestamp": ensure_utc(duckdb_row_value(row, "timestamp", 3)),
                "event_data": duckdb_json_dict(duckdb_row_value(row, "event_data", 4), deserializer=deserializer),
                "app_name": str(duckdb_row_value(row, "app_name", 5)),
                "user_id": str(duckdb_row_value(row, "user_id", 6)),
            },
        )


class DuckDBSyncADKStore(_DuckDBADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous DuckDB ADK session and event store over Vertebra `DuckDBSyncDriver`."""

    __slots__ = ()

    def __init__(self, config: DuckDBSyncConfig, *, read_config: DuckDBSyncConfig | None = None) -> None:
        """Initialize the synchronous DuckDB ADK session store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing session and event companion indexes without committing."""
        for statement in self._companion_index_statements():
            driver.execute(statement)

    def create_tables(self) -> None:
        """Create ADK session, event, state, and metadata tables synchronously."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        super().create_tables()
        self.reconcile_schema(assume_existing=True)

    @returns_when_table_missing(0)
    def delete_idle_sessions(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Delete sessions (and child events) whose `update_time` predates `updated_before`."""
        delete_events_sql, delete_sessions_sql, params = self._delete_idle_sessions_sqls_and_params(
            updated_before, app_name
        )
        with self._config.provide_session() as driver:
            driver.begin()
            try:
                driver.execute(delete_events_sql, *params)
                rows = driver.select(delete_sessions_sql, *params)
                driver.commit()
            except BaseException as exc:
                try:
                    driver.rollback()
                except Exception as rb_exc:
                    _logger.debug("Sync DuckDB ADK session rollback failed", exc_info=True)
                    exc.add_note(f"rollback failed: {rb_exc!r}")
                raise
        return len(rows)

    @returns_when_table_missing(None)
    def get_metadata(self, key: str) -> str | None:
        """Fetch an internal ADK metadata string synchronously."""
        with self._provide_replica_session(primary=False) as driver:
            val = driver.select_value_or_none(self._get_metadata_sql(), key)
        return str(val) if val is not None else None

    def _provide_state_read_session_sync(self) -> AbstractContextManager[Any]:
        return self._provide_replica_session(primary=False)

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_sync(driver, self._app_state_table, ("app_name",), (app_name,), delta, str(now))

    def _merge_user_state_delta_sync(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_sync(
            driver, self._user_state_table, ("app_name", "user_id"), (app_name, user_id), delta, str(now)
        )

    def _apply_state_delta_sync(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        delta: Mapping[str, Any],
        now_iso: str,
    ) -> dict[str, Any]:
        existing = self._select_state_with_driver_sync(
            driver, self._select_state_sql(table_name, key_columns), key_values
        )
        merged, sql, params = self._merge_state_upsert_plan(
            table_name, key_columns, key_values, existing, delta, now_iso
        )
        driver.execute(sql, *params)
        return merged


class DuckDBAsyncADKStore(_DuckDBADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous DuckDB ADK session and event store over Vertebra `DuckDBAsyncDriver`."""

    __slots__ = ()

    def __init__(self, config: DuckDBAsyncConfig, *, read_config: DuckDBAsyncConfig | None = None) -> None:
        """Initialize the asynchronous DuckDB ADK session store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing session and event companion indexes without committing."""
        for statement in self._companion_index_statements():
            await driver.execute(statement)

    async def create_tables(self) -> None:
        """Create ADK session, event, state, and metadata tables asynchronously."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        await super().create_tables()
        await self.reconcile_schema(assume_existing=True)

    @returns_when_table_missing_async(0)
    async def delete_idle_sessions(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Delete sessions (and child events) whose `update_time` predates `updated_before`."""
        delete_events_sql, delete_sessions_sql, params = self._delete_idle_sessions_sqls_and_params(
            updated_before, app_name
        )
        async with self._config.provide_session() as driver:
            await driver.begin()
            try:
                await driver.execute(delete_events_sql, *params)
                rows = await driver.select(delete_sessions_sql, *params)
                await driver.commit()
            except BaseException as exc:
                try:
                    await driver.rollback()
                except Exception as rb_exc:
                    _logger.debug("Async DuckDB ADK session rollback failed", exc_info=True)
                    exc.add_note(f"rollback failed: {rb_exc!r}")
                raise
        return len(rows)

    @returns_when_table_missing_async(None)
    async def get_metadata(self, key: str) -> str | None:
        """Fetch an internal ADK metadata string asynchronously."""
        async with self._provide_replica_session(primary=False) as driver:
            val = await driver.select_value_or_none(self._get_metadata_sql(), key)
        return str(val) if val is not None else None

    def _provide_state_read_session_async(self) -> AbstractAsyncContextManager[Any]:
        return self._provide_replica_session(primary=False)

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_async(
            driver, self._app_state_table, ("app_name",), (app_name,), delta, str(now)
        )

    async def _merge_user_state_delta_async(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_async(
            driver, self._user_state_table, ("app_name", "user_id"), (app_name, user_id), delta, str(now)
        )

    async def _apply_state_delta_async(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        delta: Mapping[str, Any],
        now_iso: str,
    ) -> dict[str, Any]:
        existing = await self._select_state_with_driver_async(
            driver, self._select_state_sql(table_name, key_columns), key_values
        )
        merged, sql, params = self._merge_state_upsert_plan(
            table_name, key_columns, key_values, existing, delta, now_iso
        )
        await driver.execute(sql, *params)
        return merged


_DUCKDB_AUTHOR_EXTRACT_RE: Final[str] = r'"author"\s*:\s*"([^"]*)"'
_DUCKDB_NODE_PATH_EXTRACT_RE: Final[str] = r'"node_info"\s*:\s*\{[^}]*"path"\s*:\s*"([^"]*)"'
