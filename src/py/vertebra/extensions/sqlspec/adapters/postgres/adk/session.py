"""PostgreSQL ADK session and event stores."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.extensions.adk import StoredEvent, StoredSession
from sqlspec.extensions.adk.store import normalize_session_list_options

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    ReturningStatement,
    adk_settings,
    merge_scoped_state,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk._common import POSTGRES_ADK_EXTENSION_OPTIONS
from vertebra.extensions.sqlspec.adapters.postgres.core import (
    POSTGRES_JSON_FALLBACK,
    is_pg_table_missing,
    pg_ensure_utc,
    pg_index_name,
    pg_json_dumps,
    pg_json_loads,
    pg_row_value,
    pg_table_ref,
    postgres_storage_params_sql,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from datetime import datetime

    from sqlspec.extensions.adk import SessionOrderBy

    from vertebra.extensions.sqlspec.adapters.postgres.config import PostgresAsyncConfig, PostgresSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "PostgresAsyncADKStore",
    "PostgresSyncADKStore",
)


class _PostgresADKSessionSQLMixin:
    """Shared PostgreSQL DDL and parameterized SQL builders for sync/async ADK session stores."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = POSTGRES_ADK_EXTENSION_OPTIONS
    _session_not_found_template: ClassVar[str] = (
        "Session {session_id!r} not found during append_event_and_update_state."
    )

    if TYPE_CHECKING:
        _app_state_table: str
        _config: Any
        _events_table: str
        _json_deserializer: Any
        _json_serializer: Any
        _metadata_table: str
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _session_table: str
        _user_state_table: str

    def _build_sessions_ddl(self) -> str:
        return self._sessions_ddl(self._session_table, self._owner_id_column_ddl, adk_settings(self._config))

    def _build_events_ddl(self) -> str:
        return self._events_ddl(self._events_table, self._session_table, adk_settings(self._config))

    def _build_app_states_ddl(self) -> str:
        return self._app_states_ddl(self._app_state_table, adk_settings(self._config))

    def _build_user_states_ddl(self) -> str:
        return self._user_states_ddl(self._user_state_table, adk_settings(self._config))

    def _build_metadata_ddl(self) -> str:
        return self._metadata_ddl(self._metadata_table)

    def _drop_app_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {pg_table_ref(self._app_state_table)};"

    def _drop_user_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {pg_table_ref(self._user_state_table)};"

    def _drop_metadata_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {pg_table_ref(self._metadata_table)};"

    def _drop_tables_sql(self) -> list[str]:
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            f"DROP TABLE IF EXISTS {pg_table_ref(self._events_table)};",
            f"DROP TABLE IF EXISTS {pg_table_ref(self._session_table)};",
        ]

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> ReturningStatement:
        table_ref = pg_table_ref(self._session_table)
        state_json = pg_json_dumps(dict(state), serializer=self._json_serializer)
        if self._owner_id_column_name:
            owner_col = pg_table_ref(self._owner_id_column_name, "owner column")
            sql = (
                f"INSERT INTO {table_ref} (id, app_name, user_id, {owner_col}, state, create_time, update_time) "
                "VALUES ($1, $2, $3, $4, $5::jsonb, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) "
                "RETURNING id, app_name, user_id, state, create_time, update_time"
            )
            return ReturningStatement(sql=sql, params=(session_id, app_name, user_id, owner_id, state_json))
        sql = (
            f"INSERT INTO {table_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES ($1, $2, $3, $4::jsonb, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) "
            "RETURNING id, app_name, user_id, state, create_time, update_time"
        )
        return ReturningStatement(sql=sql, params=(session_id, app_name, user_id, state_json))

    def _get_session_sql_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[str, tuple[str, str, str]]:
        table_ref = pg_table_ref(self._session_table)
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {table_ref} "
            "WHERE app_name = $1 AND user_id = $2 AND id = $3"
        )
        return sql, (app_name, user_id, session_id)

    def _get_session_renew_plan(self, app_name: str, user_id: str, session_id: str, now: Any) -> ReturningStatement:
        table_ref = pg_table_ref(self._session_table)
        sql = (
            f"UPDATE {table_ref} SET update_time = CURRENT_TIMESTAMP "
            "WHERE app_name = $1 AND user_id = $2 AND id = $3 "
            "RETURNING id, app_name, user_id, state, create_time, update_time"
        )
        return ReturningStatement(sql=sql, params=(app_name, user_id, session_id))

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = pg_table_ref(self._session_table)
        state_json = pg_json_dumps(dict(state), serializer=self._json_serializer)
        sql = (
            f"UPDATE {table_ref} SET state = $1::jsonb, update_time = CURRENT_TIMESTAMP "
            "WHERE app_name = $2 AND user_id = $3 AND id = $4"
        )
        return sql, (state_json, app_name, user_id, session_id)

    def _list_sessions_sql_and_params(
        self,
        app_name: str,
        user_id: str | None,
        *,
        order_by: SessionOrderBy,
        descending: bool,
        limit: int | None,
        offset: int | None,
    ) -> tuple[str, list[Any]] | None:
        col, direction, norm_limit, norm_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if norm_limit == 0:
            return None
        table_ref = pg_table_ref(self._session_table)
        params: list[Any] = [app_name]
        where_sql = "app_name = $1"
        if user_id is not None:
            params.append(user_id)
            where_sql = f"{where_sql} AND user_id = ${len(params)}"
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {table_ref} "
            f"WHERE {where_sql} ORDER BY {col} {direction}, id {direction}"
        )
        if norm_limit is not None:
            params.append(norm_limit)
            sql += f" LIMIT ${len(params)}"
        if norm_offset > 0:
            params.append(norm_offset)
            sql += f" OFFSET ${len(params)}"
        return sql, params

    def _delete_session_sql(self) -> str:
        table_ref = pg_table_ref(self._session_table)
        return f"DELETE FROM {table_ref} WHERE app_name = $1 AND user_id = $2 AND id = $3"

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        events_ref = pg_table_ref(self._events_table)
        sessions_ref = pg_table_ref(self._session_table)
        event_json = pg_json_dumps(event_record["event_data"], serializer=self._json_serializer)
        sql = (
            f"INSERT INTO {events_ref} (id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT $1, $2::varchar(128), $3::varchar(128), $4::varchar(128), $5, $6, $7::jsonb "
            f"WHERE EXISTS (SELECT 1 FROM {sessions_ref} WHERE id = $4 AND app_name = $2 AND user_id = $3)"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record.get("invocation_id"),
            pg_ensure_utc(event_record["timestamp"]),
            event_json,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, tuple[Any, ...]]:
        events_ref = pg_table_ref(self._events_table)
        event_json = pg_json_dumps(event_record["event_data"], serializer=self._json_serializer)
        sql = (
            f"INSERT INTO {events_ref} (id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record.get("invocation_id"),
            pg_ensure_utc(event_record["timestamp"]),
            event_json,
        )
        return sql, params

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> ReturningStatement:
        table_ref = pg_table_ref(self._session_table)
        state_json = pg_json_dumps(dict(state), serializer=self._json_serializer)
        sql = (
            f"UPDATE {table_ref} SET state = $1::jsonb, update_time = CURRENT_TIMESTAMP "
            "WHERE app_name = $2 AND user_id = $3 AND id = $4 "
            "RETURNING id, app_name, user_id, state, create_time, update_time"
        )
        return ReturningStatement(sql=sql, params=(state_json, app_name, user_id, session_id))

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, list[Any]]:
        events_ref = pg_table_ref(self._events_table)
        sessions_ref = pg_table_ref(self._session_table)
        where_clauses = ["s.app_name = $1", "s.user_id = $2", "s.id = $3"]
        params: list[Any] = [app_name, user_id, session_id]
        if after_timestamp is not None:
            params.append(pg_ensure_utc(after_timestamp))
            where_clauses.append(f"e.timestamp > ${len(params)}")
        if limit is not None:
            params.append(limit)
            order_clause = f"ORDER BY e.timestamp DESC, e.id DESC LIMIT ${len(params)}"
        else:
            order_clause = "ORDER BY e.timestamp ASC, e.id ASC"
        sql = (
            "SELECT e.id, e.session_id, s.app_name, s.user_id, e.invocation_id, e.timestamp, e.event_data "
            f"FROM {events_ref} e "
            f"JOIN {sessions_ref} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE {' AND '.join(where_clauses)} {order_clause}"
        )
        return sql, params

    def _delete_before_sql_and_params(
        self,
        table_name: str,
        time_column: str,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = pg_table_ref(table_name)
        cutoff = pg_ensure_utc(before)
        if app_name is not None:
            return f"DELETE FROM {table_ref} WHERE {time_column} < $1 AND app_name = $2", (cutoff, app_name)
        return f"DELETE FROM {table_ref} WHERE {time_column} < $1", (cutoff,)

    def _select_state_sql(self, table_name: str, key_columns: tuple[str, ...]) -> str:
        table_ref = pg_table_ref(table_name)
        where_sql = " AND ".join(f"{col} = ${idx}" for idx, col in enumerate(key_columns, start=1))
        return f"SELECT state FROM {table_ref} WHERE {where_sql}"

    def _delta_state_sqls(self, table_name: str, key_columns: tuple[str, ...]) -> tuple[str, str, str]:
        table_ref = pg_table_ref(table_name)
        cols = ", ".join((*key_columns, "state", "update_time"))
        insert_placeholders = ", ".join(f"${idx}" for idx in range(1, len(key_columns) + 1))
        state_idx = len(key_columns) + 1
        conflict_cols = ", ".join(key_columns)
        ensure_sql = (
            f"INSERT INTO {table_ref} ({cols}) VALUES ({insert_placeholders}, ${state_idx}::jsonb, CURRENT_TIMESTAMP) "
            f"ON CONFLICT ({conflict_cols}) DO NOTHING"
        )
        select_where = " AND ".join(f"{col} = ${idx}" for idx, col in enumerate(key_columns, start=1))
        lock_sql = f"SELECT state FROM {table_ref} WHERE {select_where} FOR UPDATE"
        update_where = " AND ".join(f"{col} = ${idx}" for idx, col in enumerate(key_columns, start=2))
        update_sql = f"UPDATE {table_ref} SET state = $1::jsonb, update_time = CURRENT_TIMESTAMP WHERE {update_where}"
        return ensure_sql, lock_sql, update_sql

    def _upsert_app_state_sql_and_params(self, app_name: str, state: Mapping[str, Any]) -> tuple[str, tuple[Any, ...]]:
        table_ref = pg_table_ref(self._app_state_table)
        state_json = pg_json_dumps(dict(state), serializer=self._json_serializer)
        sql = (
            f"INSERT INTO {table_ref} (app_name, state, update_time) VALUES ($1, $2::jsonb, CURRENT_TIMESTAMP) "
            "ON CONFLICT (app_name) DO UPDATE SET state = EXCLUDED.state, update_time = CURRENT_TIMESTAMP"
        )
        return sql, (app_name, state_json)

    def _upsert_user_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = pg_table_ref(self._user_state_table)
        state_json = pg_json_dumps(dict(state), serializer=self._json_serializer)
        sql = (
            f"INSERT INTO {table_ref} (app_name, user_id, state, update_time) "
            "VALUES ($1, $2, $3::jsonb, CURRENT_TIMESTAMP) "
            "ON CONFLICT (app_name, user_id) DO UPDATE SET state = EXCLUDED.state, update_time = CURRENT_TIMESTAMP"
        )
        return sql, (app_name, user_id, state_json)

    def _get_metadata_sql(self) -> str:
        return f"SELECT value FROM {pg_table_ref(self._metadata_table)} WHERE key = $1"

    def _set_metadata_sql(self) -> str:
        table_ref = pg_table_ref(self._metadata_table)
        return (
            f"INSERT INTO {table_ref} (key, value) VALUES ($1, $2) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
        )

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_pg_table_missing(exc)

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        return self._row_to_stored_session(
            row,
            deserializer=self._json_deserializer,
            app_state=app_state,
            user_state=user_state,
            merge_scopes=merge_scopes,
        )

    def _decode_event_row(self, row: Any) -> StoredEvent:
        return self._row_to_stored_event(row, deserializer=self._json_deserializer)

    def _delete_session_sqls_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[tuple[str, tuple[str, str, str]]]:
        return ((self._delete_session_sql(), (app_name, user_id, session_id)),)

    def _get_metadata_sql_and_params(self, key: str) -> tuple[str, tuple[str]]:
        return self._get_metadata_sql(), (key,)

    def _get_app_state_sql_and_params(self, app_name: str) -> tuple[str, tuple[str]]:
        return self._select_state_sql(self._app_state_table, ("app_name",)), (app_name,)

    def _get_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, tuple[str, str]]:
        return self._select_state_sql(self._user_state_table, ("app_name", "user_id")), (app_name, user_id)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return self._decode_json_dict(raw, deserializer=self._json_deserializer)

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        return self._set_metadata_sql(), (key, value)

    def _delta_state_plan(self, table_name: str, key_columns: tuple[str, ...]) -> tuple[str, str, str, str]:
        ensure_sql, lock_sql, update_sql = self._delta_state_sqls(table_name, key_columns)
        return ensure_sql, lock_sql, update_sql, pg_json_dumps({}, serializer=self._json_serializer)

    def _merge_delta_state_row(self, row: Any, delta: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
        existing = (
            self._decode_json_dict(pg_row_value(row, "state", 0), deserializer=self._json_deserializer)
            if row is not None
            else {}
        )
        merged = dict(existing)
        merged.update(delta)
        return merged, pg_json_dumps(merged, serializer=self._json_serializer)

    @staticmethod
    def _decode_json_dict(raw: Any, *, deserializer: Any = None) -> dict[str, Any]:
        """Decode a JSONB column payload into a dictionary."""
        if raw is None:
            return {}
        decoded = pg_json_loads(raw, deserializer=deserializer)
        return dict(decoded) if isinstance(decoded, Mapping) else {}

    @staticmethod
    def _sessions_ddl(session_table: str, owner_id_ddl: str | None, adk_cfg: Mapping[str, Any]) -> str:
        """Build idempotent PostgreSQL DDL for the ADK sessions table."""
        table_ref = pg_table_ref(session_table)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        tuning = postgres_storage_params_sql(adk_cfg, default_fillfactor=80)
        idx_app_user = pg_index_name("idx", session_table, "app_user")
        idx_update = pg_index_name("idx", session_table, "update_time")
        idx_state = pg_index_name("idx", session_table, "state")
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id VARCHAR(128) PRIMARY KEY, "
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            f"{owner_col}"
            f"state {POSTGRES_JSON_FALLBACK} NOT NULL DEFAULT '{{}}'::jsonb, "
            "create_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP"
            f"){tuning};\n"
            f"CREATE INDEX IF NOT EXISTS {idx_app_user} ON {table_ref} (app_name, user_id);\n"
            f"CREATE INDEX IF NOT EXISTS {idx_update} ON {table_ref} (update_time DESC);\n"
            f"CREATE INDEX IF NOT EXISTS {idx_state} ON {table_ref} USING GIN (state) WHERE state != '{{}}'::jsonb;"
        )

    @staticmethod
    def _events_ddl(events_table: str, session_table: str, adk_cfg: Mapping[str, Any]) -> str:
        """Build idempotent PostgreSQL DDL for the ADK events table."""
        events_ref = pg_table_ref(events_table)
        sessions_ref = pg_table_ref(session_table)
        fk_name = pg_index_name("fk", events_table, "session")
        idx_session = pg_index_name("idx", events_table, "session")
        idx_timestamp = pg_index_name("idx", events_table, "app_timestamp")
        idx_gin = pg_index_name("idx", events_table, "event_data_gin")
        tuning = postgres_storage_params_sql(adk_cfg, default_fillfactor=80, include_autovacuum=True)
        generated_cols = ""
        if adk_cfg.get("enable_event_generated_columns", False):
            generated_cols = (
                ", author_gc VARCHAR(256) GENERATED ALWAYS AS (event_data->>'author') STORED, "
                "node_path_gc TEXT GENERATED ALWAYS AS (event_data->'node_info'->>'path') STORED"
            )
        covering = " INCLUDE (invocation_id)" if adk_cfg.get("enable_covering_indexes", False) else ""
        statements = [
            f"CREATE TABLE IF NOT EXISTS {events_ref} ("
            "id VARCHAR(128) PRIMARY KEY, "
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "session_id VARCHAR(128) NOT NULL, "
            "invocation_id VARCHAR(256), "
            "timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            f"event_data {POSTGRES_JSON_FALLBACK} NOT NULL"
            f"{generated_cols}, "
            f"CONSTRAINT {fk_name} FOREIGN KEY (session_id) REFERENCES {sessions_ref}(id) ON DELETE CASCADE"
            f"){tuning};",
            f"CREATE INDEX IF NOT EXISTS {idx_session} ON {events_ref} (session_id, timestamp ASC){covering};",
            f"CREATE INDEX IF NOT EXISTS {idx_timestamp} ON {events_ref} (app_name, timestamp ASC);",
            f"CREATE INDEX IF NOT EXISTS {idx_gin} ON {events_ref} USING GIN (event_data);",
        ]
        if adk_cfg.get("enable_event_generated_columns", False):
            idx_author = pg_index_name("idx", events_table, "author_gc")
            idx_node_path = pg_index_name("idx", events_table, "node_path_gc")
            statements.append(
                f"CREATE INDEX IF NOT EXISTS {idx_author} ON {events_ref} (session_id, author_gc, timestamp ASC);"
            )
            statements.append(
                f"CREATE INDEX IF NOT EXISTS {idx_node_path} ON {events_ref} (session_id, node_path_gc, timestamp ASC);"
            )
        return "\n".join(statements)

    @staticmethod
    def _app_states_ddl(app_state_table: str, adk_cfg: Mapping[str, Any]) -> str:
        """Build idempotent PostgreSQL DDL for the ADK app state table."""
        table_ref = pg_table_ref(app_state_table)
        tuning = postgres_storage_params_sql(adk_cfg, default_fillfactor=80)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name VARCHAR(128) PRIMARY KEY, "
            f"state {POSTGRES_JSON_FALLBACK} NOT NULL DEFAULT '{{}}'::jsonb, "
            "update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP"
            f"){tuning};"
        )

    @staticmethod
    def _user_states_ddl(user_state_table: str, adk_cfg: Mapping[str, Any]) -> str:
        """Build idempotent PostgreSQL DDL for the ADK user state table."""
        table_ref = pg_table_ref(user_state_table)
        tuning = postgres_storage_params_sql(adk_cfg, default_fillfactor=80)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            f"state {POSTGRES_JSON_FALLBACK} NOT NULL DEFAULT '{{}}'::jsonb, "
            "update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "PRIMARY KEY (app_name, user_id)"
            f"){tuning};"
        )

    @staticmethod
    def _metadata_ddl(metadata_table: str) -> str:
        """Build idempotent PostgreSQL DDL for the ADK internal metadata table."""
        table_ref = pg_table_ref(metadata_table)
        return f"CREATE TABLE IF NOT EXISTS {table_ref} (key VARCHAR(128) PRIMARY KEY, value VARCHAR(512) NOT NULL);"

    @staticmethod
    def _row_to_stored_session(
        row: Any,
        *,
        deserializer: Any = None,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        """Decode a PostgreSQL session row mapping into a ``StoredSession`` dictionary."""
        persisted_state = _PostgresADKSessionSQLMixin._decode_json_dict(
            pg_row_value(row, "state", 3), deserializer=deserializer
        )
        resolved_state = merge_scoped_state(persisted_state, app_state, user_state) if merge_scopes else persisted_state
        return StoredSession(
            id=str(pg_row_value(row, "id", 0)),
            app_name=str(pg_row_value(row, "app_name", 1)),
            user_id=str(pg_row_value(row, "user_id", 2)),
            state=resolved_state,
            create_time=pg_ensure_utc(pg_row_value(row, "create_time", 4)),
            update_time=pg_ensure_utc(pg_row_value(row, "update_time", 5)),
        )

    @staticmethod
    def _row_to_stored_event(row: Any, *, deserializer: Any = None) -> StoredEvent:
        """Decode a PostgreSQL event row mapping into a ``StoredEvent`` dictionary."""
        raw_json = pg_row_value(row, "event_data", 6)
        decoded = pg_json_loads(raw_json, deserializer=deserializer) if raw_json is not None else {}
        return StoredEvent(
            id=str(pg_row_value(row, "id", 0)),
            session_id=str(pg_row_value(row, "session_id", 1)),
            app_name=str(pg_row_value(row, "app_name", 2)),
            user_id=str(pg_row_value(row, "user_id", 3)),
            invocation_id=pg_row_value(row, "invocation_id", 4),
            timestamp=pg_ensure_utc(pg_row_value(row, "timestamp", 5)),
            event_data=decoded if isinstance(decoded, dict) else {},
        )


class PostgresSyncADKStore(_PostgresADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous PostgreSQL ADK session and event store backed by ``PostgresSyncConfig``."""

    __slots__ = ()

    def __init__(self, config: PostgresSyncConfig, *, read_config: PostgresSyncConfig | None = None) -> None:
        """Initialize the synchronous PostgreSQL ADK session store."""
        super().__init__(config, read_config=read_config)

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_with_driver(driver, self._app_state_table, ("app_name",), (app_name,), delta)

    def _merge_user_state_delta_sync(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_with_driver(
            driver, self._user_state_table, ("app_name", "user_id"), (app_name, user_id), delta
        )

    def _apply_state_delta_with_driver(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        delta: Mapping[str, Any],
    ) -> dict[str, Any]:
        ensure_sql, lock_sql, update_sql, empty_json = self._delta_state_plan(table_name, key_columns)
        driver.execute(ensure_sql, *key_values, empty_json)
        row = driver.select_one_or_none(lock_sql, *key_values)
        merged, merged_json = self._merge_delta_state_row(row, delta)
        driver.execute(update_sql, merged_json, *key_values)
        return merged


class PostgresAsyncADKStore(_PostgresADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous PostgreSQL ADK session and event store backed by ``PostgresAsyncConfig``."""

    __slots__ = ()

    def __init__(self, config: PostgresAsyncConfig, *, read_config: PostgresAsyncConfig | None = None) -> None:
        """Initialize the asynchronous PostgreSQL ADK session store."""
        super().__init__(config, read_config=read_config)

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_with_driver(
            driver, self._app_state_table, ("app_name",), (app_name,), delta
        )

    async def _merge_user_state_delta_async(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_with_driver(
            driver, self._user_state_table, ("app_name", "user_id"), (app_name, user_id), delta
        )

    async def _apply_state_delta_with_driver(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        delta: Mapping[str, Any],
    ) -> dict[str, Any]:
        ensure_sql, lock_sql, update_sql, empty_json = self._delta_state_plan(table_name, key_columns)
        await driver.execute(ensure_sql, *key_values, empty_json)
        row = await driver.select_one_or_none(lock_sql, *key_values)
        merged, merged_json = self._merge_delta_state_row(row, delta)
        await driver.execute(update_sql, merged_json, *key_values)
        return merged
