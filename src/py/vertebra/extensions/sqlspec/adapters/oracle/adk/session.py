"""Oracle ADK session and event stores."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlspec.exceptions import SerializationConflictError
from sqlspec.extensions.adk import StoredEvent, StoredSession
from sqlspec.extensions.adk.store import adk_primary_read_scope, normalize_session_list_options

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteStatement,
    WriteThenSelectStatements,
    adk_settings,
    merge_scoped_state,
    resolve_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk._common import (
    ORACLE_ADK_EXTENSION_OPTIONS,
    detect_storage_mode_async,
    detect_storage_mode_sync,
    oracle_adk_table_features,
    plsql_ignore_exists,
    plsql_ignore_missing,
)
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    is_oracle_table_missing,
    is_oracle_unique_violation,
    oracle_ensure_utc,
    oracle_index_name,
    oracle_json_column_ddl,
    oracle_json_dumps,
    oracle_json_loads,
    oracle_row_value,
    oracle_table_ref,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.extensions.adk import SessionOrderBy

    from vertebra.extensions.sqlspec.adapters.oracle.config import OracleAsyncConfig, OracleSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "OracleAsyncADKStore",
    "OracleSyncADKStore",
)


class _OracleADKSessionSQLMixin:
    """Shared Oracle DDL and named-bind SQL builders for sync/async ADK session stores."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = ORACLE_ADK_EXTENSION_OPTIONS
    _unpack_params: ClassVar[bool] = False
    _session_not_found_template: ClassVar[str] = (
        "Session {session_id!r} not found during append_event_and_update_state."
    )

    if TYPE_CHECKING:
        _app_state_table: str
        _config: Any
        _events_table: str
        _json_deserializer: Any
        _json_serializer: Any
        _json_storage_override: str | None
        _metadata_table: str
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _session_table: str
        _user_state_table: str

    def _init_common(self: Any, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_json_codecs(config)
        self._json_storage_override = adk_settings(config).get("json_storage")

    def _create_tables_ddls(self, storage_mode: str) -> tuple[str, ...]:
        return (
            self._build_sessions_ddl(storage_mode),
            self._build_events_ddl(storage_mode),
            self._build_app_states_ddl(storage_mode),
            self._build_user_states_ddl(storage_mode),
            self._build_metadata_ddl(),
        )

    def _build_sessions_ddl(self, storage_mode: str) -> str:
        return self._sessions_ddl(
            self._session_table, self._owner_id_column_ddl, storage_mode, adk_settings(self._config)
        )

    def _build_events_ddl(self, storage_mode: str) -> str:
        return self._events_ddl(self._events_table, self._session_table, storage_mode, adk_settings(self._config))

    def _build_app_states_ddl(self, storage_mode: str) -> str:
        return self._app_states_ddl(self._app_state_table, storage_mode, adk_settings(self._config))

    def _build_user_states_ddl(self, storage_mode: str) -> str:
        return self._user_states_ddl(self._user_state_table, storage_mode, adk_settings(self._config))

    def _build_metadata_ddl(self) -> str:
        return self._metadata_ddl(self._metadata_table)

    def _drop_app_states_table_sql(self) -> str:
        return plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(self._app_state_table)}")

    def _drop_user_states_table_sql(self) -> str:
        return plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(self._user_state_table)}")

    def _drop_metadata_table_sql(self) -> str:
        return plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(self._metadata_table)}")

    def _drop_tables_sql(self) -> list[str]:
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(self._events_table)}"),
            plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(self._session_table)}"),
        ]

    def _create_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
    ) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._session_table)
        state_json = oracle_json_dumps(dict(state), serializer=self._json_serializer)
        if self._owner_id_column_name:
            owner_col = oracle_table_ref(self._owner_id_column_name, "owner column")
            sql = (
                f"INSERT INTO {table_ref} (id, app_name, user_id, {owner_col}, state, create_time, update_time) "
                "VALUES (:id, :app_name, :user_id, :owner_id, :state, SYSTIMESTAMP, SYSTIMESTAMP)"
            )
            params: dict[str, Any] = {
                "id": session_id,
                "app_name": app_name,
                "user_id": user_id,
                "owner_id": owner_id,
                "state": state_json,
            }
            return sql, params
        sql = (
            f"INSERT INTO {table_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (:id, :app_name, :user_id, :state, SYSTIMESTAMP, SYSTIMESTAMP)"
        )
        return sql, {"id": session_id, "app_name": app_name, "user_id": user_id, "state": state_json}

    def _touch_session_sql(self) -> str:
        table_ref = oracle_table_ref(self._session_table)
        return (
            f"UPDATE {table_ref} SET update_time = SYSTIMESTAMP "
            "WHERE app_name = :app_name AND user_id = :user_id AND id = :id"
        )

    def _get_session_sql(self) -> str:
        table_ref = oracle_table_ref(self._session_table)
        return (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {table_ref} "
            "WHERE app_name = :app_name AND user_id = :user_id AND id = :id"
        )

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
    ) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._session_table)
        state_json = oracle_json_dumps(dict(state), serializer=self._json_serializer)
        sql = (
            f"UPDATE {table_ref} SET state = :state, update_time = SYSTIMESTAMP "
            "WHERE app_name = :app_name AND user_id = :user_id AND id = :id"
        )
        return sql, {"state": state_json, "app_name": app_name, "user_id": user_id, "id": session_id}

    def _list_sessions_sql_and_params(
        self,
        app_name: str,
        user_id: str | None,
        *,
        order_by: SessionOrderBy,
        descending: bool,
        limit: int | None,
        offset: int | None,
    ) -> tuple[str, dict[str, Any]] | None:
        col, direction, norm_limit, norm_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if norm_limit == 0:
            return None
        table_ref = oracle_table_ref(self._session_table)
        params: dict[str, Any] = {"app_name": app_name}
        where_sql = "app_name = :app_name"
        if user_id is not None:
            where_sql += " AND user_id = :user_id"
            params["user_id"] = user_id
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {table_ref} "
            f"WHERE {where_sql} ORDER BY {col} {direction}, id {direction}"
        )
        if norm_offset > 0:
            params["offset_val"] = norm_offset
            sql += " OFFSET :offset_val ROWS"
        if norm_limit is not None:
            params["limit_val"] = norm_limit
            sql += " FETCH NEXT :limit_val ROWS ONLY"
        return sql, params

    def _delete_session_sql(self) -> str:
        table_ref = oracle_table_ref(self._session_table)
        return f"DELETE FROM {table_ref} WHERE app_name = :app_name AND user_id = :user_id AND id = :id"

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, dict[str, Any]]:
        events_ref = oracle_table_ref(self._events_table)
        event_json = oracle_json_dumps(event_record["event_data"], serializer=self._json_serializer)
        sql = (
            f"INSERT INTO {events_ref} (id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (:id, :app_name, :user_id, :session_id, :invocation_id, :ts, :event_data)"
        )
        params: dict[str, Any] = {
            "id": event_record["id"],
            "app_name": event_record["app_name"],
            "user_id": event_record["user_id"],
            "session_id": event_record["session_id"],
            "invocation_id": event_record.get("invocation_id"),
            "ts": oracle_ensure_utc(event_record["timestamp"]),
            "event_data": event_json,
        }
        return sql, params

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, dict[str, Any]]:
        events_ref = oracle_table_ref(self._events_table)
        sessions_ref = oracle_table_ref(self._session_table)
        where_clauses = ["s.app_name = :app_name", "s.user_id = :user_id", "s.id = :session_id"]
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id, "session_id": session_id}
        if after_timestamp is not None:
            params["after_ts"] = oracle_ensure_utc(after_timestamp)
            where_clauses.append("e.timestamp > :after_ts")
        if limit is not None:
            params["limit_val"] = limit
            order_clause = "ORDER BY e.timestamp DESC, e.id DESC FETCH NEXT :limit_val ROWS ONLY"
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
    ) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(table_name)
        cutoff = oracle_ensure_utc(before)
        if app_name is not None:
            return (
                f"DELETE FROM {table_ref} WHERE {time_column} < :cutoff AND app_name = :app_name",
                {"cutoff": cutoff, "app_name": app_name},
            )
        return f"DELETE FROM {table_ref} WHERE {time_column} < :cutoff", {"cutoff": cutoff}

    def _select_state_sql(self, table_name: str, key_columns: tuple[str, ...]) -> str:
        table_ref = oracle_table_ref(table_name)
        where_sql = " AND ".join(f"{col} = :{col}" for col in key_columns)
        return f"SELECT state FROM {table_ref} WHERE {where_sql}"

    def _delta_state_sqls(self, table_name: str, key_columns: tuple[str, ...]) -> tuple[str, str, str]:
        table_ref = oracle_table_ref(table_name)
        where_sql = " AND ".join(f"{col} = :{col}" for col in key_columns)
        select_for_update_sql = f"SELECT state FROM {table_ref} WHERE {where_sql} FOR UPDATE"
        cols = ", ".join((*key_columns, "state", "update_time"))
        binds = ", ".join(f":{col}" for col in key_columns)
        insert_sql = f"INSERT INTO {table_ref} ({cols}) VALUES ({binds}, :state, SYSTIMESTAMP)"
        update_sql = f"UPDATE {table_ref} SET state = :state, update_time = SYSTIMESTAMP WHERE {where_sql}"
        return select_for_update_sql, insert_sql, update_sql

    def _upsert_app_state_sql_and_params(self, app_name: str, state: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._app_state_table)
        state_json = oracle_json_dumps(dict(state), serializer=self._json_serializer)
        sql = (
            f"MERGE INTO {table_ref} target USING (SELECT :app_name AS app_name, :state AS state FROM DUAL) src "
            "ON (target.app_name = src.app_name) "
            "WHEN MATCHED THEN UPDATE SET target.state = src.state, target.update_time = SYSTIMESTAMP "
            "WHEN NOT MATCHED THEN INSERT (app_name, state, update_time) VALUES (src.app_name, src.state, SYSTIMESTAMP)"
        )
        return sql, {"app_name": app_name, "state": state_json}

    def _upsert_user_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
    ) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._user_state_table)
        state_json = oracle_json_dumps(dict(state), serializer=self._json_serializer)
        sql = (
            f"MERGE INTO {table_ref} target "
            "USING (SELECT :app_name AS app_name, :user_id AS user_id, :state AS state FROM DUAL) src "
            "ON (target.app_name = src.app_name AND target.user_id = src.user_id) "
            "WHEN MATCHED THEN UPDATE SET target.state = src.state, target.update_time = SYSTIMESTAMP "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, state, update_time) "
            "VALUES (src.app_name, src.user_id, src.state, SYSTIMESTAMP)"
        )
        return sql, {"app_name": app_name, "user_id": user_id, "state": state_json}

    def _get_metadata_sql(self) -> str:
        return f"SELECT value FROM {oracle_table_ref(self._metadata_table)} WHERE key = :key"

    def _set_metadata_sql(self) -> str:
        table_ref = oracle_table_ref(self._metadata_table)
        return (
            f"MERGE INTO {table_ref} target USING (SELECT :key AS key, :value AS value FROM DUAL) src "
            "ON (target.key = src.key) "
            "WHEN MATCHED THEN UPDATE SET target.value = src.value, target.update_time = SYSTIMESTAMP "
            "WHEN NOT MATCHED THEN INSERT (key, value, update_time) VALUES (src.key, src.value, SYSTIMESTAMP)"
        )

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_oracle_table_missing(exc)

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return oracle_row_value(row, name, index)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return self._decode_json_dict(raw, deserializer=self._json_deserializer)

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

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteStatement:
        sql, params = self._create_session_sql_and_params(session_id, app_name, user_id, state, owner_id)
        return WriteStatement(sql=sql, params=params)

    def _get_session_sql_and_params(self, app_name: str, user_id: str, session_id: str) -> tuple[str, dict[str, Any]]:
        return self._get_session_sql(), {"app_name": app_name, "user_id": user_id, "id": session_id}

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        params = {"app_name": app_name, "user_id": user_id, "id": session_id}
        return WriteThenSelectStatements(
            write_sql=self._touch_session_sql(),
            write_params=params,
            select_sql=self._get_session_sql(),
            select_params=params,
        )

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> WriteThenSelectStatements:
        update_sql, update_params = self._update_session_state_sql_and_params(app_name, user_id, session_id, state)
        return WriteThenSelectStatements(
            write_sql=update_sql,
            write_params=update_params,
            select_sql=self._get_session_sql(),
            select_params={"app_name": app_name, "user_id": user_id, "id": session_id},
        )

    def _get_app_state_sql_and_params(self, app_name: str) -> tuple[str, dict[str, Any]]:
        return self._select_state_sql(self._app_state_table, ("app_name",)), {"app_name": app_name}

    def _get_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, dict[str, Any]]:
        return self._select_state_sql(self._user_state_table, ("app_name", "user_id")), {
            "app_name": app_name,
            "user_id": user_id,
        }

    def _delete_session_sqls_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[tuple[str, dict[str, Any]]]:
        return ((self._delete_session_sql(), {"app_name": app_name, "user_id": user_id, "id": session_id}),)

    def _get_metadata_sql_and_params(self, key: str) -> tuple[str, dict[str, Any]]:
        return self._get_metadata_sql(), {"key": key}

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, dict[str, Any]]:
        return self._set_metadata_sql(), {"key": key, "value": value}

    def _prepare_merged_state_params(
        self,
        row: Any | None,
        key_params: dict[str, Any],
        delta: Mapping[str, Any],
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        if row is None:
            merged = dict(delta)
        else:
            existing = self._decode_json_dict(oracle_row_value(row, "state", 0), deserializer=self._json_deserializer)
            merged = {**existing, **delta}
        merged_json = oracle_json_dumps(merged, serializer=self._json_serializer)
        return merged, {**key_params, "state": merged_json}

    @staticmethod
    def _decode_json_dict(raw: Any, *, deserializer: Any = None) -> dict[str, Any]:
        """Decode an Oracle JSON, BLOB, or LOB payload into a dictionary."""
        if raw is None:
            return {}
        read_fn = getattr(raw, "read", None)
        if callable(read_fn):
            raw = read_fn()
        decoded = oracle_json_loads(raw, deserializer=deserializer)
        return dict(decoded) if isinstance(decoded, Mapping) else {}

    @staticmethod
    def _sessions_ddl(
        session_table: str, owner_id_ddl: str | None, storage_mode: str, adk_cfg: Mapping[str, Any]
    ) -> str:
        """Build PL/SQL idempotent DDL for Oracle ADK sessions table."""
        table_ref = oracle_table_ref(session_table)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        state_col = oracle_json_column_ddl("state", storage_mode, not_null=True)
        features = oracle_adk_table_features(adk_cfg, "session")
        idx_app = oracle_index_name("idx", session_table, "app_usr")
        idx_upd = oracle_index_name("idx", session_table, "upd")
        return "\n".join(
            [
                plsql_ignore_exists(
                    f"CREATE TABLE {table_ref} ("
                    "id VARCHAR2(128) PRIMARY KEY, "
                    "app_name VARCHAR2(128) NOT NULL, "
                    "user_id VARCHAR2(128) NOT NULL, "
                    f"{owner_col}"
                    f"{state_col}, "
                    "create_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL, "
                    "update_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL"
                    f"){features}"
                ),
                plsql_ignore_exists(f"CREATE INDEX {idx_app} ON {table_ref} (app_name, user_id)"),
                plsql_ignore_exists(f"CREATE INDEX {idx_upd} ON {table_ref} (update_time DESC)"),
            ]
        )

    @staticmethod
    def _events_ddl(events_table: str, session_table: str, storage_mode: str, adk_cfg: Mapping[str, Any]) -> str:
        """Build PL/SQL idempotent DDL for Oracle ADK events table."""
        events_ref = oracle_table_ref(events_table)
        sessions_ref = oracle_table_ref(session_table)
        event_col = oracle_json_column_ddl("event_data", storage_mode, not_null=True)
        fk_name = oracle_index_name("fk", events_table, "sess")
        idx_sess = oracle_index_name("idx", events_table, "sess")
        idx_inv = oracle_index_name("idx", events_table, "inv")
        idx_ts = oracle_index_name("idx", events_table, "ts")
        features = oracle_adk_table_features(adk_cfg, "events")
        return "\n".join(
            [
                plsql_ignore_exists(
                    f"CREATE TABLE {events_ref} ("
                    "id VARCHAR2(128) PRIMARY KEY, "
                    "app_name VARCHAR2(128) NOT NULL, "
                    "user_id VARCHAR2(128) NOT NULL, "
                    "session_id VARCHAR2(128) NOT NULL, "
                    "invocation_id VARCHAR2(256), "
                    "timestamp TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL, "
                    f"{event_col}, "
                    f"CONSTRAINT {fk_name} FOREIGN KEY (session_id) REFERENCES {sessions_ref}(id) ON DELETE CASCADE"
                    f"){features}"
                ),
                plsql_ignore_exists(f"CREATE INDEX {idx_sess} ON {events_ref} (session_id, timestamp ASC)"),
                plsql_ignore_exists(f"CREATE INDEX {idx_inv} ON {events_ref} (invocation_id)"),
                plsql_ignore_exists(f"CREATE INDEX {idx_ts} ON {events_ref} (app_name, timestamp ASC)"),
            ]
        )

    @staticmethod
    def _app_states_ddl(app_state_table: str, storage_mode: str, adk_cfg: Mapping[str, Any]) -> str:
        """Build PL/SQL idempotent DDL for Oracle app states table."""
        table_ref = oracle_table_ref(app_state_table)
        state_col = oracle_json_column_ddl("state", storage_mode, not_null=True)
        features = oracle_adk_table_features(adk_cfg, "app_state")
        return plsql_ignore_exists(
            f"CREATE TABLE {table_ref} ("
            "app_name VARCHAR2(128) PRIMARY KEY, "
            f"{state_col}, "
            "update_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL"
            f"){features}"
        )

    @staticmethod
    def _user_states_ddl(user_state_table: str, storage_mode: str, adk_cfg: Mapping[str, Any]) -> str:
        """Build PL/SQL idempotent DDL for Oracle user states table."""
        table_ref = oracle_table_ref(user_state_table)
        state_col = oracle_json_column_ddl("state", storage_mode, not_null=True)
        features = oracle_adk_table_features(adk_cfg, "user_state")
        return plsql_ignore_exists(
            f"CREATE TABLE {table_ref} ("
            "app_name VARCHAR2(128) NOT NULL, "
            "user_id VARCHAR2(128) NOT NULL, "
            f"{state_col}, "
            "update_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL, "
            "PRIMARY KEY (app_name, user_id)"
            f"){features}"
        )

    @staticmethod
    def _metadata_ddl(metadata_table: str) -> str:
        """Build PL/SQL idempotent DDL for Oracle ADK metadata table."""
        table_ref = oracle_table_ref(metadata_table)
        return plsql_ignore_exists(
            f"CREATE TABLE {table_ref} ("
            "key VARCHAR2(255) PRIMARY KEY, "
            "value CLOB NOT NULL, "
            "update_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL"
            ")"
        )

    @staticmethod
    def _row_to_stored_session(
        row: Any,
        *,
        deserializer: Any = None,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        """Decode an Oracle session row into a ``StoredSession`` dictionary."""
        persisted_state = _OracleADKSessionSQLMixin._decode_json_dict(
            oracle_row_value(row, "state", 3), deserializer=deserializer
        )
        resolved_state = merge_scoped_state(persisted_state, app_state, user_state) if merge_scopes else persisted_state
        return StoredSession(
            id=str(oracle_row_value(row, "id", 0)),
            app_name=str(oracle_row_value(row, "app_name", 1)),
            user_id=str(oracle_row_value(row, "user_id", 2)),
            state=resolved_state,
            create_time=oracle_ensure_utc(oracle_row_value(row, "create_time", 4)),
            update_time=oracle_ensure_utc(oracle_row_value(row, "update_time", 5)),
        )

    @staticmethod
    def _row_to_stored_event(row: Any, *, deserializer: Any = None) -> StoredEvent:
        """Decode an Oracle event row into a ``StoredEvent`` dictionary."""
        raw_data = oracle_row_value(row, "event_data", 6)
        read_fn = getattr(raw_data, "read", None)
        if callable(read_fn):
            raw_data = read_fn()
        decoded = oracle_json_loads(raw_data, deserializer=deserializer) if raw_data is not None else {}
        return StoredEvent(
            id=str(oracle_row_value(row, "id", 0)),
            session_id=str(oracle_row_value(row, "session_id", 1)),
            app_name=str(oracle_row_value(row, "app_name", 2)),
            user_id=str(oracle_row_value(row, "user_id", 3)),
            invocation_id=oracle_row_value(row, "invocation_id", 4),
            timestamp=oracle_ensure_utc(oracle_row_value(row, "timestamp", 5)),
            event_data=decoded if isinstance(decoded, dict) else {},
        )


class OracleSyncADKStore(_OracleADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous Oracle ADK session and event store using ``MERGE INTO`` and PL/SQL guards."""

    __slots__ = ("_json_storage_override",)

    def __init__(self, config: OracleSyncConfig, *, read_config: OracleSyncConfig | None = None) -> None:
        """Initialize the synchronous Oracle ADK session store."""
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create ADK session, event, app state, user state, and metadata tables idempotently."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        mode = self._storage_mode()
        with self._config.provide_session() as driver:
            for ddl in self._create_tables_ddls(mode):
                driver.execute_script(ddl)
            driver.commit()

    def _storage_mode(self) -> str:
        return detect_storage_mode_sync(self._config, self._json_storage_override)

    def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl(self._storage_mode())

    def _events_table_ddl(self) -> str:
        return self._build_events_ddl(self._storage_mode())

    def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl(self._storage_mode())

    def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl(self._storage_mode())

    def _provide_state_read_session_sync(self) -> AbstractContextManager[Any]:
        return self._provide_replica_session(primary=False)

    def _reload_created_session_sync(self, app_name: str, user_id: str, session_id: str) -> StoredSession | None:
        with adk_primary_read_scope():
            return self.get_session(app_name, user_id, session_id)

    def _insert_event_with_driver_sync(self, driver: Any, event_record: StoredEvent) -> None:
        sql, params = self._insert_event_sql_and_params(event_record)
        try:
            driver.execute(sql, params)
        except Exception as exc:
            if is_oracle_unique_violation(exc):
                return
            raise

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_with_driver(
            driver, self._app_state_table, ("app_name",), {"app_name": app_name}, delta
        )

    def _merge_user_state_delta_sync(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_with_driver(
            driver,
            self._user_state_table,
            ("app_name", "user_id"),
            {"app_name": app_name, "user_id": user_id},
            delta,
        )

    def _apply_state_delta_with_driver(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_params: dict[str, Any],
        delta: Mapping[str, Any],
    ) -> dict[str, Any]:
        select_for_update_sql, insert_sql, update_sql = self._delta_state_sqls(table_name, key_columns)
        for _ in range(_MAX_STATE_MERGE_ATTEMPTS):
            row = driver.select_one_or_none(select_for_update_sql, key_params)
            merged, write_params = self._prepare_merged_state_params(row, key_params, delta)
            if row is None:
                try:
                    driver.execute(insert_sql, write_params)
                except Exception as exc:
                    if is_oracle_unique_violation(exc):
                        continue
                    raise
                return merged
            driver.execute(update_sql, write_params)
            return merged
        msg = f"Failed to lock and merge Oracle scoped state after {_MAX_STATE_MERGE_ATTEMPTS} attempts."
        raise SerializationConflictError(msg)


class OracleAsyncADKStore(_OracleADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous Oracle ADK session and event store using ``MERGE INTO`` and PL/SQL guards."""

    __slots__ = ("_json_storage_override",)

    def __init__(self, config: OracleAsyncConfig, *, read_config: OracleAsyncConfig | None = None) -> None:
        """Initialize the asynchronous Oracle ADK session store."""
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        """Asynchronously create Oracle ADK tables with detected storage type."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        mode = await self._storage_mode()
        async with self._config.provide_session() as driver:
            for ddl in self._create_tables_ddls(mode):
                await driver.execute_script(ddl)
            await driver.commit()

    async def _storage_mode(self) -> str:
        return await detect_storage_mode_async(self._config, self._json_storage_override)

    async def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl(await self._storage_mode())

    async def _events_table_ddl(self) -> str:
        return self._build_events_ddl(await self._storage_mode())

    async def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl(await self._storage_mode())

    async def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl(await self._storage_mode())

    def _provide_state_read_session_async(self) -> AbstractAsyncContextManager[Any]:
        return self._provide_replica_session(primary=False)

    async def _reload_created_session_async(self, app_name: str, user_id: str, session_id: str) -> StoredSession | None:
        with adk_primary_read_scope():
            return await self.get_session(app_name, user_id, session_id)

    async def _insert_event_with_driver_async(self, driver: Any, event_record: StoredEvent) -> None:
        sql, params = self._insert_event_sql_and_params(event_record)
        try:
            await driver.execute(sql, params)
        except Exception as exc:
            if is_oracle_unique_violation(exc):
                return
            raise

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_with_driver(
            driver, self._app_state_table, ("app_name",), {"app_name": app_name}, delta
        )

    async def _merge_user_state_delta_async(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_with_driver(
            driver,
            self._user_state_table,
            ("app_name", "user_id"),
            {"app_name": app_name, "user_id": user_id},
            delta,
        )

    async def _apply_state_delta_with_driver(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_params: dict[str, Any],
        delta: Mapping[str, Any],
    ) -> dict[str, Any]:
        select_for_update_sql, insert_sql, update_sql = self._delta_state_sqls(table_name, key_columns)
        for _ in range(_MAX_STATE_MERGE_ATTEMPTS):
            row = await driver.select_one_or_none(select_for_update_sql, key_params)
            merged, write_params = self._prepare_merged_state_params(row, key_params, delta)
            if row is None:
                try:
                    await driver.execute(insert_sql, write_params)
                except Exception as exc:
                    if is_oracle_unique_violation(exc):
                        continue
                    raise
                return merged
            await driver.execute(update_sql, write_params)
            return merged
        msg = f"Failed to lock and merge Oracle scoped state after {_MAX_STATE_MERGE_ATTEMPTS} attempts."
        raise SerializationConflictError(msg)


_MAX_STATE_MERGE_ATTEMPTS: Final[int] = 8
