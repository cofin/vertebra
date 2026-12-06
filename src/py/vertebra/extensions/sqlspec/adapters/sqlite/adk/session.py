"""SQLite ADK session and event stores."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.extensions.adk import (
    StoredEvent,
    StoredSession,
    normalize_session_list_options,
)
from sqlspec.utils.serializers import from_json, to_json

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    ReturningStatement,
    WriteStatement,
    WriteThenSelectStatements,
    explicit_write_tx_async,
    explicit_write_tx_sync,
    merge_scoped_state,
)
from vertebra.extensions.sqlspec.adapters.sqlite.adk._common import (
    SQLITE_ADK_EXTENSION_OPTIONS,
    _SQLiteADKCommonMixin,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    JULIAN_EPOCH,
    datetime_to_julian,
    julian_to_datetime,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.extensions.adk import SessionOrderBy
    from sqlspec.extensions.adk.converters import merge_scoped_state

    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SQLiteAsyncADKStore",
    "SQLiteSyncADKStore",
)


class _SQLiteADKSessionSQLMixin(_SQLiteADKCommonMixin):
    """Shared SQLite DDL and query builders for synchronous and asynchronous ADK session stores."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = SQLITE_ADK_EXTENSION_OPTIONS

    if TYPE_CHECKING:
        _app_state_table: str
        _events_table: str
        _metadata_table: str
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _session_table: str
        _user_state_table: str

        def _commit_sync(self, driver: Any) -> None: ...

        async def _commit_async(self, driver: Any) -> None: ...

    def _session_index_statements(self) -> list[str]:
        return [
            f"CREATE INDEX IF NOT EXISTS idx_{self._session_table}_app_user ON {self._session_table}(app_name, user_id)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._session_table}_update_time ON {self._session_table}(update_time DESC)",
        ]

    def _event_index_statements(self) -> list[str]:
        return [
            f"CREATE INDEX IF NOT EXISTS idx_{self._events_table}_session ON {self._events_table}(app_name, user_id, session_id, timestamp ASC)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._events_table}_invocation ON {self._events_table}(invocation_id)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._events_table}_timestamp ON {self._events_table}(timestamp ASC)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._events_table}_app_timestamp ON {self._events_table}(app_name, timestamp ASC)",
        ]

    def _companion_index_statements(self) -> list[str]:
        return [*self._session_index_statements(), *self._event_index_statements()]

    def _build_sessions_ddl(self) -> str:
        owner_line = f",\n    {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        index_lines = ";\n".join(self._session_index_statements())
        return (
            f"CREATE TABLE IF NOT EXISTS {self._session_table} (\n"
            f"    id TEXT PRIMARY KEY,\n"
            f"    app_name TEXT NOT NULL,\n"
            f"    user_id TEXT NOT NULL{owner_line},\n"
            f"    state TEXT NOT NULL DEFAULT '{{}}',\n"
            f"    create_time REAL NOT NULL,\n"
            f"    update_time REAL NOT NULL\n"
            f");\n"
            f"{index_lines};"
        )

    def _build_events_ddl(self) -> str:
        index_lines = ";\n".join(self._event_index_statements())
        return (
            f"CREATE TABLE IF NOT EXISTS {self._events_table} (\n"
            f"    id TEXT PRIMARY KEY,\n"
            f"    app_name TEXT NOT NULL,\n"
            f"    user_id TEXT NOT NULL,\n"
            f"    session_id TEXT NOT NULL,\n"
            f"    invocation_id TEXT,\n"
            f"    timestamp REAL NOT NULL,\n"
            f"    event_data TEXT NOT NULL,\n"
            f"    FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE\n"
            f");\n"
            f"{index_lines};"
        )

    def _build_app_states_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._app_state_table} (\n"
            f"    app_name TEXT PRIMARY KEY,\n"
            f"    state TEXT NOT NULL DEFAULT '{{}}',\n"
            f"    update_time REAL NOT NULL\n"
            f");"
        )

    def _build_user_states_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._user_state_table} (\n"
            f"    app_name TEXT NOT NULL,\n"
            f"    user_id TEXT NOT NULL,\n"
            f"    state TEXT NOT NULL DEFAULT '{{}}',\n"
            f"    update_time REAL NOT NULL,\n"
            f"    PRIMARY KEY (app_name, user_id)\n"
            f");"
        )

    def _build_metadata_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._metadata_table} (\n"
            f"    key TEXT PRIMARY KEY,\n"
            f"    value TEXT NOT NULL\n"
            f");"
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

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteStatement:
        state_json = to_json(dict(state))
        if self._owner_id_column_name:
            sql = (
                f"INSERT INTO {self._session_table} "
                f"(id, app_name, user_id, {self._owner_id_column_name}, state, create_time, update_time) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)"
            )
            return WriteStatement(sql=sql, params=(session_id, app_name, user_id, owner_id, state_json, now, now))
        sql = (
            f"INSERT INTO {self._session_table} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )
        return WriteStatement(sql=sql, params=(session_id, app_name, user_id, state_json, now, now))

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
        merged_state = merge_scoped_state(dict(state), app_state, user_state)
        return StoredSession(
            id=session_id,
            app_name=app_name,
            user_id=user_id,
            state=merged_state,
            create_time=stored_time,
            update_time=stored_time,
        )

    def _select_state_sql(self, table_name: str, key_columns: tuple[str, ...]) -> str:
        where_clause = " AND ".join(f"{col} = ?" for col in key_columns)
        return f"SELECT state FROM {table_name} WHERE {where_clause}"

    def _upsert_state_delta_sql(self, table_name: str, key_columns: tuple[str, ...]) -> str:
        cols = ", ".join((*key_columns, "state", "update_time"))
        placeholders = ", ".join("?" for _ in range(len(key_columns) + 2))
        conflict_cols = ", ".join(key_columns)
        return (
            f"INSERT INTO {table_name} ({cols}) VALUES ({placeholders}) "
            f"ON CONFLICT({conflict_cols}) DO UPDATE SET state = excluded.state, update_time = excluded.update_time"
        )

    def _get_session_select_sql(self) -> str:
        return (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {self._session_table} "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        )

    def _get_session_touch_sql(self) -> str:
        return f"UPDATE {self._session_table} SET update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?"

    def _get_session_sql_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[str, tuple[str, str, str]]:
        return self._get_session_select_sql(), (app_name, user_id, session_id)

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        return WriteThenSelectStatements(
            write_sql=self._get_session_touch_sql(),
            write_params=(now, app_name, user_id, session_id),
            select_sql=self._get_session_select_sql(),
            select_params=(app_name, user_id, session_id),
        )

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
    ) -> tuple[str, tuple[Any, ...]]:
        now_julian = datetime_to_julian(datetime.now(UTC))
        sql = (
            f"UPDATE {self._session_table} SET state = ?, update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?"
        )
        return sql, (to_json(state), now_julian, app_name, user_id, session_id)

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
        where_clause = "app_name = ? AND user_id = ?" if user_id is not None else "app_name = ?"
        params: list[Any] = [app_name, user_id] if user_id is not None else [app_name]
        limit_clause = ""
        if page_limit is not None:
            limit_clause = " LIMIT ? OFFSET ?" if page_offset > 0 else " LIMIT ?"
            params.append(page_limit)
            if page_offset > 0:
                params.append(page_offset)
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {self._session_table} "
            f"WHERE {where_clause} ORDER BY {column} {direction}, id {direction}{limit_clause}"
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
            event_record.get("invocation_id"),
            datetime_to_julian(event_record["timestamp"]),
            to_json(event_record["event_data"]),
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
            event_record.get("invocation_id"),
            datetime_to_julian(event_record["timestamp"]),
            to_json(event_record["event_data"]),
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
        sql = (
            f"UPDATE {self._session_table} SET state = ?, update_time = ? "
            "WHERE app_name = ? AND user_id = ? AND id = ? "
            "RETURNING id, app_name, user_id, state, create_time, update_time"
        )
        return ReturningStatement(sql=sql, params=(to_json(dict(state)), now, app_name, user_id, session_id))

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, tuple[Any, ...]]:
        where_parts = ["s.app_name = ?", "s.user_id = ?", "s.id = ?"]
        params: list[Any] = [app_name, user_id, session_id]
        if after_timestamp is not None:
            where_parts.append("e.timestamp > ?")
            params.append(datetime_to_julian(after_timestamp))
        if limit is not None:
            order_clause = "ORDER BY e.timestamp DESC, e.id DESC LIMIT ?"
            params.append(int(limit))
        else:
            order_clause = "ORDER BY e.timestamp ASC, e.id ASC"
        sql = (
            "SELECT e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, e.timestamp, e.event_data "
            f"FROM {self._events_table} e "
            f"JOIN {self._session_table} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE {' AND '.join(where_parts)} {order_clause}"
        )
        return sql, tuple(params)

    def _delete_before_sql_and_params(
        self,
        table_name: str,
        time_column: str,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        sql = f"DELETE FROM {table_name} WHERE {time_column} < ?"
        params: list[Any] = [datetime_to_julian(before)]
        if app_name is not None:
            sql += " AND app_name = ?"
            params.append(app_name)
        return sql, tuple(params)

    def _upsert_app_state_sql_and_params(self, app_name: str, state: dict[str, Any]) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {self._app_state_table} (app_name, state, update_time) VALUES (?, ?, ?) "
            "ON CONFLICT(app_name) DO UPDATE SET state = excluded.state, update_time = excluded.update_time"
        )
        return sql, (app_name, to_json(state), datetime_to_julian(datetime.now(UTC)))

    def _upsert_user_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
    ) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {self._user_state_table} (app_name, user_id, state, update_time) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(app_name, user_id) DO UPDATE SET state = excluded.state, update_time = excluded.update_time"
        )
        return sql, (app_name, user_id, to_json(state), datetime_to_julian(datetime.now(UTC)))

    def _get_metadata_sql(self) -> str:
        return f"SELECT value FROM {self._metadata_table} WHERE key = ?"

    def _set_metadata_sql(self) -> str:
        return (
            f"INSERT INTO {self._metadata_table} (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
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

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        rec = self._row_to_stored_session(row)
        if merge_scopes:
            rec["state"] = merge_scoped_state(rec["state"], app_state, user_state)
        return rec

    def _decode_event_row(self, row: Any) -> StoredEvent:
        return self._row_to_stored_event(row)

    def _delete_session_sqls_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> tuple[tuple[str, tuple[str, str, str]]]:
        return ((self._delete_session_sql(), (app_name, user_id, session_id)),)

    def _get_metadata_sql_and_params(self, key: str) -> tuple[str, tuple[str]]:
        return self._get_metadata_sql(), (key,)

    def _begin_session_write_sync(self, driver: Any) -> AbstractContextManager[None]:
        return explicit_write_tx_sync(driver, self._commit_sync)

    def _begin_session_write_async(self, driver: Any) -> AbstractAsyncContextManager[None]:
        return explicit_write_tx_async(driver, self._commit_async)

    def _encode_session_timestamp(self, dt: datetime) -> float:
        encoded = datetime_to_julian(dt)
        return JULIAN_EPOCH if encoded is None else encoded

    def _roundtrip_session_timestamp(self, encoded: Any, fallback: datetime) -> datetime:
        return julian_to_datetime(encoded) or fallback

    def _get_app_state_sql_and_params(self, app_name: str) -> tuple[str, tuple[str]]:
        return self._select_state_sql(self._app_state_table, ("app_name",)), (app_name,)

    def _get_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, tuple[str, str]]:
        return self._select_state_sql(self._user_state_table, ("app_name", "user_id")), (app_name, user_id)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return self._decode_state_json(raw) if raw else None

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        return self._set_metadata_sql(), (key, value)

    def _merge_delta_state(
        self,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        existing: Mapping[str, Any] | None,
        delta: Mapping[str, Any],
        now_julian: float,
    ) -> tuple[dict[str, Any], str, tuple[Any, ...]]:
        merged = dict(existing) if existing else {}
        merged.update(delta)
        return (
            merged,
            self._upsert_state_delta_sql(table_name, key_columns),
            (*key_values, to_json(merged), now_julian),
        )

    @staticmethod
    def _decode_state_json(raw: Any) -> dict[str, Any]:
        """Decode a persisted JSON state payload into a dictionary."""
        if not raw:
            return {}
        decoded = from_json(raw)
        return dict(decoded) if isinstance(decoded, Mapping) else {}

    @staticmethod
    def _row_to_stored_session(row: Mapping[str, Any]) -> StoredSession:
        """Convert a SQLite session row mapping into a ``StoredSession`` record."""
        return StoredSession(
            id=str(row["id"]),
            app_name=str(row["app_name"]),
            user_id=str(row["user_id"]),
            state=_SQLiteADKSessionSQLMixin._decode_state_json(row.get("state")),
            create_time=julian_to_datetime(row["create_time"]) or datetime.now(UTC),
            update_time=julian_to_datetime(row["update_time"]) or datetime.now(UTC),
        )

    @staticmethod
    def _row_to_stored_event(row: Mapping[str, Any]) -> StoredEvent:
        """Convert a SQLite event row mapping into a ``StoredEvent`` record."""
        raw_event = row.get("event_data")
        return StoredEvent(
            id=str(row["id"]),
            app_name=str(row["app_name"]),
            user_id=str(row["user_id"]),
            session_id=str(row["session_id"]),
            invocation_id=cast("str", row.get("invocation_id")),
            timestamp=julian_to_datetime(row["timestamp"]) or datetime.now(UTC),
            event_data=from_json(raw_event) if raw_event else {},
        )


class SQLiteSyncADKStore(_SQLiteADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous SQLite ADK session and event store over Vertebra ``SQLiteSyncDriver``."""

    __slots__ = ("_configured_driver_ids", "_pragma_statements")

    def __init__(self, config: SQLiteSyncConfig, *, read_config: SQLiteSyncConfig | None = None) -> None:
        """Initialize the synchronous SQLite ADK session store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing SQLite session and event companion indexes without committing."""
        for statement in self._companion_index_statements():
            driver.execute(statement)

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_sync(driver, self._app_state_table, ("app_name",), (app_name,), delta, now)

    def _merge_user_state_delta_sync(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return self._apply_state_delta_sync(
            driver, self._user_state_table, ("app_name", "user_id"), (app_name, user_id), delta, now
        )

    def _apply_state_delta_sync(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        delta: Mapping[str, Any],
        now_julian: float,
    ) -> dict[str, Any]:
        existing = self._select_state_with_driver_sync(
            driver, self._select_state_sql(table_name, key_columns), key_values
        )
        merged, upsert_sql, upsert_params = self._merge_delta_state(
            table_name, key_columns, key_values, existing, delta, now_julian
        )
        driver.execute(upsert_sql, *upsert_params)
        return merged


class SQLiteAsyncADKStore(_SQLiteADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous SQLite ADK session and event store over Vertebra ``SQLiteAsyncDriver``."""

    __slots__ = ("_configured_driver_ids", "_pragma_statements")

    def __init__(self, config: SQLiteAsyncConfig, *, read_config: SQLiteAsyncConfig | None = None) -> None:
        """Initialize the asynchronous SQLite ADK session store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing SQLite session and event companion indexes asynchronously."""
        for statement in self._companion_index_statements():
            await driver.execute(statement)

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_async(
            driver, self._app_state_table, ("app_name",), (app_name,), delta, now
        )

    async def _merge_user_state_delta_async(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        return await self._apply_state_delta_async(
            driver, self._user_state_table, ("app_name", "user_id"), (app_name, user_id), delta, now
        )

    async def _apply_state_delta_async(
        self,
        driver: Any,
        table_name: str,
        key_columns: tuple[str, ...],
        key_values: tuple[Any, ...],
        delta: Mapping[str, Any],
        now_julian: float,
    ) -> dict[str, Any]:
        existing = await self._select_state_with_driver_async(
            driver, self._select_state_sql(table_name, key_columns), key_values
        )
        merged, upsert_sql, upsert_params = self._merge_delta_state(
            table_name, key_columns, key_values, existing, delta, now_julian
        )
        await driver.execute(upsert_sql, *upsert_params)
        return merged
