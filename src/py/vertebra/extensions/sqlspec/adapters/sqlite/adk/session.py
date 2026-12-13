"""SQLite ADK session and event stores."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.extensions.adk import StoredEvent, StoredSession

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
from vertebra.extensions.sqlspec._adk.session import _ADKSessionStoreCore
from vertebra.extensions.sqlspec.adapters.sqlite.adk._common import (
    SQLITE_ADK_DIALECT,
    SQLITE_ADK_EXTENSION_OPTIONS,
    _SQLiteADKCommonMixin,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    JULIAN_EPOCH,
    datetime_to_julian,
    julian_to_datetime,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SQLiteAsyncADKStore",
    "SQLiteSyncADKStore",
)


class _SQLiteADKSessionSQLMixin(_SQLiteADKCommonMixin, _ADKSessionStoreCore):
    """Shared SQLite DDL and query builders for synchronous and asynchronous ADK session stores."""

    __slots__ = ()

    _adk_dialect = SQLITE_ADK_DIALECT
    extension_config_options: ClassVar[frozenset[str]] = SQLITE_ADK_EXTENSION_OPTIONS

    if TYPE_CHECKING:
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None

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

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteStatement:
        state_json = encode_json(dict(state))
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

    def _get_session_touch_sql(self) -> str:
        return f"UPDATE {self._session_table} SET update_time = ? WHERE app_name = ? AND user_id = ? AND id = ?"

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        return self._write_then_get_session(
            app_name, user_id, session_id, self._get_session_touch_sql(), (now, app_name, user_id, session_id)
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
        return sql, (encode_json(state), now_julian, app_name, user_id, session_id)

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
            encode_json(event_record["event_data"]),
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
            encode_json(event_record["event_data"]),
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
        return ReturningStatement(sql=sql, params=(encode_json(dict(state)), now, app_name, user_id, session_id))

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

    def _upsert_app_state_sql_and_params(
        self, app_name: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {self._app_state_table} (app_name, state, update_time) VALUES (?, ?, ?) "
            "ON CONFLICT(app_name) DO UPDATE SET state = excluded.state, update_time = excluded.update_time"
        )
        return sql, (app_name, encode_json(state), now if now is not None else datetime_to_julian(datetime.now(UTC)))

    def _upsert_user_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        *,
        now: Any = None,
    ) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"INSERT INTO {self._user_state_table} (app_name, user_id, state, update_time) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(app_name, user_id) DO UPDATE SET state = excluded.state, update_time = excluded.update_time"
        )
        return sql, (
            app_name,
            user_id,
            encode_json(state),
            now if now is not None else datetime_to_julian(datetime.now(UTC)),
        )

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

    def _begin_session_write_sync(self, driver: Any) -> AbstractContextManager[None]:
        return explicit_write_tx_sync(driver, self._commit_sync)

    def _begin_session_write_async(self, driver: Any) -> AbstractAsyncContextManager[None]:
        return explicit_write_tx_async(driver, self._commit_async)

    def _encode_session_timestamp(self, dt: datetime) -> float:
        encoded = datetime_to_julian(dt)
        return JULIAN_EPOCH if encoded is None else encoded

    def _roundtrip_session_timestamp(self, encoded: Any, fallback: datetime) -> datetime:
        return julian_to_datetime(encoded) or fallback

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return self._decode_state_json(raw) if raw else None

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        return self._set_metadata_sql(), (key, value)

    @staticmethod
    def _decode_state_json(raw: Any) -> dict[str, Any]:
        """Decode a persisted JSON state payload into a dictionary."""
        if not raw:
            return {}
        decoded = decode_json(raw)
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
            event_data=decode_json(raw_event) if raw_event else {},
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
