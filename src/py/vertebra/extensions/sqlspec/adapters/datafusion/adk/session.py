"""Apache DataFusion ADK session and event stores."""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.sqlspec.adapters.datafusion.adk._common import (
    DATAFUSION_ADK_DIALECT,
    DATAFUSION_ADK_EXTENSION_OPTIONS,
    build_datafusion_schema_target,
    drop_if_exists_sql,
    resolve_datafusion_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    datafusion_ensure_utc,
    datafusion_json_dict,
    datafusion_row_value,
    is_datafusion_table_missing,
    quote_datafusion_identifier,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteStatement,
    WriteThenSelectStatements,
    adk_bind_args,
    ensure_utc,
    merge_scoped_state,
    returns_when_table_missing,
    returns_when_table_missing_async,
    rows_affected,
)
from vertebra.extensions.sqlspec.adk.session import _ADKSessionStoreCore
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from sqlspec.extensions.adk import StoredEvent, StoredSession
    from sqlspec.migrations.schema import SchemaTarget

    from vertebra.extensions.sqlspec.adapters.datafusion.config import DataFusionAsyncConfig, DataFusionSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DataFusionAsyncADKStore",
    "DataFusionSyncADKStore",
)


class _DataFusionADKSessionSQLMixin(_ADKSessionStoreCore):
    """Shared Apache DataFusion DDL and `$1` SQL query builders for ADK session stores."""

    __slots__ = ()

    _adk_dialect = DATAFUSION_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_datafusion"
    _max_table_name_parts: ClassVar[int] = 2
    extension_config_options: ClassVar[frozenset[str]] = DATAFUSION_ADK_EXTENSION_OPTIONS
    _commit_after_write: ClassVar[bool] = False
    _session_not_found_template: ClassVar[str] = "Session not found: {session_id}"

    if TYPE_CHECKING:
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_datafusion_json_codecs(config)

    def _quote_table(self, name: str) -> str:
        return quote_datafusion_identifier(name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name)

    def _build_schema_targets(self) -> "list[SchemaTarget]":
        return [
            build_datafusion_schema_target(self._session_table, self._build_sessions_ddl()),
            build_datafusion_schema_target(self._events_table, self._build_events_ddl()),
            build_datafusion_schema_target(self._app_state_table, self._build_app_states_ddl()),
            build_datafusion_schema_target(self._user_state_table, self._build_user_states_ddl()),
            build_datafusion_schema_target(self._metadata_table, self._build_metadata_ddl()),
        ]

    def _build_sessions_ddl(self) -> str:
        session_ref = quote_datafusion_identifier(self._session_table)
        owner_line = f",\n    {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return (
            f"CREATE TABLE IF NOT EXISTS {session_ref} (\n"
            "    id VARCHAR NOT NULL,\n"
            "    app_name VARCHAR NOT NULL,\n"
            f"    user_id VARCHAR NOT NULL{owner_line},\n"
            "    state VARCHAR NOT NULL,\n"
            "    create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
            "    update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
            ")"
        )

    def _build_events_ddl(self) -> str:
        events_ref = quote_datafusion_identifier(self._events_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {events_ref} (\n"
            "    id VARCHAR NOT NULL,\n"
            "    app_name VARCHAR NOT NULL,\n"
            "    user_id VARCHAR NOT NULL,\n"
            "    session_id VARCHAR NOT NULL,\n"
            "    invocation_id VARCHAR,\n"
            "    timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
            "    event_data VARCHAR NOT NULL\n"
            ")"
        )

    def _build_app_states_ddl(self) -> str:
        app_ref = quote_datafusion_identifier(self._app_state_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {app_ref} (\n"
            "    app_name VARCHAR NOT NULL,\n"
            "    state VARCHAR NOT NULL,\n"
            "    update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
            ")"
        )

    def _build_user_states_ddl(self) -> str:
        user_ref = quote_datafusion_identifier(self._user_state_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {user_ref} (\n"
            "    app_name VARCHAR NOT NULL,\n"
            "    user_id VARCHAR NOT NULL,\n"
            "    state VARCHAR NOT NULL,\n"
            "    update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
            ")"
        )

    def _build_metadata_ddl(self) -> str:
        meta_ref = quote_datafusion_identifier(self._metadata_table)
        return f'CREATE TABLE IF NOT EXISTS {meta_ref} (\n    "key" VARCHAR NOT NULL,\n    value VARCHAR NOT NULL\n)'

    def _encode_session_timestamp(self, dt: datetime) -> str:
        return datafusion_ensure_utc(dt).isoformat()

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteStatement:
        session_ref = quote_datafusion_identifier(self._session_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        state_json = serializer(dict(state))
        now_iso = str(now)
        if self._owner_id_column_name:
            owner_ident = quote_datafusion_identifier(self._owner_id_column_name)
            sql = (
                f"INSERT INTO {session_ref} "
                f"(id, app_name, user_id, {owner_ident}, state, create_time, update_time) "
                "VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS VARCHAR), "
                "$4, CAST($5 AS VARCHAR), CAST($6 AS TIMESTAMP), CAST($7 AS TIMESTAMP))"
            )
            return WriteStatement(
                sql=sql, params=(session_id, app_name, user_id, owner_id, state_json, now_iso, now_iso)
            )
        sql = (
            f"INSERT INTO {session_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS VARCHAR), "
            "CAST($4 AS VARCHAR), CAST($5 AS TIMESTAMP), CAST($6 AS TIMESTAMP))"
        )
        return WriteStatement(sql=sql, params=(session_id, app_name, user_id, state_json, now_iso, now_iso))

    def _synthesize_created_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        stored_time: datetime,
        app_state: dict[str, Any] | None,
        user_state: dict[str, Any] | None,
    ) -> "StoredSession":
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
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        now: Any,
    ) -> WriteThenSelectStatements:
        session_ref = quote_datafusion_identifier(self._session_table)
        update_sql = (
            f"UPDATE {session_ref} SET update_time = CAST($1 AS TIMESTAMP) "
            "WHERE app_name = $2 AND user_id = $3 AND id = $4"
        )
        return self._write_then_get_session(
            app_name,
            user_id,
            session_id,
            update_sql,
            (str(now), app_name, user_id, session_id),
        )

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
    ) -> tuple[str, tuple[Any, ...]]:
        session_ref = quote_datafusion_identifier(self._session_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        now_iso = datetime.now(UTC).isoformat()
        sql = (
            f"UPDATE {session_ref} SET state = CAST($1 AS VARCHAR), update_time = CAST($2 AS TIMESTAMP) "
            "WHERE app_name = $3 AND user_id = $4 AND id = $5"
        )
        return sql, (serializer(state), now_iso, app_name, user_id, session_id)

    def _append_event_sql_and_params(self, event_record: "StoredEvent") -> tuple[str, tuple[Any, ...]]:
        events_ref = quote_datafusion_identifier(self._events_table)
        session_ref = quote_datafusion_identifier(self._session_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        sql = (
            f"INSERT INTO {events_ref} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "SELECT CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS VARCHAR), "
            "CAST($4 AS VARCHAR), CAST($5 AS VARCHAR), CAST($6 AS TIMESTAMP), CAST($7 AS VARCHAR) "
            f"WHERE EXISTS (SELECT 1 FROM {session_ref} WHERE id = $8 AND app_name = $9 AND user_id = $10)"
        )
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record.get("invocation_id"),
            datafusion_ensure_utc(event_record["timestamp"]).isoformat(),
            serializer(event_record["event_data"]),
            session_id,
            app_name,
            user_id,
        )
        return sql, params

    def _insert_event_sql_and_params(self, event_record: "StoredEvent") -> tuple[str, tuple[Any, ...]]:
        events_ref = quote_datafusion_identifier(self._events_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        sql = (
            f"INSERT INTO {events_ref} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS VARCHAR), "
            "CAST($4 AS VARCHAR), CAST($5 AS VARCHAR), CAST($6 AS TIMESTAMP), CAST($7 AS VARCHAR))"
        )
        params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record.get("invocation_id"),
            datafusion_ensure_utc(event_record["timestamp"]).isoformat(),
            serializer(event_record["event_data"]),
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
        session_ref = quote_datafusion_identifier(self._session_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        update_sql = (
            f"UPDATE {session_ref} SET state = CAST($1 AS VARCHAR), update_time = CAST($2 AS TIMESTAMP) "
            "WHERE app_name = $3 AND user_id = $4 AND id = $5"
        )
        return self._write_then_get_session(
            app_name,
            user_id,
            session_id,
            update_sql,
            (serializer(dict(state)), str(now), app_name, user_id, session_id),
        )

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, tuple[Any, ...]]:
        events_ref = quote_datafusion_identifier(self._events_table)
        session_ref = quote_datafusion_identifier(self._session_table)
        clauses = ["s.app_name = $1", "s.user_id = $2", "s.id = $3"]
        params: list[Any] = [app_name, user_id, session_id]
        if after_timestamp is not None:
            params.append(datafusion_ensure_utc(after_timestamp).isoformat())
            clauses.append(f"e.timestamp > CAST(${len(params)} AS TIMESTAMP)")
        if limit is not None:
            params.append(int(limit))
            order_and_limit = f"ORDER BY e.timestamp DESC, e.id DESC LIMIT ${len(params)}"
        else:
            order_and_limit = "ORDER BY e.timestamp ASC, e.id ASC"
        sql = (
            "SELECT e.id, e.session_id, e.invocation_id, e.timestamp, e.event_data, s.app_name, s.user_id "
            f"FROM {events_ref} e "
            f"JOIN {session_ref} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            f"WHERE {' AND '.join(clauses)} {order_and_limit}"
        )
        return sql, tuple(params)

    def _delete_idle_sessions_sqls_and_params(
        self,
        updated_before: datetime,
        app_name: str | None,
    ) -> tuple[str, str, str, tuple[Any, ...]]:
        events_ref = quote_datafusion_identifier(self._events_table)
        session_ref = quote_datafusion_identifier(self._session_table)
        where = "WHERE update_time < CAST($1 AS TIMESTAMP)"
        params: list[Any] = [datafusion_ensure_utc(updated_before).isoformat()]
        if app_name is not None:
            params.append(app_name)
            where += f" AND app_name = ${len(params)}"
        select_idle_sql = f"SELECT id, app_name, user_id FROM {session_ref} {where}"
        delete_event_sql = f"DELETE FROM {events_ref} WHERE session_id = $1 AND app_name = $2 AND user_id = $3"
        delete_sessions_sql = f"DELETE FROM {session_ref} {where}"
        return select_idle_sql, delete_event_sql, delete_sessions_sql, tuple(params)

    def _delete_app_state_sql_and_params(self, app_name: str) -> tuple[str, tuple[str]]:
        app_ref = quote_datafusion_identifier(self._app_state_table)
        return f"DELETE FROM {app_ref} WHERE app_name = $1", (app_name,)

    def _upsert_app_state_sql_and_params(
        self, app_name: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        app_ref = quote_datafusion_identifier(self._app_state_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        now_iso = str(now) if now is not None else datetime.now(UTC).isoformat()
        sql = (
            f"INSERT INTO {app_ref} (app_name, state, update_time) "
            "VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS TIMESTAMP))"
        )
        return sql, (app_name, serializer(state), now_iso)

    def _delete_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, tuple[str, str]]:
        user_ref = quote_datafusion_identifier(self._user_state_table)
        return f"DELETE FROM {user_ref} WHERE app_name = $1 AND user_id = $2", (app_name, user_id)

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, tuple[Any, ...]]:
        user_ref = quote_datafusion_identifier(self._user_state_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        now_iso = str(now) if now is not None else datetime.now(UTC).isoformat()
        sql = (
            f"INSERT INTO {user_ref} (app_name, user_id, state, update_time) "
            "VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR), CAST($3 AS VARCHAR), CAST($4 AS TIMESTAMP))"
        )
        return sql, (app_name, user_id, serializer(state), now_iso)

    def _delete_metadata_sql_and_params(self, key: str) -> tuple[str, tuple[str]]:
        meta_ref = quote_datafusion_identifier(self._metadata_table)
        return f'DELETE FROM {meta_ref} WHERE "key" = $1', (key,)

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, tuple[str, str]]:
        meta_ref = quote_datafusion_identifier(self._metadata_table)
        return (
            f'INSERT INTO {meta_ref} ("key", value) VALUES (CAST($1 AS VARCHAR), CAST($2 AS VARCHAR))',
            (key, value),
        )

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_datafusion_table_missing(exc)

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        return datafusion_row_value(row, name, index)

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        if raw is None:
            return None
        deserializer = getattr(self, "_json_deserializer", None) or decode_json
        return datafusion_json_dict(raw, deserializer=deserializer)

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> "StoredSession":
        deserializer = getattr(self, "_json_deserializer", None) or decode_json
        rec = self._row_to_session(row, deserializer=deserializer)
        if merge_scopes:
            rec["state"] = merge_scoped_state(rec["state"], app_state, user_state)
        return rec

    def _decode_event_row(self, row: Any) -> "StoredEvent":
        deserializer = getattr(self, "_json_deserializer", None) or decode_json
        return self._row_to_event(row, deserializer=deserializer)

    @staticmethod
    def _row_to_session(row: Any, *, deserializer: Callable[[str], Any] = decode_json) -> "StoredSession":
        return cast(
            "StoredSession",
            {
                "id": str(datafusion_row_value(row, "id", 0)),
                "app_name": str(datafusion_row_value(row, "app_name", 1)),
                "user_id": str(datafusion_row_value(row, "user_id", 2)),
                "state": datafusion_json_dict(datafusion_row_value(row, "state", 3), deserializer=deserializer),
                "create_time": ensure_utc(datafusion_row_value(row, "create_time", 4)),
                "update_time": ensure_utc(datafusion_row_value(row, "update_time", 5)),
            },
        )

    @staticmethod
    def _row_to_event(row: Any, *, deserializer: Callable[[str], Any] = decode_json) -> "StoredEvent":
        inv = datafusion_row_value(row, "invocation_id", 2)
        return cast(
            "StoredEvent",
            {
                "id": str(datafusion_row_value(row, "id", 0)),
                "session_id": str(datafusion_row_value(row, "session_id", 1)),
                "invocation_id": str(inv) if inv is not None else None,
                "timestamp": ensure_utc(datafusion_row_value(row, "timestamp", 3)),
                "event_data": datafusion_json_dict(
                    datafusion_row_value(row, "event_data", 4), deserializer=deserializer
                ),
                "app_name": str(datafusion_row_value(row, "app_name", 5)),
                "user_id": str(datafusion_row_value(row, "user_id", 6)),
            },
        )


class DataFusionSyncADKStore(_DataFusionADKSessionSQLMixin, AdapterSyncADKStore):
    """Synchronous Apache DataFusion ADK session and event store over `DataFusionSyncDriver`."""

    __slots__ = ()

    def __init__(self, config: "DataFusionSyncConfig", *, read_config: "DataFusionSyncConfig | None" = None) -> None:
        """Initialize the synchronous DataFusion ADK session store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """No-op companion reconciliation because DataFusion has no secondary indexes."""

    @returns_when_table_missing(0)
    def delete_idle_sessions(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Delete sessions and their events whose `update_time` predates `updated_before`."""
        select_idle_sql, delete_event_sql, delete_sessions_sql, params = self._delete_idle_sessions_sqls_and_params(
            updated_before, app_name
        )
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            idle_rows = list(driver.select(select_idle_sql, *params))
            if not idle_rows:
                return 0
            for row in idle_rows:
                driver.execute(
                    delete_event_sql,
                    str(datafusion_row_value(row, "id", 0)),
                    str(datafusion_row_value(row, "app_name", 1)),
                    str(datafusion_row_value(row, "user_id", 2)),
                )
            res = driver.execute(delete_sessions_sql, *params)
        return rows_affected(res)

    def upsert_app_state(self, app_name: str, state: dict[str, Any]) -> None:
        """Replace app-scoped ADK state via delete-then-insert."""
        del_sql, del_params = self._delete_app_state_sql_and_params(app_name)
        ins_sql, ins_params = self._upsert_app_state_sql_and_params(app_name, state)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(del_sql, *del_params)
            driver.execute(ins_sql, *ins_params)

    def upsert_user_state(self, app_name: str, user_id: str, state: dict[str, Any]) -> None:
        """Replace user-scoped ADK state via delete-then-insert."""
        del_sql, del_params = self._delete_user_state_sql_and_params(app_name, user_id)
        ins_sql, ins_params = self._upsert_user_state_sql_and_params(app_name, user_id, state)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(del_sql, *del_params)
            driver.execute(ins_sql, *ins_params)

    def set_metadata(self, key: str, value: str) -> None:
        """Replace an internal ADK metadata key-value entry via delete-then-insert."""
        del_sql, del_params = self._delete_metadata_sql_and_params(key)
        ins_sql, ins_params = self._set_metadata_sql_and_params(key, value)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(del_sql, *del_params)
            driver.execute(ins_sql, *ins_params)

    def _execute_lifecycle_scripts(self, statements: list[str]) -> None:
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            for statement in statements:
                driver.execute_script(statement)

    def _schema_targets(self) -> "list[SchemaTarget]":
        return self._build_schema_targets()

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        existing = self._select_state_with_driver_sync(driver, *self._get_app_state_sql_and_params(app_name))
        merged = {**(existing or {}), **delta}
        del_sql, del_params = self._delete_app_state_sql_and_params(app_name)
        ins_sql, ins_params = self._upsert_app_state_sql_and_params(app_name, merged, now=now)
        driver.execute(del_sql, *adk_bind_args(del_params, unpack=self._unpack_params))
        driver.execute(ins_sql, *adk_bind_args(ins_params, unpack=self._unpack_params))
        return merged

    def _merge_user_state_delta_sync(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        existing = self._select_state_with_driver_sync(driver, *self._get_user_state_sql_and_params(app_name, user_id))
        merged = {**(existing or {}), **delta}
        del_sql, del_params = self._delete_user_state_sql_and_params(app_name, user_id)
        ins_sql, ins_params = self._upsert_user_state_sql_and_params(app_name, user_id, merged, now=now)
        driver.execute(del_sql, *adk_bind_args(del_params, unpack=self._unpack_params))
        driver.execute(ins_sql, *adk_bind_args(ins_params, unpack=self._unpack_params))
        return merged


class DataFusionAsyncADKStore(_DataFusionADKSessionSQLMixin, AdapterAsyncADKStore):
    """Asynchronous Apache DataFusion ADK session and event store over `DataFusionAsyncDriver`."""

    __slots__ = ()

    def __init__(self, config: "DataFusionAsyncConfig", *, read_config: "DataFusionAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous DataFusion ADK session store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """No-op async companion reconciliation because DataFusion has no secondary indexes."""

    @returns_when_table_missing_async(0)
    async def delete_idle_sessions(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Asynchronously delete sessions and their events whose `update_time` predates `updated_before`."""
        select_idle_sql, delete_event_sql, delete_sessions_sql, params = self._delete_idle_sessions_sqls_and_params(
            updated_before, app_name
        )
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            idle_rows = list(await driver.select(select_idle_sql, *params))
            if not idle_rows:
                return 0
            for row in idle_rows:
                await driver.execute(
                    delete_event_sql,
                    str(datafusion_row_value(row, "id", 0)),
                    str(datafusion_row_value(row, "app_name", 1)),
                    str(datafusion_row_value(row, "user_id", 2)),
                )
            res = await driver.execute(delete_sessions_sql, *params)
        return rows_affected(res)

    async def upsert_app_state(self, app_name: str, state: dict[str, Any]) -> None:
        """Asynchronously replace app-scoped ADK state via delete-then-insert."""
        del_sql, del_params = self._delete_app_state_sql_and_params(app_name)
        ins_sql, ins_params = self._upsert_app_state_sql_and_params(app_name, state)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(del_sql, *del_params)
            await driver.execute(ins_sql, *ins_params)

    async def upsert_user_state(self, app_name: str, user_id: str, state: dict[str, Any]) -> None:
        """Asynchronously replace user-scoped ADK state via delete-then-insert."""
        del_sql, del_params = self._delete_user_state_sql_and_params(app_name, user_id)
        ins_sql, ins_params = self._upsert_user_state_sql_and_params(app_name, user_id, state)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(del_sql, *del_params)
            await driver.execute(ins_sql, *ins_params)

    async def set_metadata(self, key: str, value: str) -> None:
        """Asynchronously replace an internal ADK metadata key-value entry via delete-then-insert."""
        del_sql, del_params = self._delete_metadata_sql_and_params(key)
        ins_sql, ins_params = self._set_metadata_sql_and_params(key, value)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(del_sql, *del_params)
            await driver.execute(ins_sql, *ins_params)

    async def _execute_lifecycle_scripts(self, statements: list[str]) -> None:
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            for statement in statements:
                await driver.execute_script(statement)

    async def _schema_targets(self) -> "list[SchemaTarget]":
        return self._build_schema_targets()

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        existing = await self._select_state_with_driver_async(driver, *self._get_app_state_sql_and_params(app_name))
        merged = {**(existing or {}), **delta}
        del_sql, del_params = self._delete_app_state_sql_and_params(app_name)
        ins_sql, ins_params = self._upsert_app_state_sql_and_params(app_name, merged, now=now)
        await driver.execute(del_sql, *adk_bind_args(del_params, unpack=self._unpack_params))
        await driver.execute(ins_sql, *adk_bind_args(ins_params, unpack=self._unpack_params))
        return merged

    async def _merge_user_state_delta_async(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        existing = await self._select_state_with_driver_async(
            driver, *self._get_user_state_sql_and_params(app_name, user_id)
        )
        merged = {**(existing or {}), **delta}
        del_sql, del_params = self._delete_user_state_sql_and_params(app_name, user_id)
        ins_sql, ins_params = self._upsert_user_state_sql_and_params(app_name, user_id, merged, now=now)
        await driver.execute(del_sql, *adk_bind_args(del_params, unpack=self._unpack_params))
        await driver.execute(ins_sql, *adk_bind_args(ins_params, unpack=self._unpack_params))
        return merged
