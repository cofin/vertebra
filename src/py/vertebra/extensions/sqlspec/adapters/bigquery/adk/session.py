"""BigQuery ADK session and event stores."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from sqlspec.extensions.adk import StoredEvent, StoredSession

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteStatement,
    WriteThenSelectStatements,
    merge_scoped_state,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec._adk.session import _ADKSessionStoreCore
from vertebra.extensions.sqlspec.adapters.bigquery.adk._common import (
    BIGQUERY_ADK_DIALECT,
    BIGQUERY_ADK_EXTENSION_OPTIONS,
    encode_json_text,
    partition_filter_clause,
    partition_settings,
)
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    bigquery_partition_clauses,
    is_bigquery_table_missing,
    parse_utc_timestamp,
    qualify_store_table,
    quote_bigquery_identifier,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from vertebra.extensions.sqlspec.adapters.bigquery.config import BigQueryAsyncConfig, BigQuerySyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "BigQueryAsyncADKStore",
    "BigQuerySyncADKStore",
)


class _BigQueryADKSessionMixin(_ADKSessionStoreCore):
    """Shared SQL and parameter builders for BigQuery sync and async ADK session stores."""

    __slots__ = ()

    _adk_dialect = BIGQUERY_ADK_DIALECT

    _max_table_name_parts: ClassVar[int] = 3
    adapter_name: ClassVar[str | None] = "vertebra_bigquery"
    extension_config_options: ClassVar[frozenset[str]] = BIGQUERY_ADK_EXTENSION_OPTIONS
    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = False
    _ignore_missing_on_delete_session: ClassVar[bool] = True

    def _quote_table(self, name: str) -> str:
        return qualify_store_table(self._config, name)

    def _decode_timestamp(self, value: Any) -> datetime:
        return parse_utc_timestamp(value)

    def _session_extra_where(
        self, *, table_kind: Literal["sessions", "events", "user_states"], include_lookup_window: bool = False
    ) -> tuple[str, list[tuple[str, Any]]]:
        if table_kind == "user_states":
            return "", []
        _, _, require_filter, lookup_window_days = partition_settings(self._config)
        if table_kind == "events":
            return partition_filter_clause("timestamp", require_filter=require_filter), []
        extra = partition_filter_clause("create_time", require_filter=require_filter)
        if include_lookup_window and lookup_window_days is not None:
            start = datetime.now(UTC) - timedelta(days=lookup_window_days)
            return extra + " AND create_time >= @window_start", [("window_start", start.isoformat())]
        return extra, []

    def _build_sessions_ddl(self) -> str:
        store = cast("Any", self)
        return self._build_session_ddl(store._config, store._session_table, store._owner_id_column_ddl)

    def _build_events_ddl(self) -> str:
        store = cast("Any", self)
        return self._render_events_ddl(store._config, store._events_table)

    def _build_app_states_ddl(self) -> str:
        store = cast("Any", self)
        return self._build_app_state_ddl(store._config, store._app_state_table)

    def _build_user_states_ddl(self) -> str:
        store = cast("Any", self)
        return self._build_user_state_ddl(store._config, store._user_state_table)

    def _build_metadata_ddl(self) -> str:
        store = cast("Any", self)
        return self._render_metadata_ddl(store._config, store._metadata_table)

    def _all_table_ddls(self) -> tuple[str, ...]:
        return (
            self._build_sessions_ddl(),
            self._build_events_ddl(),
            self._build_app_states_ddl(),
            self._build_user_states_ddl(),
            self._build_metadata_ddl(),
        )

    @staticmethod
    def _validate_event_scope(event_record: StoredEvent, app_name: str, user_id: str, session_id: str) -> None:
        record_scope = (event_record["app_name"], event_record["user_id"], event_record["session_id"])
        expected_scope = (app_name, user_id, session_id)
        if record_scope != expected_scope:
            msg = f"event_record scope {record_scope!r} does not match {expected_scope!r}"
            raise ValueError(msg)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_bigquery_table_missing(exc)

    def _encode_session_timestamp(self, dt: datetime) -> str:
        return parse_utc_timestamp(dt).isoformat()

    def _build_create_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now_iso: str,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._session_table)
        state_json = encode_json_text(dict(state), serializer=store._json_serializer)
        params: dict[str, Any] = {
            "id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "state": state_json,
            "create_time": now_iso,
            "update_time": now_iso,
        }
        if store._owner_id_column_name:
            owner_col = quote_bigquery_identifier(store._owner_id_column_name)
            params["owner_id"] = owner_id
            sql = (
                f"INSERT INTO {table_ref} (id, app_name, user_id, {owner_col}, state, create_time, update_time) "
                "VALUES (@id, @app_name, @user_id, @owner_id, PARSE_JSON(@state), @create_time, @update_time)"
            )
            return sql, params
        sql = (
            f"INSERT INTO {table_ref} (id, app_name, user_id, state, create_time, update_time) "
            "VALUES (@id, @app_name, @user_id, PARSE_JSON(@state), @create_time, @update_time)"
        )
        return sql, params

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> WriteStatement:
        sql, params = self._build_create_session_sql_and_params(
            session_id, app_name, user_id, state, owner_id, str(now)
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

    def _build_touch_session_sql_and_params(
        self, app_name: str, user_id: str, session_id: str, now_iso: str | None = None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._session_table)
        _, _, require_filter, _ = partition_settings(store._config)
        part_filter = partition_filter_clause("create_time", require_filter=require_filter)
        sql = (
            f"UPDATE {table_ref} SET update_time = @update_time "
            f"WHERE id = @id AND app_name = @app_name AND user_id = @user_id{part_filter}"
        )
        params = {
            "id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "update_time": now_iso or datetime.now(UTC).isoformat(),
        }
        return sql, params

    def _get_session_renew_plan(
        self, app_name: str, user_id: str, session_id: str, now: Any
    ) -> WriteThenSelectStatements:
        touch_sql, touch_params = self._build_touch_session_sql_and_params(
            app_name, user_id, session_id, now_iso=str(now)
        )
        return self._write_then_get_session(app_name, user_id, session_id, touch_sql, touch_params)

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now_iso: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._session_table)
        _, _, require_filter, _ = partition_settings(store._config)
        part_filter = partition_filter_clause("create_time", require_filter=require_filter)
        sql = (
            f"UPDATE {table_ref} SET state = PARSE_JSON(@state), update_time = @update_time "
            f"WHERE id = @id AND app_name = @app_name AND user_id = @user_id{part_filter}"
        )
        params = {
            "id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "state": encode_json_text(dict(state), serializer=store._json_serializer),
            "update_time": now_iso or datetime.now(UTC).isoformat(),
        }
        return sql, params

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> WriteThenSelectStatements:
        update_sql, update_params = self._update_session_state_sql_and_params(
            app_name, user_id, session_id, state, now_iso=str(now)
        )
        return self._write_then_get_session(app_name, user_id, session_id, update_sql, update_params)

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        events_ref = qualify_store_table(store._config, store._events_table)
        ts = parse_utc_timestamp(event_record["timestamp"]).isoformat()
        sql = (
            f"INSERT INTO {events_ref} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            "VALUES (@id, @app_name, @user_id, @session_id, @invocation_id, @timestamp, PARSE_JSON(@event_data))"
        )
        params = {
            "id": event_record["id"],
            "app_name": event_record["app_name"],
            "user_id": event_record["user_id"],
            "session_id": event_record["session_id"],
            "invocation_id": event_record["invocation_id"],
            "timestamp": ts,
            "event_data": encode_json_text(
                event_record.get("event_data", {}),
                serializer=store._json_serializer,
            ),
        }
        return sql, params

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, dict[str, Any]]:
        return self._append_event_sql_and_params(event_record)

    def _build_get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, dict[str, Any]] | None:
        if limit is not None and (isinstance(limit, bool) or limit < 0):
            msg = "limit must be non-negative"
            raise ValueError(msg)
        if limit == 0:
            return None
        store = cast("Any", self)
        events_ref = qualify_store_table(store._config, store._events_table)
        _, _, require_filter, _ = partition_settings(store._config)
        part_filter = partition_filter_clause("timestamp", require_filter=require_filter)
        where = f"app_name = @app_name AND user_id = @user_id AND session_id = @session_id{part_filter}"
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id, "session_id": session_id}
        if after_timestamp is not None:
            where += " AND timestamp > @after_timestamp"
            params["after_timestamp"] = parse_utc_timestamp(after_timestamp).isoformat()
        limit_sql = " LIMIT @limit" if limit is not None else ""
        if limit is not None:
            params["limit"] = limit
        sql = (
            f"SELECT id, app_name, user_id, session_id, invocation_id, timestamp, event_data "
            f"FROM {events_ref} WHERE {where} ORDER BY timestamp ASC{limit_sql}"
        )
        return sql, params

    def _upsert_app_state_sql_and_params(
        self, app_name: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._app_state_table)
        sql = (
            f"MERGE INTO {table_ref} AS target "
            "USING (SELECT @app_name AS app_name, PARSE_JSON(@state) AS state) AS source "
            "ON target.app_name = source.app_name "
            "WHEN MATCHED THEN UPDATE SET state = source.state, update_time = CURRENT_TIMESTAMP() "
            "WHEN NOT MATCHED THEN INSERT (app_name, state, update_time) "
            "VALUES (source.app_name, source.state, CURRENT_TIMESTAMP())"
        )
        return sql, {"app_name": app_name, "state": encode_json_text(state, serializer=store._json_serializer)}

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any], *, now: Any = None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._user_state_table)
        sql = (
            f"MERGE INTO {table_ref} AS target "
            "USING (SELECT @app_name AS app_name, @user_id AS user_id, PARSE_JSON(@state) AS state) AS source "
            "ON target.app_name = source.app_name AND target.user_id = source.user_id "
            "WHEN MATCHED THEN UPDATE SET state = source.state, update_time = CURRENT_TIMESTAMP() "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, state, update_time) "
            "VALUES (source.app_name, source.user_id, source.state, CURRENT_TIMESTAMP())"
        )
        return sql, {
            "app_name": app_name,
            "user_id": user_id,
            "state": encode_json_text(state, serializer=store._json_serializer),
        }

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._metadata_table)
        sql = (
            f"MERGE INTO {table_ref} AS target "
            "USING (SELECT @key AS `key`, @value AS value) AS source "
            "ON target.`key` = source.`key` "
            "WHEN MATCHED THEN UPDATE SET value = source.value, update_time = CURRENT_TIMESTAMP() "
            "WHEN NOT MATCHED THEN INSERT (`key`, value, update_time) "
            "VALUES (source.`key`, source.value, CURRENT_TIMESTAMP())"
        )
        return sql, {"key": key, "value": value}

    @staticmethod
    def _build_session_ddl(config: Any, session_table: str, owner_id_ddl: str | None) -> str:
        with_partitioning, expiration_days, require_filter, _ = partition_settings(config)
        part_sql, opt_sql = bigquery_partition_clauses(
            "create_time",
            enabled=with_partitioning,
            expiration_days=expiration_days,
            require_filter=require_filter,
            cluster_by=("app_name", "user_id", "id"),
        )
        table_ref = qualify_store_table(config, session_table)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id STRING NOT NULL, "
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            f"{owner_col}"
            "state JSON NOT NULL, "
            "create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            f"){part_sql}{opt_sql}"
        )

    @staticmethod
    def _render_events_ddl(config: Any, events_table: str) -> str:
        with_partitioning, expiration_days, require_filter, _ = partition_settings(config)
        part_sql, opt_sql = bigquery_partition_clauses(
            "timestamp",
            enabled=with_partitioning,
            expiration_days=expiration_days,
            require_filter=require_filter,
            cluster_by=("app_name", "user_id", "session_id"),
        )
        table_ref = qualify_store_table(config, events_table)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id STRING NOT NULL, "
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            "session_id STRING NOT NULL, "
            "invocation_id STRING NOT NULL, "
            "timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "event_data JSON NOT NULL"
            f"){part_sql}{opt_sql}"
        )

    @staticmethod
    def _build_app_state_ddl(config: Any, table_name: str) -> str:
        table_ref = qualify_store_table(config, table_name)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name STRING NOT NULL, "
            "state JSON NOT NULL, "
            "update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            ")"
        )

    @staticmethod
    def _build_user_state_ddl(config: Any, table_name: str) -> str:
        table_ref = qualify_store_table(config, table_name)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            "state JSON NOT NULL, "
            "update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            ")"
        )

    @staticmethod
    def _render_metadata_ddl(config: Any, table_name: str) -> str:
        table_ref = qualify_store_table(config, table_name)
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "`key` STRING NOT NULL, "
            "value STRING NOT NULL, "
            "update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            ")"
        )


class BigQuerySyncADKStore(_BigQueryADKSessionMixin, AdapterSyncADKStore):
    """BigQuery synchronous ADK store using partitioned/clustered tables and GoogleSQL ``MERGE``."""

    __slots__ = ()

    def __init__(self, config: BigQuerySyncConfig, *, read_config: BigQuerySyncConfig | None = None) -> None:
        """Initialize the synchronous BigQuery ADK store."""
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create all ADK session, event, app-state, user-state, and metadata tables."""
        with self._config.provide_session() as driver:
            for ddl in self._all_table_ddls():
                driver.execute(ddl)

    @returns_when_table_missing(list)
    def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None = None,
        limit: int | None = None,
    ) -> list[StoredEvent]:
        """Fetch chronological ADK events for a session."""
        built = self._build_get_events_sql_and_params(app_name, user_id, session_id, after_timestamp, limit)
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False) as driver:
            rows = driver.select(sql, params)
        return [self._decode_event_row(row) for row in rows]

    def _provide_state_read_session_sync(self) -> AbstractContextManager[Any]:
        return self._provide_replica_session(primary=False)


class BigQueryAsyncADKStore(_BigQueryADKSessionMixin, AdapterAsyncADKStore):
    """BigQuery asynchronous ADK store using partitioned/clustered tables and GoogleSQL ``MERGE``."""

    __slots__ = ()

    def __init__(self, config: BigQueryAsyncConfig, *, read_config: BigQueryAsyncConfig | None = None) -> None:
        """Initialize the asynchronous BigQuery ADK store."""
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        """Create all ADK tables asynchronously."""
        async with self._config.provide_session() as driver:
            for ddl in self._all_table_ddls():
                await driver.execute(ddl)

    @returns_when_table_missing_async(list)
    async def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None = None,
        limit: int | None = None,
    ) -> list[StoredEvent]:
        """Fetch chronological ADK events asynchronously."""
        built = self._build_get_events_sql_and_params(app_name, user_id, session_id, after_timestamp, limit)
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False) as driver:
            rows = await driver.select(sql, params)
        return [self._decode_event_row(row) for row in rows]

    def _provide_state_read_session_async(self) -> AbstractAsyncContextManager[Any]:
        return self._provide_replica_session(primary=False)
