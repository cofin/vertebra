"""Cloud Spanner synchronous and asynchronous ADK session and event stores."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from sqlspec.extensions.adk import StoredEvent, StoredSession
from sqlspec.extensions.adk.store import normalize_session_list_options

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKStore,
    AdapterSyncADKStore,
    WriteStatement,
    adk_settings,
    decode_json_dict,
    merge_scoped_state,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adapters.spanner.adk._common import (
    SPANNER_ADK_EXTENSION_OPTIONS,
    config_dialect,
    encode_json_text,
    json_expr,
    resolve_spanner_json_codecs,
    retention_ttl_days,
    row_deletion_suffix,
)
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    is_spanner_table_missing,
    parse_utc_timestamp,
    validate_spanner_identifier,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from vertebra.extensions.sqlspec.adapters.spanner.config import SpannerAsyncConfig, SpannerSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SpannerAsyncADKStore",
    "SpannerSyncADKStore",
)


class _SpannerADKSessionMixin:
    """Shared DDL, SQL, parameter builders, and state delta helpers for Spanner ADK session stores."""

    __slots__ = ()

    if TYPE_CHECKING:
        _events_table: str
        _json_deserializer: Any
        _user_state_table: str

    adapter_name: ClassVar[str | None] = "vertebra_spanner"
    extension_config_options: ClassVar[frozenset[str]] = SPANNER_ADK_EXTENSION_OPTIONS
    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = False
    _ignore_missing_on_delete_session: ClassVar[bool] = True
    _write_session_kwargs_map: ClassVar[dict[str, Any]] = {"transaction": True}
    _read_session_kwargs_map: ClassVar[dict[str, Any]] = {"transaction": False, "read_only": True}

    def ddl_statements(self) -> tuple[str, ...]:
        """Return all Cloud Spanner DDL statements required for ADK sessions, events, and state."""
        return (
            self._build_sessions_ddl(),
            self._build_events_ddl(),
            self._build_app_states_ddl(),
            self._build_user_states_ddl(),
            self._build_metadata_ddl(),
        )

    def _init_common(self, config: Any) -> None:
        store = cast("Any", self)
        (
            store._shard_count,
            store._session_table_options,
            store._events_table_options,
            store._session_ttl_days,
        ) = self._extract_session_store_options(config)
        store._json_serializer, store._json_deserializer = resolve_spanner_json_codecs(config)

    def _build_sessions_ddl(self) -> str:
        store = cast("Any", self)
        return self._build_session_ddl(
            store._config,
            store._session_table,
            store._owner_id_column_ddl,
            shard_count=store._shard_count,
            table_options=store._session_table_options,
            ttl_days=store._session_ttl_days,
        )

    def _build_events_ddl(self) -> str:
        store = cast("Any", self)
        return self._render_events_ddl(
            store._config,
            store._session_table,
            store._events_table,
            shard_count=store._shard_count,
            table_options=store._events_table_options,
        )

    def _build_app_states_ddl(self) -> str:
        store = cast("Any", self)
        return self._build_app_state_ddl(store._config, store._app_state_table)

    def _build_user_states_ddl(self) -> str:
        store = cast("Any", self)
        return self._build_user_state_ddl(store._config, store._user_state_table)

    def _build_metadata_ddl(self) -> str:
        store = cast("Any", self)
        return self._render_metadata_ddl(store._config, store._metadata_table)

    def _drop_tables_sql(self) -> list[str]:
        store = cast("Any", self)
        return [
            f"DROP TABLE IF EXISTS {validate_spanner_identifier(store._events_table, 'events_table')}",
            f"DROP TABLE IF EXISTS {validate_spanner_identifier(store._session_table, 'session_table')}",
        ]

    def _drop_app_states_table_sql(self) -> str:
        store = cast("Any", self)
        return f"DROP TABLE IF EXISTS {validate_spanner_identifier(store._app_state_table, 'app_state_table')}"

    def _drop_user_states_table_sql(self) -> str:
        store = cast("Any", self)
        return f"DROP TABLE IF EXISTS {validate_spanner_identifier(store._user_state_table, 'user_state_table')}"

    def _drop_metadata_table_sql(self) -> str:
        store = cast("Any", self)
        return f"DROP TABLE IF EXISTS {validate_spanner_identifier(store._metadata_table, 'metadata_table')}"

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_spanner_table_missing(exc)

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        mapping = row if isinstance(row, Mapping) else dict(row)
        rec = self._row_to_stored_session(mapping, deserializer=self._json_deserializer)
        if merge_scopes:
            rec["state"] = merge_scoped_state(rec["state"], app_state, user_state)
        return rec

    def _decode_event_row(self, row: Any) -> StoredEvent:
        mapping = row if isinstance(row, Mapping) else dict(row)
        return self._row_to_stored_event(mapping, deserializer=self._json_deserializer)

    def _encode_session_timestamp(self, dt: datetime) -> str:
        return dt.isoformat()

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
        table = validate_spanner_identifier(store._session_table, "session_table")
        dialect = config_dialect(store._config)
        state_expr = json_expr("state", dialect)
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
            owner_col = validate_spanner_identifier(store._owner_id_column_name, "owner_id_column")
            params["owner_id"] = owner_id
            sql = (
                f"INSERT INTO {table} (id, app_name, user_id, {owner_col}, state, create_time, update_time) "
                f"VALUES (@id, @app_name, @user_id, @owner_id, {state_expr}, @create_time, @update_time)"
            )
            return sql, params
        sql = (
            f"INSERT INTO {table} (id, app_name, user_id, state, create_time, update_time) "
            f"VALUES (@id, @app_name, @user_id, {state_expr}, @create_time, @update_time)"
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

    def _get_session_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._session_table, "session_table")
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {table} "
            "WHERE id = @id AND app_name = @app_name AND user_id = @user_id LIMIT 1"
        )
        return sql, {"id": session_id, "app_name": app_name, "user_id": user_id}

    def _build_touch_session_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._session_table, "session_table")
        sql = (
            f"UPDATE {table} SET update_time = @update_time "
            "WHERE id = @id AND app_name = @app_name AND user_id = @user_id"
        )
        return sql, {
            "id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "update_time": datetime.now(UTC).isoformat(),
        }

    def _update_session_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        now_iso: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._session_table, "session_table")
        dialect = config_dialect(store._config)
        state_expr = json_expr("state", dialect)
        sql = (
            f"UPDATE {table} SET state = {state_expr}, update_time = @update_time "
            "WHERE id = @id AND app_name = @app_name AND user_id = @user_id"
        )
        params = {
            "id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "state": encode_json_text(state, serializer=store._json_serializer),
            "update_time": now_iso or datetime.now(UTC).isoformat(),
        }
        return sql, params

    def _list_sessions_sql_and_params(
        self,
        app_name: str,
        user_id: str | None = None,
        *,
        order_by: Any = "update_time",
        descending: bool = True,
        limit: int | None = None,
        offset: int | None = None,
    ) -> tuple[str, dict[str, Any]] | None:
        store = cast("Any", self)
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return None
        table = validate_spanner_identifier(store._session_table, "session_table")
        where = "app_name = @app_name" + (" AND user_id = @user_id" if user_id is not None else "")
        params: dict[str, Any] = {"app_name": app_name}
        if user_id is not None:
            params["user_id"] = user_id
        limit_sql = ""
        if page_limit is not None:
            limit_sql = " LIMIT @limit OFFSET @offset"
            params["limit"] = page_limit
            params["offset"] = page_offset
        elif page_offset:
            limit_sql = " OFFSET @offset"
            params["offset"] = page_offset
        sql = (
            f"SELECT id, app_name, user_id, state, create_time, update_time FROM {table} "
            f"WHERE {where} ORDER BY {column} {direction}, id {direction}{limit_sql}"
        )
        return sql, params

    def _delete_session_sqls_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
    ) -> list[tuple[str, dict[str, Any]]]:
        store = cast("Any", self)
        sessions_table = validate_spanner_identifier(store._session_table, "session_table")
        events_table = validate_spanner_identifier(store._events_table, "events_table")
        params = {"id": session_id, "app_name": app_name, "user_id": user_id}
        events_sql = (
            f"DELETE FROM {events_table} WHERE session_id = @id AND app_name = @app_name AND user_id = @user_id"
        )
        sessions_sql = f"DELETE FROM {sessions_table} WHERE id = @id AND app_name = @app_name AND user_id = @user_id"
        return [(events_sql, params), (sessions_sql, params)]

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        events_table = validate_spanner_identifier(store._events_table, "events_table")
        dialect = config_dialect(store._config)
        data_expr = json_expr("event_data", dialect)
        sql = (
            f"INSERT INTO {events_table} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            f"VALUES (@id, @app_name, @user_id, @session_id, @invocation_id, @timestamp, {data_expr})"
        )
        params = {
            "id": event_record["id"],
            "app_name": event_record["app_name"],
            "user_id": event_record["user_id"],
            "session_id": event_record["session_id"],
            "invocation_id": event_record["invocation_id"],
            "timestamp": parse_utc_timestamp(event_record["timestamp"]).isoformat(),
            "event_data": encode_json_text(
                event_record.get("event_data", {}),
                serializer=store._json_serializer,
            ),
        }
        return sql, params

    def _prepare_append_event_and_update_state(
        self,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
    ) -> tuple[
        datetime,
        str,
        dict[str, Any],
        tuple[str, dict[str, Any]],
        tuple[str, dict[str, Any]],
        tuple[str, dict[str, Any]],
    ]:
        cast("Any", self)._validate_event_scope(event_record, app_name, user_id, session_id)
        now = datetime.now(UTC)
        now_iso = now.isoformat()
        session_state = dict(state)
        get_stmt = self._get_session_sql_and_params(app_name, user_id, session_id)
        update_stmt = self._update_session_state_sql_and_params(
            app_name, user_id, session_id, session_state, now_iso=now_iso
        )
        event_stmt = self._append_event_sql_and_params(event_record)
        return now, now_iso, session_state, get_stmt, update_stmt, event_stmt

    @staticmethod
    def _build_updated_session(
        session_id: str,
        app_name: str,
        user_id: str,
        session_state: dict[str, Any],
        existing_row: Mapping[str, Any],
        now: datetime,
        merged_app: dict[str, Any] | None,
        merged_user: dict[str, Any] | None,
    ) -> StoredSession:
        return cast(
            "StoredSession",
            {
                "id": session_id,
                "app_name": app_name,
                "user_id": user_id,
                "state": merge_scoped_state(session_state, merged_app, merged_user),
                "create_time": parse_utc_timestamp(existing_row.get("create_time")),
                "update_time": now,
            },
        )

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
        events_table = validate_spanner_identifier(store._events_table, "events_table")
        where = "app_name = @app_name AND user_id = @user_id AND session_id = @session_id"
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id, "session_id": session_id}
        if after_timestamp is not None:
            where += " AND timestamp > @after_timestamp"
            params["after_timestamp"] = parse_utc_timestamp(after_timestamp).isoformat()
        limit_sql = " LIMIT @limit" if limit is not None else ""
        if limit is not None:
            params["limit"] = int(limit)
        sql = (
            "SELECT id, app_name, user_id, session_id, invocation_id, timestamp, event_data "
            f"FROM {events_table} WHERE {where} ORDER BY timestamp ASC{limit_sql}"
        )
        return sql, params

    def _get_app_state_sql_and_params(self, app_name: str) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._app_state_table, "app_state_table")
        return f"SELECT state FROM {table} WHERE app_name = @app_name LIMIT 1", {"app_name": app_name}

    def _upsert_app_state_sql_and_params(
        self,
        app_name: str,
        state: dict[str, Any],
        now_iso: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._app_state_table, "app_state_table")
        dialect = config_dialect(store._config)
        return self._upsert_app_state_sql(table, dialect), {
            "app_name": app_name,
            "state": encode_json_text(state, serializer=store._json_serializer),
            "update_time": now_iso or datetime.now(UTC).isoformat(),
        }

    def _get_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._user_state_table, "user_state_table")
        return (
            f"SELECT state FROM {table} WHERE app_name = @app_name AND user_id = @user_id LIMIT 1",
            {"app_name": app_name, "user_id": user_id},
        )

    def _upsert_user_state_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        now_iso: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._user_state_table, "user_state_table")
        dialect = config_dialect(store._config)
        return self._upsert_user_state_sql(table, dialect), {
            "app_name": app_name,
            "user_id": user_id,
            "state": encode_json_text(state, serializer=store._json_serializer),
            "update_time": now_iso or datetime.now(UTC).isoformat(),
        }

    def _get_metadata_sql_and_params(self, key: str) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._metadata_table, "metadata_table")
        key_col = self._metadata_key_col(config_dialect(store._config))
        return f"SELECT value FROM {table} WHERE {key_col} = @key LIMIT 1", {"key": key}

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._metadata_table, "metadata_table")
        dialect = config_dialect(store._config)
        return self._set_metadata_sql(table, dialect), {
            "key": key,
            "value": value,
            "update_time": datetime.now(UTC).isoformat(),
        }

    def _build_delete_expired_events_sql_and_params(
        self,
        before: datetime,
        app_name: str | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        events_table = validate_spanner_identifier(store._events_table, "events_table")
        where = "timestamp < @before" + (" AND app_name = @app_name" if app_name is not None else "")
        params: dict[str, Any] = {"before": parse_utc_timestamp(before).isoformat()}
        if app_name is not None:
            params["app_name"] = app_name
        return f"DELETE FROM {events_table} WHERE {where}", params

    def _build_delete_idle_sessions_sql_and_params(
        self,
        updated_before: datetime,
        app_name: str | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        sessions_table = validate_spanner_identifier(store._session_table, "session_table")
        where = "update_time < @before" + (" AND app_name = @app_name" if app_name is not None else "")
        params: dict[str, Any] = {"before": parse_utc_timestamp(updated_before).isoformat()}
        if app_name is not None:
            params["app_name"] = app_name
        return f"DELETE FROM {sessions_table} WHERE {where}", params

    def _build_delete_idle_user_states_sql_and_params(
        self,
        updated_before: datetime,
        app_name: str | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._user_state_table, "user_state_table")
        where = "update_time < @before" + (" AND app_name = @app_name" if app_name is not None else "")
        params: dict[str, Any] = {"before": parse_utc_timestamp(updated_before).isoformat()}
        if app_name is not None:
            params["app_name"] = app_name
        return f"DELETE FROM {table} WHERE {where}", params

    def _delete_before_sql_and_params(
        self, table_name: str, column_name: str, before: datetime, app_name: str | None
    ) -> tuple[str, dict[str, Any]]:
        if table_name == self._events_table:
            return self._build_delete_expired_events_sql_and_params(before, app_name)
        if table_name == self._user_state_table:
            return self._build_delete_idle_user_states_sql_and_params(before, app_name)
        return self._build_delete_idle_sessions_sql_and_params(before, app_name)

    @staticmethod
    def _driver_features(config: Any) -> dict[str, Any]:
        features = getattr(config, "driver_features", None)
        return dict(features) if isinstance(features, Mapping) else {}

    @staticmethod
    def _event_ttl_days(config: Any) -> int:
        retention_days = retention_ttl_days(adk_settings(config), "event_ttl_seconds")
        if retention_days is not None:
            return retention_days
        features = _SpannerADKSessionMixin._driver_features(config)
        raw = features.get("adk_event_ttl_days", 30)
        try:
            parsed = int(raw)
        except (TypeError, ValueError):
            return 30
        return parsed if parsed > 0 else 30

    @staticmethod
    def _metadata_key_col(dialect: Literal["googlesql", "spangres"]) -> str:
        return '"key"' if dialect == "spangres" else "`key`"

    @staticmethod
    def _build_session_ddl(
        config: Any,
        session_table: str,
        owner_id_ddl: str | None,
        *,
        shard_count: int = 0,
        table_options: str | None = None,
        ttl_days: int | None = None,
    ) -> str:
        table = validate_spanner_identifier(session_table, "session_table")
        dialect = config_dialect(config)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        options_clause = f" OPTIONS ({table_options})" if table_options else ""
        ttl_clause = row_deletion_suffix(dialect, ttl_days, "create_time")
        if dialect == "spangres":
            shard_col = (
                f"shard_id BIGINT GENERATED ALWAYS AS (mod(spanner.farm_fingerprint(id), {shard_count})) STORED, "
                if shard_count > 1
                else ""
            )
            pk = "PRIMARY KEY (shard_id, id)" if shard_count > 1 else "PRIMARY KEY (id)"
            return (
                f"CREATE TABLE IF NOT EXISTS {table} ("
                "id VARCHAR(128) NOT NULL, "
                "app_name VARCHAR(128) NOT NULL, "
                "user_id VARCHAR(128) NOT NULL, "
                f"{owner_col}"
                "state JSONB NOT NULL, "
                "create_time TIMESTAMPTZ NOT NULL, "
                "update_time TIMESTAMPTZ NOT NULL, "
                f"{shard_col}"
                f"{pk}"
                f"){ttl_clause}"
            )
        shard_col = f", shard_id INT64 AS (MOD(FARM_FINGERPRINT(id), {shard_count})) STORED" if shard_count > 1 else ""
        pk = "PRIMARY KEY (shard_id, id)" if shard_count > 1 else "PRIMARY KEY (id)"
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ("
            "id STRING(128) NOT NULL, "
            "app_name STRING(128) NOT NULL, "
            "user_id STRING(128) NOT NULL, "
            f"{owner_col}"
            "state JSON NOT NULL, "
            "create_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), "
            "update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)"
            f"{shard_col}"
            f") {pk}{options_clause}{ttl_clause}"
        )

    @staticmethod
    def _render_events_ddl(
        config: Any,
        session_table: str,
        events_table: str,
        *,
        shard_count: int = 0,
        table_options: str | None = None,
    ) -> str:
        parent = validate_spanner_identifier(session_table, "session_table")
        table = validate_spanner_identifier(events_table, "events_table")
        dialect = config_dialect(config)
        ttl_days = _SpannerADKSessionMixin._event_ttl_days(config)
        options_clause = f" OPTIONS ({table_options})" if table_options else ""
        if dialect == "spangres":
            shard_col = (
                f"shard_id BIGINT GENERATED ALWAYS AS (mod(spanner.farm_fingerprint(session_id), {shard_count})) STORED, "
                if shard_count > 1
                else ""
            )
            pk = "PRIMARY KEY (shard_id, session_id, id)" if shard_count > 1 else "PRIMARY KEY (session_id, id)"
            return (
                f"CREATE TABLE IF NOT EXISTS {table} ("
                "id VARCHAR(128) NOT NULL, "
                "app_name VARCHAR(128) NOT NULL, "
                "user_id VARCHAR(128) NOT NULL, "
                "session_id VARCHAR(128) NOT NULL, "
                "invocation_id VARCHAR(128) NOT NULL, "
                "timestamp TIMESTAMPTZ NOT NULL, "
                "event_data JSONB NOT NULL, "
                f"{shard_col}"
                f"{pk}"
                f") INTERLEAVE IN PARENT {parent} ON DELETE CASCADE "
                f"TTL INTERVAL '{ttl_days} days' ON timestamp"
            )
        shard_col = (
            f", shard_id INT64 AS (MOD(FARM_FINGERPRINT(session_id), {shard_count})) STORED" if shard_count > 1 else ""
        )
        pk = "PRIMARY KEY (shard_id, session_id, id)" if shard_count > 1 else "PRIMARY KEY (session_id, id)"
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ("
            "id STRING(128) NOT NULL, "
            "app_name STRING(128) NOT NULL, "
            "user_id STRING(128) NOT NULL, "
            "session_id STRING(128) NOT NULL, "
            "invocation_id STRING(128) NOT NULL, "
            "timestamp TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), "
            "event_data JSON NOT NULL"
            f"{shard_col}"
            f") {pk}, "
            f"INTERLEAVE IN PARENT {parent} ON DELETE CASCADE, "
            f"ROW DELETION POLICY (OLDER_THAN(timestamp, INTERVAL {ttl_days} DAY)){options_clause}"
        )

    @staticmethod
    def _build_app_state_ddl(config: Any, table_name: str) -> str:
        table = validate_spanner_identifier(table_name, "app_state_table")
        dialect = config_dialect(config)
        if dialect == "spangres":
            return (
                f"CREATE TABLE IF NOT EXISTS {table} ("
                "app_name VARCHAR(128) NOT NULL, "
                "state JSONB NOT NULL, "
                "update_time TIMESTAMPTZ NOT NULL, "
                "PRIMARY KEY (app_name)"
                ")"
            )
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ("
            "app_name STRING(128) NOT NULL, "
            "state JSON NOT NULL, "
            "update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)"
            ") PRIMARY KEY (app_name)"
        )

    @staticmethod
    def _build_user_state_ddl(config: Any, table_name: str) -> str:
        table = validate_spanner_identifier(table_name, "user_state_table")
        dialect = config_dialect(config)
        if dialect == "spangres":
            return (
                f"CREATE TABLE IF NOT EXISTS {table} ("
                "app_name VARCHAR(128) NOT NULL, "
                "user_id VARCHAR(128) NOT NULL, "
                "state JSONB NOT NULL, "
                "update_time TIMESTAMPTZ NOT NULL, "
                "PRIMARY KEY (app_name, user_id)"
                ")"
            )
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ("
            "app_name STRING(128) NOT NULL, "
            "user_id STRING(128) NOT NULL, "
            "state JSON NOT NULL, "
            "update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)"
            ") PRIMARY KEY (app_name, user_id)"
        )

    @staticmethod
    def _render_metadata_ddl(config: Any, table_name: str) -> str:
        table = validate_spanner_identifier(table_name, "metadata_table")
        dialect = config_dialect(config)
        key_col = _SpannerADKSessionMixin._metadata_key_col(dialect)
        if dialect == "spangres":
            return (
                f"CREATE TABLE IF NOT EXISTS {table} ("
                f"{key_col} VARCHAR(256) NOT NULL, "
                "value TEXT NOT NULL, "
                "update_time TIMESTAMPTZ NOT NULL, "
                f"PRIMARY KEY ({key_col})"
                ")"
            )
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ("
            f"{key_col} STRING(256) NOT NULL, "
            "value STRING(MAX) NOT NULL, "
            "update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)"
            f") PRIMARY KEY ({key_col})"
        )

    @staticmethod
    def _row_to_stored_session(
        row: Mapping[str, Any],
        *,
        deserializer: Callable[[str], Any] = decode_json,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        session_state = decode_json_dict(row.get("state"), deserializer=deserializer)
        if merge_scopes:
            session_state = merge_scoped_state(session_state, app_state, user_state)
        return cast(
            "StoredSession",
            {
                "id": str(row.get("id") or ""),
                "app_name": str(row.get("app_name") or ""),
                "user_id": str(row.get("user_id") or ""),
                "state": session_state,
                "create_time": parse_utc_timestamp(row.get("create_time")),
                "update_time": parse_utc_timestamp(row.get("update_time")),
            },
        )

    @staticmethod
    def _row_to_stored_event(
        row: Mapping[str, Any],
        *,
        deserializer: Callable[[str], Any] = decode_json,
    ) -> StoredEvent:
        event_data = decode_json_dict(row.get("event_data"), deserializer=deserializer)
        if not event_data and row.get("event_json") is not None:
            event_data = decode_json_dict(row.get("event_json"), deserializer=deserializer)
        return cast(
            "StoredEvent",
            {
                "id": str(row.get("id") or ""),
                "app_name": str(row.get("app_name") or ""),
                "user_id": str(row.get("user_id") or ""),
                "session_id": str(row.get("session_id") or ""),
                "invocation_id": str(row.get("invocation_id") or ""),
                "timestamp": parse_utc_timestamp(row.get("timestamp")),
                "event_data": event_data,
            },
        )

    @staticmethod
    def _upsert_app_state_sql(
        table: str,
        dialect: Literal["googlesql", "spangres"],
    ) -> str:
        if dialect == "spangres":
            return (
                f"INSERT INTO {table} (app_name, state, update_time) "
                "VALUES (@app_name, CAST(@state AS JSONB), @update_time) "
                "ON CONFLICT (app_name) DO UPDATE SET state = EXCLUDED.state, update_time = EXCLUDED.update_time"
            )
        return (
            f"MERGE INTO {table} AS target "
            "USING (SELECT @app_name AS app_name, PARSE_JSON(@state) AS state, @update_time AS update_time) AS source "
            "ON target.app_name = source.app_name "
            "WHEN MATCHED THEN UPDATE SET state = source.state, update_time = source.update_time "
            "WHEN NOT MATCHED THEN INSERT (app_name, state, update_time) "
            "VALUES (source.app_name, source.state, source.update_time)"
        )

    @staticmethod
    def _upsert_user_state_sql(
        table: str,
        dialect: Literal["googlesql", "spangres"],
    ) -> str:
        if dialect == "spangres":
            return (
                f"INSERT INTO {table} (app_name, user_id, state, update_time) "
                "VALUES (@app_name, @user_id, CAST(@state AS JSONB), @update_time) "
                "ON CONFLICT (app_name, user_id) DO UPDATE SET state = EXCLUDED.state, update_time = EXCLUDED.update_time"
            )
        return (
            f"MERGE INTO {table} AS target "
            "USING (SELECT @app_name AS app_name, @user_id AS user_id, PARSE_JSON(@state) AS state, "
            "@update_time AS update_time) AS source "
            "ON target.app_name = source.app_name AND target.user_id = source.user_id "
            "WHEN MATCHED THEN UPDATE SET state = source.state, update_time = source.update_time "
            "WHEN NOT MATCHED THEN INSERT (app_name, user_id, state, update_time) "
            "VALUES (source.app_name, source.user_id, source.state, source.update_time)"
        )

    @staticmethod
    def _set_metadata_sql(
        table: str,
        dialect: Literal["googlesql", "spangres"],
    ) -> str:
        key_col = _SpannerADKSessionMixin._metadata_key_col(dialect)
        if dialect == "spangres":
            return (
                f"INSERT INTO {table} ({key_col}, value, update_time) "
                "VALUES (@key, @value, @update_time) "
                f"ON CONFLICT ({key_col}) DO UPDATE SET value = EXCLUDED.value, update_time = EXCLUDED.update_time"
            )
        return (
            f"MERGE INTO {table} AS target "
            f"USING (SELECT @key AS {key_col}, @value AS value, @update_time AS update_time) AS source "
            f"ON target.{key_col} = source.{key_col} "
            "WHEN MATCHED THEN UPDATE SET value = source.value, update_time = source.update_time "
            f"WHEN NOT MATCHED THEN INSERT ({key_col}, value, update_time) "
            f"VALUES (source.{key_col}, source.value, source.update_time)"
        )

    @staticmethod
    def _extract_session_store_options(config: Any) -> tuple[int, str | None, str | None, int | None]:
        adk = adk_settings(config)
        raw_shard = adk.get("shard_count")
        shard_count = int(raw_shard) if isinstance(raw_shard, int) and raw_shard > 0 else 0
        return (
            shard_count,
            cast("str | None", adk.get("session_table_options")),
            cast("str | None", adk.get("events_table_options")),
            retention_ttl_days(adk, "session_ttl_seconds"),
        )


class SpannerSyncADKStore(_SpannerADKSessionMixin, AdapterSyncADKStore):
    """Cloud Spanner synchronous ADK session and event store using lock-free snapshots for reads."""

    __slots__ = (
        "_events_table_options",
        "_session_table_options",
        "_session_ttl_days",
        "_shard_count",
    )

    def __init__(self, config: SpannerSyncConfig, *, read_config: SpannerSyncConfig | None = None) -> None:
        """Initialize the synchronous Cloud Spanner ADK store."""
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create all Spanner ADK tables inside a writable session."""
        with self._config.provide_session(transaction=False) as driver:
            for ddl in self.ddl_statements():
                driver.execute(ddl)

    def get_session(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        *,
        renew_for: int | timedelta | None = None,
    ) -> StoredSession | None:
        """Load an ADK session via a lock-free ``ReadOnly`` snapshot."""
        if self._is_renewal_requested(renew_for):
            touch_sql, touch_params = self._build_touch_session_sql_and_params(app_name, user_id, session_id)
            with self._config.provide_session(transaction=True) as driver:
                driver.execute(touch_sql, touch_params)
        sql, params = self._get_session_sql_and_params(app_name, user_id, session_id)
        try:
            with self._provide_replica_session(
                primary=renew_for is not None, transaction=False, read_only=True
            ) as driver:
                row = driver.select_one_or_none(sql, params)
        except Exception as exc:
            if self._is_table_missing(exc):
                return None
            raise
        return self._decode_session_row(row) if row is not None else None

    def append_event(self, event_record: StoredEvent) -> None:
        """Append an ADK event row inside a ``ReadWrite`` transaction."""
        sql, params = self._append_event_sql_and_params(event_record)
        with self._config.provide_session(transaction=True) as driver:
            driver.execute(sql, params)

    def append_event_and_update_state(
        self,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Atomically append an event and update session, app, and user state deltas in one transaction."""
        now, now_iso, session_state, (get_sql, get_params), (update_sql, update_params), (event_sql, event_params) = (
            self._prepare_append_event_and_update_state(event_record, app_name, user_id, session_id, state)
        )
        with self._config.provide_session(transaction=True) as driver:
            existing_row = driver.select_one_or_none(get_sql, get_params)
            if existing_row is None:
                msg = f"Session {session_id} not found during append_event_and_update_state."
                raise ValueError(msg)
            driver.execute(update_sql, update_params)
            driver.execute(event_sql, event_params)
            merged_app = (
                self._merge_app_state_delta_sync(driver, app_name, app_state_delta, now_iso)
                if app_state_delta
                else None
            )
            merged_user = (
                self._merge_user_state_delta_sync(driver, app_name, user_id, user_state_delta, now_iso)
                if user_state_delta
                else None
            )
        return self._build_updated_session(
            session_id, app_name, user_id, session_state, existing_row, now, merged_app, merged_user
        )

    @returns_when_table_missing(list)
    def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None = None,
        limit: int | None = None,
    ) -> list[StoredEvent]:
        """Fetch chronological ADK events for a session via a lock-free snapshot."""
        built = self._build_get_events_sql_and_params(app_name, user_id, session_id, after_timestamp, limit)
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False, transaction=False, read_only=True) as driver:
            rows = driver.select(sql, params)
        return [self._decode_event_row(row) for row in rows]

    def _provide_state_read_session_sync(self) -> AbstractContextManager[Any]:
        return self._provide_replica_session(primary=False, **self._read_session_kwargs_map)

    def _merge_app_state_delta_sync(
        self,
        driver: Any,
        app_name: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        existing = self._select_state_with_driver_sync(driver, *self._get_app_state_sql_and_params(app_name)) or {}
        merged = {**existing, **delta}
        sql, params = self._upsert_app_state_sql_and_params(app_name, merged, now_iso=str(now))
        driver.execute(sql, params)
        return merged

    def _merge_user_state_delta_sync(
        self,
        driver: Any,
        app_name: str,
        user_id: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        existing = (
            self._select_state_with_driver_sync(driver, *self._get_user_state_sql_and_params(app_name, user_id)) or {}
        )
        merged = {**existing, **delta}
        sql, params = self._upsert_user_state_sql_and_params(app_name, user_id, merged, now_iso=str(now))
        driver.execute(sql, params)
        return merged


class SpannerAsyncADKStore(_SpannerADKSessionMixin, AdapterAsyncADKStore):
    """Cloud Spanner asynchronous ADK session and event store using lock-free snapshots for reads."""

    __slots__ = (
        "_events_table_options",
        "_session_table_options",
        "_session_ttl_days",
        "_shard_count",
    )

    def __init__(self, config: SpannerAsyncConfig, *, read_config: SpannerAsyncConfig | None = None) -> None:
        """Initialize the asynchronous Cloud Spanner ADK store."""
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        """Create all Spanner ADK tables asynchronously."""
        async with self._config.provide_session(transaction=False) as driver:
            for ddl in self.ddl_statements():
                await driver.execute(ddl)

    async def get_session(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        *,
        renew_for: int | timedelta | None = None,
    ) -> StoredSession | None:
        """Load an ADK session asynchronously via a lock-free ``ReadOnly`` snapshot."""
        if self._is_renewal_requested(renew_for):
            touch_sql, touch_params = self._build_touch_session_sql_and_params(app_name, user_id, session_id)
            async with self._config.provide_session(transaction=True) as driver:
                await driver.execute(touch_sql, touch_params)
        sql, params = self._get_session_sql_and_params(app_name, user_id, session_id)
        try:
            async with self._provide_replica_session(
                primary=renew_for is not None, transaction=False, read_only=True
            ) as driver:
                row = await driver.select_one_or_none(sql, params)
        except Exception as exc:
            if self._is_table_missing(exc):
                return None
            raise
        return self._decode_session_row(row) if row is not None else None

    async def append_event(self, event_record: StoredEvent) -> None:
        """Append an ADK event row asynchronously."""
        sql, params = self._append_event_sql_and_params(event_record)
        async with self._config.provide_session(transaction=True) as driver:
            await driver.execute(sql, params)

    async def append_event_and_update_state(
        self,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Atomically append an event and update session, app, and user state deltas asynchronously."""
        now, now_iso, session_state, (get_sql, get_params), (update_sql, update_params), (event_sql, event_params) = (
            self._prepare_append_event_and_update_state(event_record, app_name, user_id, session_id, state)
        )
        async with self._config.provide_session(transaction=True) as driver:
            existing_row = await driver.select_one_or_none(get_sql, get_params)
            if existing_row is None:
                msg = f"Session {session_id} not found during append_event_and_update_state."
                raise ValueError(msg)
            await driver.execute(update_sql, update_params)
            await driver.execute(event_sql, event_params)
            merged_app = (
                await self._merge_app_state_delta_async(driver, app_name, app_state_delta, now_iso)
                if app_state_delta
                else None
            )
            merged_user = (
                await self._merge_user_state_delta_async(driver, app_name, user_id, user_state_delta, now_iso)
                if user_state_delta
                else None
            )
        return self._build_updated_session(
            session_id, app_name, user_id, session_state, existing_row, now, merged_app, merged_user
        )

    @returns_when_table_missing_async(list)
    async def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None = None,
        limit: int | None = None,
    ) -> list[StoredEvent]:
        """Fetch chronological ADK events asynchronously via a lock-free snapshot."""
        built = self._build_get_events_sql_and_params(app_name, user_id, session_id, after_timestamp, limit)
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False, transaction=False, read_only=True) as driver:
            rows = await driver.select(sql, params)
        return [self._decode_event_row(row) for row in rows]

    def _provide_state_read_session_async(self) -> AbstractAsyncContextManager[Any]:
        return self._provide_replica_session(primary=False, **self._read_session_kwargs_map)

    async def _merge_app_state_delta_async(
        self,
        driver: Any,
        app_name: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        existing = (
            await self._select_state_with_driver_async(driver, *self._get_app_state_sql_and_params(app_name)) or {}
        )
        merged = {**existing, **delta}
        sql, params = self._upsert_app_state_sql_and_params(app_name, merged, now_iso=str(now))
        await driver.execute(sql, params)
        return merged

    async def _merge_user_state_delta_async(
        self,
        driver: Any,
        app_name: str,
        user_id: str,
        delta: Mapping[str, Any],
        now: Any,
    ) -> dict[str, Any]:
        existing = (
            await self._select_state_with_driver_async(driver, *self._get_user_state_sql_and_params(app_name, user_id))
            or {}
        )
        merged = {**existing, **delta}
        sql, params = self._upsert_user_state_sql_and_params(app_name, user_id, merged, now_iso=str(now))
        await driver.execute(sql, params)
        return merged
