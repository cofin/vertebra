"""Shared template-method ADK session and event store bases for SQLSpec adapters."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.extensions.adk import BaseAsyncADKStore, BaseSyncADKStore, StoredEvent, StoredSession

from vertebra.extensions.sqlspec._adk._exec import (
    ADKCreateSessionPlan,
    ADKParams,
    ADKRowWritePlan,
    ReturningStatement,
    WriteThenSelectStatements,
    _ADKAdapterHooksMixin,
    adk_bind_args,
    decode_json_dict,
    implicit_write_tx_async,
    implicit_write_tx_sync,
    is_renewal_requested,
    returns_when_table_missing,
    returns_when_table_missing_async,
    rows_affected,
    validate_event_scope,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.extensions.adk import SessionOrderBy
    from sqlspec.extensions.adk.converters import merge_scoped_state
else:
    _converters_mod = ensure_module("sqlspec.extensions.adk.converters", package="google-adk")
    merge_scoped_state = _converters_mod.merge_scoped_state

__all__ = (
    "AdapterAsyncADKStore",
    "AdapterSyncADKStore",
    "merge_scoped_state",
)

_logger = logging.getLogger(__name__)


class _ADKSessionStoreCore(_ADKAdapterHooksMixin):
    """Shared non-I/O hooks, statement plans, validation, and decoders for ADK session stores."""

    __slots__ = ()

    _reverse_limited_events: ClassVar[bool] = True
    _ignore_missing_on_delete_session: ClassVar[bool] = False
    _session_not_found_template: ClassVar[str] = "Session {session_id} not found during append_event_and_update_state."
    _session_reload_failed_template: ClassVar[str] = "Failed to reload newly created ADK session {session_id!r}"

    def _build_sessions_ddl(self, *args: Any, **kwargs: Any) -> str:
        raise NotImplementedError

    def _build_events_ddl(self, *args: Any, **kwargs: Any) -> str:
        raise NotImplementedError

    def _build_app_states_ddl(self, *args: Any, **kwargs: Any) -> str:
        raise NotImplementedError

    def _build_user_states_ddl(self, *args: Any, **kwargs: Any) -> str:
        raise NotImplementedError

    def _build_metadata_ddl(self) -> str:
        raise NotImplementedError

    def _decode_session_row(
        self,
        row: Any,
        *,
        app_state: dict[str, Any] | None = None,
        user_state: dict[str, Any] | None = None,
        merge_scopes: bool = False,
    ) -> StoredSession:
        raise NotImplementedError

    def _decode_event_row(self, row: Any) -> StoredEvent:
        raise NotImplementedError

    def _decode_event_rows(self, rows: list[Any], limit: int | None) -> list[StoredEvent]:
        if limit is not None and self._reverse_limited_events:
            rows = list(reversed(rows))
        return [self._decode_event_row(row) for row in rows]

    def _decode_metadata_row(self, row: Any) -> str | None:
        if row is None:
            return None
        val = self._row_field(row, "value", 0)
        return str(val) if val is not None else None

    def _decode_state_value(self, raw: Any) -> dict[str, Any] | None:
        return decode_json_dict(raw, deserializer=self._json_deserializer)

    def _encode_session_timestamp(self, dt: datetime) -> Any:
        return dt

    def _roundtrip_session_timestamp(self, encoded: Any, fallback: datetime) -> datetime:
        return fallback

    def _resolve_created_session(
        self,
        row: Any | None,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        stored_time: datetime,
        app_state: dict[str, Any] | None,
        user_state: dict[str, Any] | None,
    ) -> StoredSession | None:
        if row is not None:
            return self._decode_session_row(
                row,
                app_state=app_state,
                user_state=user_state,
                merge_scopes=True,
            )
        return self._synthesize_created_session(
            session_id, app_name, user_id, state, stored_time, app_state, user_state
        )

    def _synthesize_created_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        stored_time: datetime,
        app_state: dict[str, Any] | None,
        user_state: dict[str, Any] | None,
    ) -> StoredSession | None:
        return None

    @staticmethod
    def _validate_event_scope(event_record: StoredEvent, app_name: str, user_id: str, session_id: str) -> None:
        validate_event_scope(event_record, app_name, user_id, session_id)

    def _create_session_plan(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: Mapping[str, Any],
        owner_id: Any | None,
        now: Any,
    ) -> ADKCreateSessionPlan:
        raise NotImplementedError

    def _get_session_sql_and_params(self, app_name: str, user_id: str, session_id: str) -> tuple[str, ADKParams]:
        raise NotImplementedError

    def _get_session_renew_plan(self, app_name: str, user_id: str, session_id: str, now: Any) -> ADKRowWritePlan:
        raise NotImplementedError

    def _update_session_state_sql_and_params(
        self, app_name: str, user_id: str, session_id: str, state: dict[str, Any]
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _list_sessions_sql_and_params(
        self,
        app_name: str,
        user_id: str | None,
        *args: Any,
        **kwargs: Any,
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]] | None:
        raise NotImplementedError

    def _get_events_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: datetime | None,
        limit: int | None,
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _delete_session_sqls_and_params(
        self, app_name: str, user_id: str, session_id: str
    ) -> Sequence[tuple[str, Sequence[Any] | Mapping[str, Any]]]:
        raise NotImplementedError

    def _append_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _append_event_update_plan(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        state: Mapping[str, Any],
        now: Any,
    ) -> ADKRowWritePlan:
        raise NotImplementedError

    def _insert_event_sql_and_params(self, event_record: StoredEvent) -> tuple[str, ADKParams]:
        raise NotImplementedError

    def _delete_before_sql_and_params(
        self, table_name: str, column_name: str, before: datetime, app_name: str | None, /
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _get_app_state_sql_and_params(self, app_name: str) -> tuple[str, ADKParams]:
        raise NotImplementedError

    def _upsert_app_state_sql_and_params(
        self, app_name: str, state: dict[str, Any]
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _get_user_state_sql_and_params(self, app_name: str, user_id: str) -> tuple[str, ADKParams]:
        raise NotImplementedError

    def _upsert_user_state_sql_and_params(
        self, app_name: str, user_id: str, state: dict[str, Any]
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _get_metadata_sql_and_params(self, key: str) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _set_metadata_sql_and_params(self, key: str, value: str) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError


class AdapterSyncADKStore(_ADKSessionStoreCore, BaseSyncADKStore[Any]):
    """Shared synchronous template-method ADK session and event store."""

    __slots__ = ("_json_deserializer", "_json_serializer")

    def __init__(self, config: Any, *, read_config: Any | None = None) -> None:
        """Initialize the synchronous ADK session store and resolve JSON codecs."""
        super().__init__(config, read_config=read_config)
        self._init_common(config)

    def create_tables(self) -> None:
        """Create ADK session, event, scoped state, and metadata tables idempotently."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute_script(self._sessions_table_ddl())
            driver.execute_script(self._events_table_ddl())
            driver.execute_script(self._app_states_table_ddl())
            driver.execute_script(self._user_states_table_ddl())
            driver.execute_script(self._metadata_table_ddl())
            self._commit_sync(driver)

    def create_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None = None,
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Create a new ADK session and atomically apply optional scoped state deltas."""
        now = datetime.now(UTC)
        encoded_now = self._encode_session_timestamp(now)
        stored_time = self._roundtrip_session_timestamp(encoded_now, now)
        plan = self._create_session_plan(session_id, app_name, user_id, state, owner_id, encoded_now)
        row: Any | None = None
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            with self._begin_session_write_sync(driver):
                if isinstance(plan, ReturningStatement):
                    row = driver.select_one_or_none(plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params))
                elif isinstance(plan, WriteThenSelectStatements):
                    driver.execute(plan.write_sql, *adk_bind_args(plan.write_params, unpack=self._unpack_params))
                    row = driver.select_one_or_none(
                        plan.select_sql, *adk_bind_args(plan.select_params, unpack=self._unpack_params)
                    )
                    if row is None:
                        msg = self._session_reload_failed_template.format(session_id=session_id)
                        raise RuntimeError(msg)
                else:
                    driver.execute(plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params))
                resolved_app = (
                    self._merge_app_state_delta_sync(driver, app_name, app_state_delta, encoded_now)
                    if app_state_delta
                    else self._select_state_with_driver_sync(driver, *self._get_app_state_sql_and_params(app_name))
                )
                resolved_user = (
                    self._merge_user_state_delta_sync(driver, app_name, user_id, user_state_delta, encoded_now)
                    if user_state_delta
                    else self._select_state_with_driver_sync(
                        driver, *self._get_user_state_sql_and_params(app_name, user_id)
                    )
                )
        resolved = self._resolve_created_session(
            row, session_id, app_name, user_id, state, stored_time, resolved_app, resolved_user
        )
        if resolved is not None:
            return resolved
        created = self._reload_created_session_sync(app_name, user_id, session_id)
        if created is None:
            msg = self._session_reload_failed_template.format(session_id=session_id)
            raise RuntimeError(msg)
        created["state"] = merge_scoped_state(created["state"], resolved_app, resolved_user)
        return created

    @returns_when_table_missing(None)
    def get_session(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        *,
        renew_for: int | timedelta | None = None,
    ) -> StoredSession | None:
        """Fetch an ADK session by composite key, optionally renewing ``update_time``."""
        should_renew = is_renewal_requested(renew_for)
        encoded_now = self._encode_session_timestamp(datetime.now(UTC)) if should_renew else None
        with self._provide_replica_session(primary=renew_for is not None, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            if should_renew:
                plan = self._get_session_renew_plan(app_name, user_id, session_id, encoded_now)
                if isinstance(plan, ReturningStatement):
                    row = driver.select_one_or_none(plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params))
                    self._commit_sync(driver)
                else:
                    driver.execute(plan.write_sql, *adk_bind_args(plan.write_params, unpack=self._unpack_params))
                    self._commit_sync(driver)
                    row = driver.select_one_or_none(
                        plan.select_sql, *adk_bind_args(plan.select_params, unpack=self._unpack_params)
                    )
            else:
                sql, params = self._get_session_sql_and_params(app_name, user_id, session_id)
                row = driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
            return self._decode_session_row(row) if row is not None else None

    def update_session_state(self, app_name: str, user_id: str, session_id: str, state: dict[str, Any]) -> None:
        """Update JSON session state for a single ADK session."""
        sql, params = self._update_session_state_sql_and_params(app_name, user_id, session_id, state)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)

    @returns_when_table_missing(list)
    def list_sessions(
        self,
        app_name: str,
        user_id: str | None = None,
        *,
        order_by: SessionOrderBy = "update_time",
        descending: bool = True,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[StoredSession]:
        """List ADK sessions with validated sort order, limit, and offset."""
        built = self._list_sessions_sql_and_params(
            app_name, user_id, order_by=order_by, descending=descending, limit=limit, offset=offset
        )
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [self._decode_session_row(row) for row in rows]

    def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete an ADK session row (and cascading/explicit events per dialect)."""
        steps = self._delete_session_sqls_and_params(app_name, user_id, session_id)
        try:
            with self._config.provide_session(**self._write_session_kwargs_map) as driver:
                self._prepare_driver_sync(driver)
                for sql, params in steps:
                    driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
                self._commit_sync(driver)
        except Exception as exc:
            if self._is_table_missing(exc) and self._ignore_missing_on_delete_session:
                return
            raise

    def append_event(self, event_record: StoredEvent) -> None:
        """Append a single ADK event row after verifying the target session exists."""
        sql, params = self._append_event_sql_and_params(event_record)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            res = driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            if rows_affected(res) <= 0:
                msg = (
                    f"Session {event_record['session_id']} not found "
                    f"for app={event_record['app_name']!r}, user={event_record['user_id']!r}"
                )
                exc = ValueError(msg)
                try:
                    driver.rollback()
                except Exception as rb_exc:
                    _logger.debug("Sync ADK session rollback failed", exc_info=True)
                    exc.add_note(f"rollback failed: {rb_exc!r}")
                raise exc
            self._commit_sync(driver)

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
        """Atomically append an event, update session state, and apply scoped deltas."""
        self._validate_event_scope(event_record, app_name, user_id, session_id)
        encoded_now = self._encode_session_timestamp(datetime.now(UTC))
        plan = self._append_event_update_plan(app_name, user_id, session_id, state, encoded_now)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            with self._begin_session_write_sync(driver):
                if isinstance(plan, ReturningStatement):
                    row = driver.select_one_or_none(plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params))
                else:
                    driver.execute(plan.write_sql, *adk_bind_args(plan.write_params, unpack=self._unpack_params))
                    row = driver.select_one_or_none(
                        plan.select_sql, *adk_bind_args(plan.select_params, unpack=self._unpack_params)
                    )
                if row is None:
                    msg = self._session_not_found_template.format(session_id=session_id)
                    raise ValueError(msg)
                self._insert_event_with_driver_sync(driver, event_record)
                merged_app = (
                    self._merge_app_state_delta_sync(driver, app_name, app_state_delta, encoded_now)
                    if app_state_delta
                    else None
                )
                merged_user = (
                    self._merge_user_state_delta_sync(driver, app_name, user_id, user_state_delta, encoded_now)
                    if user_state_delta
                    else None
                )
        return self._decode_session_row(
            row,
            app_state=merged_app,
            user_state=merged_user,
            merge_scopes=True,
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
        """Retrieve ADK events for a session ordered chronologically."""
        if limit == 0:
            return []
        sql, params = self._get_events_sql_and_params(app_name, user_id, session_id, after_timestamp, limit)
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._decode_event_rows(rows, limit)

    def delete_expired_events(self, before: datetime, app_name: str | None = None) -> int:
        """Delete events older than ``before``, optionally restricted to one app."""
        return self._delete_before_sync(self._events_table, "timestamp", before, app_name)

    def delete_idle_user_states(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Delete user state rows whose ``update_time`` is older than ``updated_before``."""
        return self._delete_before_sync(self._user_state_table, "update_time", updated_before, app_name)

    def delete_idle_sessions(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Delete sessions whose ``update_time`` is older than ``updated_before``."""
        return self._delete_before_sync(self._session_table, "update_time", updated_before, app_name)

    @returns_when_table_missing(None)
    def get_app_state(self, app_name: str) -> dict[str, Any] | None:
        """Fetch app-scoped ADK state for ``app_name``."""
        sql, params = self._get_app_state_sql_and_params(app_name)
        with self._provide_state_read_session_sync() as driver:
            self._prepare_driver_sync(driver)
            return self._select_state_with_driver_sync(driver, sql, params)

    def upsert_app_state(self, app_name: str, state: dict[str, Any]) -> None:
        """Upsert app-scoped ADK state."""
        sql, params = self._upsert_app_state_sql_and_params(app_name, state)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)

    @returns_when_table_missing(None)
    def get_user_state(self, app_name: str, user_id: str) -> dict[str, Any] | None:
        """Fetch user-scoped ADK state for ``(app_name, user_id)``."""
        sql, params = self._get_user_state_sql_and_params(app_name, user_id)
        with self._provide_state_read_session_sync() as driver:
            self._prepare_driver_sync(driver)
            return self._select_state_with_driver_sync(driver, sql, params)

    def upsert_user_state(self, app_name: str, user_id: str, state: dict[str, Any]) -> None:
        """Upsert user-scoped ADK state."""
        sql, params = self._upsert_user_state_sql_and_params(app_name, user_id, state)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)

    @returns_when_table_missing(None)
    def get_metadata(self, key: str) -> str | None:
        """Return a metadata value from ``adk_internal_metadata`` or ``None`` if absent."""
        sql, params = self._get_metadata_sql_and_params(key)
        with self._config.provide_session(**self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            row = driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_metadata_row(row)

    def set_metadata(self, key: str, value: str) -> None:
        """Upsert a metadata key-value entry."""
        sql, params = self._set_metadata_sql_and_params(key, value)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)

    def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl()

    def _events_table_ddl(self) -> str:
        return self._build_events_ddl()

    def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl()

    def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl()

    def _metadata_table_ddl(self) -> str:
        return self._build_metadata_ddl()

    @returns_when_table_missing(0)
    def _delete_before_sync(self, table_name: str, column_name: str, before: datetime, app_name: str | None) -> int:
        sql, params = self._delete_before_sql_and_params(table_name, column_name, before, app_name)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            res = driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)
            return rows_affected(res)

    def _begin_session_write_sync(self, driver: Any) -> AbstractContextManager[None]:
        return implicit_write_tx_sync(driver, self._commit_sync)

    def _provide_state_read_session_sync(self) -> AbstractContextManager[Any]:
        return cast("AbstractContextManager[Any]", self._config.provide_session(**self._read_session_kwargs_map))

    @returns_when_table_missing(None)
    def _select_state_with_driver_sync(
        self,
        driver: Any,
        sql: str,
        params: ADKParams,
    ) -> dict[str, Any] | None:
        row = driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        if row is None:
            return None
        return self._decode_state_value(self._row_field(row, "state", 0))

    def _reload_created_session_sync(self, app_name: str, user_id: str, session_id: str) -> StoredSession | None:
        return self.get_session(app_name, user_id, session_id)

    def _insert_event_with_driver_sync(self, driver: Any, event_record: StoredEvent) -> None:
        sql, params = self._insert_event_sql_and_params(event_record)
        driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))

    def _merge_app_state_delta_sync(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        raise NotImplementedError

    def _merge_user_state_delta_sync(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        raise NotImplementedError


class AdapterAsyncADKStore(_ADKSessionStoreCore, BaseAsyncADKStore[Any]):
    """Shared asynchronous template-method ADK session and event store."""

    __slots__ = ("_json_deserializer", "_json_serializer")

    def __init__(self, config: Any, *, read_config: Any | None = None) -> None:
        """Initialize the asynchronous ADK session store and resolve JSON codecs."""
        super().__init__(config, read_config=read_config)
        self._init_common(config)

    async def create_tables(self) -> None:
        """Asynchronously create ADK session, event, scoped state, and metadata tables idempotently."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute_script(await self._sessions_table_ddl())
            await driver.execute_script(await self._events_table_ddl())
            await driver.execute_script(await self._app_states_table_ddl())
            await driver.execute_script(await self._user_states_table_ddl())
            await driver.execute_script(await self._metadata_table_ddl())
            await self._commit_async(driver)

    async def create_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None = None,
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Asynchronously create a new ADK session and atomically apply optional scoped state deltas."""
        now = datetime.now(UTC)
        encoded_now = self._encode_session_timestamp(now)
        stored_time = self._roundtrip_session_timestamp(encoded_now, now)
        plan = self._create_session_plan(session_id, app_name, user_id, state, owner_id, encoded_now)
        row: Any | None = None
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            async with self._begin_session_write_async(driver):
                if isinstance(plan, ReturningStatement):
                    row = await driver.select_one_or_none(
                        plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params)
                    )
                elif isinstance(plan, WriteThenSelectStatements):
                    await driver.execute(plan.write_sql, *adk_bind_args(plan.write_params, unpack=self._unpack_params))
                    row = await driver.select_one_or_none(
                        plan.select_sql, *adk_bind_args(plan.select_params, unpack=self._unpack_params)
                    )
                    if row is None:
                        msg = self._session_reload_failed_template.format(session_id=session_id)
                        raise RuntimeError(msg)
                else:
                    await driver.execute(plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params))
                resolved_app = (
                    await self._merge_app_state_delta_async(driver, app_name, app_state_delta, encoded_now)
                    if app_state_delta
                    else await self._select_state_with_driver_async(
                        driver, *self._get_app_state_sql_and_params(app_name)
                    )
                )
                resolved_user = (
                    await self._merge_user_state_delta_async(driver, app_name, user_id, user_state_delta, encoded_now)
                    if user_state_delta
                    else await self._select_state_with_driver_async(
                        driver, *self._get_user_state_sql_and_params(app_name, user_id)
                    )
                )
        resolved = self._resolve_created_session(
            row, session_id, app_name, user_id, state, stored_time, resolved_app, resolved_user
        )
        if resolved is not None:
            return resolved
        created = await self._reload_created_session_async(app_name, user_id, session_id)
        if created is None:
            msg = self._session_reload_failed_template.format(session_id=session_id)
            raise RuntimeError(msg)
        created["state"] = merge_scoped_state(created["state"], resolved_app, resolved_user)
        return created

    @returns_when_table_missing_async(None)
    async def get_session(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        *,
        renew_for: int | timedelta | None = None,
    ) -> StoredSession | None:
        """Asynchronously fetch an ADK session by composite key, optionally renewing ``update_time``."""
        should_renew = is_renewal_requested(renew_for)
        encoded_now = self._encode_session_timestamp(datetime.now(UTC)) if should_renew else None
        async with self._provide_replica_session(
            primary=renew_for is not None, **self._read_session_kwargs_map
        ) as driver:
            await self._prepare_driver_async(driver)
            if should_renew:
                plan = self._get_session_renew_plan(app_name, user_id, session_id, encoded_now)
                if isinstance(plan, ReturningStatement):
                    row = await driver.select_one_or_none(
                        plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params)
                    )
                    await self._commit_async(driver)
                else:
                    await driver.execute(plan.write_sql, *adk_bind_args(plan.write_params, unpack=self._unpack_params))
                    await self._commit_async(driver)
                    row = await driver.select_one_or_none(
                        plan.select_sql, *adk_bind_args(plan.select_params, unpack=self._unpack_params)
                    )
            else:
                sql, params = self._get_session_sql_and_params(app_name, user_id, session_id)
                row = await driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
            return self._decode_session_row(row) if row is not None else None

    async def update_session_state(self, app_name: str, user_id: str, session_id: str, state: dict[str, Any]) -> None:
        """Asynchronously update JSON session state for a single ADK session."""
        sql, params = self._update_session_state_sql_and_params(app_name, user_id, session_id, state)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)

    @returns_when_table_missing_async(list)
    async def list_sessions(
        self,
        app_name: str,
        user_id: str | None = None,
        *,
        order_by: SessionOrderBy = "update_time",
        descending: bool = True,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[StoredSession]:
        """Asynchronously list ADK sessions with validated sort order, limit, and offset."""
        built = self._list_sessions_sql_and_params(
            app_name, user_id, order_by=order_by, descending=descending, limit=limit, offset=offset
        )
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [self._decode_session_row(row) for row in rows]

    async def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Asynchronously delete an ADK session row (and cascading/explicit events per dialect)."""
        steps = self._delete_session_sqls_and_params(app_name, user_id, session_id)
        try:
            async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
                await self._prepare_driver_async(driver)
                for sql, params in steps:
                    await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
                await self._commit_async(driver)
        except Exception as exc:
            if self._is_table_missing(exc) and self._ignore_missing_on_delete_session:
                return
            raise

    async def append_event(self, event_record: StoredEvent) -> None:
        """Asynchronously append a single ADK event row after verifying the target session exists."""
        sql, params = self._append_event_sql_and_params(event_record)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            res = await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            if rows_affected(res) <= 0:
                msg = (
                    f"Session {event_record['session_id']} not found "
                    f"for app={event_record['app_name']!r}, user={event_record['user_id']!r}"
                )
                exc = ValueError(msg)
                try:
                    await driver.rollback()
                except Exception as rb_exc:
                    _logger.debug("Async ADK session rollback failed", exc_info=True)
                    exc.add_note(f"rollback failed: {rb_exc!r}")
                raise exc
            await self._commit_async(driver)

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
        """Asynchronously append an event, update session state, and apply scoped deltas."""
        self._validate_event_scope(event_record, app_name, user_id, session_id)
        encoded_now = self._encode_session_timestamp(datetime.now(UTC))
        plan = self._append_event_update_plan(app_name, user_id, session_id, state, encoded_now)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            async with self._begin_session_write_async(driver):
                if isinstance(plan, ReturningStatement):
                    row = await driver.select_one_or_none(
                        plan.sql, *adk_bind_args(plan.params, unpack=self._unpack_params)
                    )
                else:
                    await driver.execute(plan.write_sql, *adk_bind_args(plan.write_params, unpack=self._unpack_params))
                    row = await driver.select_one_or_none(
                        plan.select_sql, *adk_bind_args(plan.select_params, unpack=self._unpack_params)
                    )
                if row is None:
                    msg = self._session_not_found_template.format(session_id=session_id)
                    raise ValueError(msg)
                await self._insert_event_with_driver_async(driver, event_record)
                merged_app = (
                    await self._merge_app_state_delta_async(driver, app_name, app_state_delta, encoded_now)
                    if app_state_delta
                    else None
                )
                merged_user = (
                    await self._merge_user_state_delta_async(driver, app_name, user_id, user_state_delta, encoded_now)
                    if user_state_delta
                    else None
                )
        return self._decode_session_row(
            row,
            app_state=merged_app,
            user_state=merged_user,
            merge_scopes=True,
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
        """Asynchronously retrieve ADK events for a session ordered chronologically."""
        if limit == 0:
            return []
        sql, params = self._get_events_sql_and_params(app_name, user_id, session_id, after_timestamp, limit)
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._decode_event_rows(rows, limit)

    async def delete_expired_events(self, before: datetime, app_name: str | None = None) -> int:
        """Asynchronously delete events older than ``before``, optionally restricted to one app."""
        return await self._delete_before_async(self._events_table, "timestamp", before, app_name)

    async def delete_idle_user_states(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Asynchronously delete user state rows whose ``update_time`` is older than ``updated_before``."""
        return await self._delete_before_async(self._user_state_table, "update_time", updated_before, app_name)

    async def delete_idle_sessions(self, updated_before: datetime, app_name: str | None = None) -> int:
        """Asynchronously delete sessions whose ``update_time`` is older than ``updated_before``."""
        return await self._delete_before_async(self._session_table, "update_time", updated_before, app_name)

    @returns_when_table_missing_async(None)
    async def get_app_state(self, app_name: str) -> dict[str, Any] | None:
        """Asynchronously fetch app-scoped ADK state for ``app_name``."""
        sql, params = self._get_app_state_sql_and_params(app_name)
        async with self._provide_state_read_session_async() as driver:
            await self._prepare_driver_async(driver)
            return await self._select_state_with_driver_async(driver, sql, params)

    async def upsert_app_state(self, app_name: str, state: dict[str, Any]) -> None:
        """Asynchronously upsert app-scoped ADK state."""
        sql, params = self._upsert_app_state_sql_and_params(app_name, state)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)

    @returns_when_table_missing_async(None)
    async def get_user_state(self, app_name: str, user_id: str) -> dict[str, Any] | None:
        """Asynchronously fetch user-scoped ADK state for ``(app_name, user_id)``."""
        sql, params = self._get_user_state_sql_and_params(app_name, user_id)
        async with self._provide_state_read_session_async() as driver:
            await self._prepare_driver_async(driver)
            return await self._select_state_with_driver_async(driver, sql, params)

    async def upsert_user_state(self, app_name: str, user_id: str, state: dict[str, Any]) -> None:
        """Asynchronously upsert user-scoped ADK state."""
        sql, params = self._upsert_user_state_sql_and_params(app_name, user_id, state)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)

    @returns_when_table_missing_async(None)
    async def get_metadata(self, key: str) -> str | None:
        """Asynchronously return a metadata value from ``adk_internal_metadata`` or ``None`` if absent."""
        sql, params = self._get_metadata_sql_and_params(key)
        async with self._config.provide_session(**self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            row = await driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_metadata_row(row)

    async def set_metadata(self, key: str, value: str) -> None:
        """Asynchronously upsert a metadata key-value entry."""
        sql, params = self._set_metadata_sql_and_params(key, value)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)

    async def _sessions_table_ddl(self) -> str:
        return self._build_sessions_ddl()

    async def _events_table_ddl(self) -> str:
        return self._build_events_ddl()

    async def _app_states_table_ddl(self) -> str:
        return self._build_app_states_ddl()

    async def _user_states_table_ddl(self) -> str:
        return self._build_user_states_ddl()

    async def _metadata_table_ddl(self) -> str:
        return self._build_metadata_ddl()

    @returns_when_table_missing_async(0)
    async def _delete_before_async(
        self, table_name: str, column_name: str, before: datetime, app_name: str | None
    ) -> int:
        sql, params = self._delete_before_sql_and_params(table_name, column_name, before, app_name)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            res = await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)
            return rows_affected(res)

    def _begin_session_write_async(self, driver: Any) -> AbstractAsyncContextManager[None]:
        return implicit_write_tx_async(driver, self._commit_async)

    def _provide_state_read_session_async(self) -> AbstractAsyncContextManager[Any]:
        return cast("AbstractAsyncContextManager[Any]", self._config.provide_session(**self._read_session_kwargs_map))

    @returns_when_table_missing_async(None)
    async def _select_state_with_driver_async(
        self,
        driver: Any,
        sql: str,
        params: ADKParams,
    ) -> dict[str, Any] | None:
        row = await driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        if row is None:
            return None
        return self._decode_state_value(self._row_field(row, "state", 0))

    async def _reload_created_session_async(self, app_name: str, user_id: str, session_id: str) -> StoredSession | None:
        return await self.get_session(app_name, user_id, session_id)

    async def _insert_event_with_driver_async(self, driver: Any, event_record: StoredEvent) -> None:
        sql, params = self._insert_event_sql_and_params(event_record)
        await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))

    async def _merge_app_state_delta_async(
        self, driver: Any, app_name: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        raise NotImplementedError

    async def _merge_user_state_delta_async(
        self, driver: Any, app_name: str, user_id: str, delta: Mapping[str, Any], now: Any
    ) -> dict[str, Any]:
        raise NotImplementedError
