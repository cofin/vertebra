"""Oracle event queue store and AQ / TxEventQ backends over native notification sources."""

import asyncio
import contextlib
import inspect
import math
import time
import uuid
import weakref
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlspec.exceptions import EventChannelError, MigrationError, SQLSpecError
from sqlspec.extensions.events import (
    AsyncEventBackendProtocol,
    EventMessage,
    SyncEventBackendProtocol,
    decode_notify_payload,
    encode_notify_payload,
    normalize_event_channel_name,
)

from vertebra.db.adapters.oracle.notify import AsyncOracleNotificationSource, SyncOracleNotificationSource
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    is_oracle_table_missing,
    oracle_ensure_utc,
    oracle_identifier,
    oracle_index_name,
    oracle_json_column_ddl,
    oracle_json_dumps,
    oracle_json_loads,
    oracle_resolve_json_storage_mode,
    oracle_row_value,
    oracle_table_feature_clause,
    oracle_table_ref,
    validate_oracle_table_name,
)
from vertebra.extensions.sqlspec.driver.helpers import escape_sql_literal
from vertebra.extensions.sqlspec.events import (
    AdapterEventQueueStore,
    AsyncNotifyPumpMixin,
    SyncNotifyPumpMixin,
    build_event_message_from_row,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.oracle.config import OracleAsyncConfig, OracleSyncConfig

__all__ = (
    "OracleAsyncEventsBackend",
    "OracleEventQueueStore",
    "OracleSyncEventsBackend",
)


class OracleEventQueueStore(AdapterEventQueueStore["OracleSyncConfig | OracleAsyncConfig"]):
    """Oracle durable event queue store supporting 23ai native `JSON` and 19c `BLOB CHECK (... IS JSON)`."""

    __slots__ = ()

    dialect: ClassVar[str] = "oracle"
    extension_config_options = AdapterEventQueueStore.extension_config_options | frozenset(
        {
            "aq_channels",
            "aq_queue",
            "aq_visibility",
            "aq_wait_seconds",
            "compression",
            "in_memory",
            "json_storage",
            "partitioning",
            "table_options",
        }
    )
    _string_type_spec: ClassVar[str] = "VARCHAR2({length})"
    _check_index_existence: ClassVar[bool] = True
    _split_schema_target: ClassVar[bool] = True

    def create_statements(self) -> list[str]:
        """Build Oracle PL/SQL blocks creating event queue table and pending index idempotently."""
        mode = self._storage_mode()
        table_ref = oracle_table_ref(self.table_name)
        payload_col = oracle_json_column_ddl("payload_json", mode, not_null=True)
        metadata_col = oracle_json_column_ddl("metadata_json", mode, not_null=False)
        features = oracle_table_feature_clause(self.settings)
        create_tbl = self._plsql_ignore_exists(
            f"CREATE TABLE {table_ref} (event_id VARCHAR2(64) PRIMARY KEY, channel VARCHAR2(128) NOT NULL, "
            f"{payload_col}, {metadata_col}, status VARCHAR2(32) DEFAULT 'pending' NOT NULL, "
            "available_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL, "
            "lease_expires_at TIMESTAMP WITH TIME ZONE, attempts NUMBER(10) DEFAULT 0 NOT NULL, "
            f"created_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL){features}"
        )
        create_idx = self.companion_index_statement()
        return [create_tbl, create_idx] if create_idx is not None else [create_tbl]

    def drop_statements(self) -> list[str]:
        """Build Oracle PL/SQL DROP blocks ignoring missing index/table errors."""
        table_ref = oracle_table_ref(self.table_name)
        return [
            self._plsql_ignore_missing(f"DROP INDEX {self._index_name()}", code=-1418),
            self._plsql_ignore_missing(f"DROP TABLE {table_ref}", code=-942),
        ]

    def prepare_schema_sync(self, driver: Any) -> None:
        """Populate the pool-scoped Oracle version cache on an active synchronous driver."""
        resolved = self._version_cache_and_getter(driver)
        if resolved is not None:
            cache, get_version = resolved
            cache.set(get_version(driver))

    async def prepare_schema_async(self, driver: Any) -> None:
        """Populate the pool-scoped Oracle version cache on an active asynchronous driver."""
        resolved = self._version_cache_and_getter(driver)
        if resolved is not None:
            cache, get_version = resolved
            cache.set(await get_version(driver))

    def native_backend_targets(self, backend_name: str) -> tuple[str, ...]:
        """Return validated Oracle AQ or TxEventQ queue names for reconcile provisioning."""
        return self._oracle_native_backend_targets(self._config, self.settings, backend_name)

    def reconcile_native_backend_sync(
        self, driver: Any, backend_name: str, targets: tuple[str, ...], *, create_schema: bool
    ) -> None:
        """Provision missing or stopped Oracle AQ or TxEventQ queues on a synchronous driver."""
        self._reconcile_oracle_native_backend_sync(driver, backend_name, targets, create_schema=create_schema)

    async def reconcile_native_backend_async(
        self, driver: Any, backend_name: str, targets: tuple[str, ...], *, create_schema: bool
    ) -> None:
        """Provision missing or stopped Oracle AQ or TxEventQ queues on an asynchronous driver."""
        await self._reconcile_oracle_native_backend_async(driver, backend_name, targets, create_schema=create_schema)

    def _version_cache_and_getter(self, driver: Any) -> tuple[Any, Any] | None:
        if (
            self.settings.get("json_storage") is not None
            and self.settings.get("backend") not in _ORACLE_NATIVE_BACKENDS
        ):
            return None
        cache = getattr(self._config, "_oracle_version_cache", None)
        if cache is None:
            return None
        resolved = cache.snapshot()[0] if callable(getattr(cache, "snapshot", None)) else cache.resolved
        if resolved:
            return None
        get_version: Any = getattr(getattr(driver, "data_dictionary", None), "get_version", None)
        return (cache, get_version) if callable(get_version) else None

    def _split_table_name(self) -> tuple[str | None, str]:
        parts = validate_oracle_table_name(self.table_name)
        return (parts[0], parts[1]) if len(parts) == 2 else (None, parts[0])

    def _storage_mode(self) -> str:
        override = self.settings.get("json_storage")
        cache = getattr(self._config, "_oracle_version_cache", None)
        if cache is not None and override is None:
            if callable(getattr(cache, "snapshot", None)):
                resolved, version, compatible_major, _ = cache.snapshot()
            else:
                resolved, version, compatible_major = cache.resolved, cache.version, cache.compatible_major
            if resolved:
                return oracle_resolve_json_storage_mode(version, compatible_major=compatible_major)
        return oracle_resolve_json_storage_mode(None, override=override)

    def _column_types(self) -> tuple[str, str, str]:
        col = "JSON" if self._storage_mode() == "json" else "BLOB"
        return col, col, "TIMESTAMP WITH TIME ZONE"

    def _index_name(self) -> str:
        return oracle_index_name("idx", self.table_name, "ch_st")

    def _index_ddl(self) -> str:
        return (
            f"CREATE INDEX {self._index_name()} ON {oracle_table_ref(self.table_name)} (channel, status, available_at)"
        )

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        return self._plsql_ignore_exists(statement, allow_existing_column_index=object_type == "index")

    @staticmethod
    def _plsql_ignore_condition(stmt: str, cond: str) -> str:
        escaped = escape_sql_literal(stmt)
        return (
            f"BEGIN\n    EXECUTE IMMEDIATE '{escaped}';\nEXCEPTION WHEN OTHERS THEN IF {cond} THEN RAISE; END IF;\nEND;"
        )

    @staticmethod
    def _plsql_ignore_exists(stmt: str, *, allow_existing_column_index: bool = False) -> str:
        """Wrap an Oracle DDL statement to suppress `ORA-00955` (and optionally `ORA-01408`)."""
        cond = "SQLCODE NOT IN (-955, -1408)" if allow_existing_column_index else "SQLCODE != -955"
        return OracleEventQueueStore._plsql_ignore_condition(stmt, cond)

    @staticmethod
    def _plsql_ignore_missing(stmt: str, *, code: int = -942) -> str:
        """Wrap an Oracle DROP statement to suppress `ORA-00942` or `ORA-01418`."""
        return OracleEventQueueStore._plsql_ignore_condition(stmt, f"SQLCODE != {code}")

    @staticmethod
    def _validate_bare_oracle_queue_name(queue_name: str) -> str:
        """Validate that an expanded Oracle queue name is a bare unquoted SQL identifier."""
        invalid_msg = (
            f"Invalid Oracle aq_queue '{queue_name}': configure a bare unquoted queue name "
            "without schema qualification."
        )
        if "." in queue_name:
            raise MigrationError(invalid_msg)
        try:
            return oracle_identifier(queue_name, "aq_queue")
        except ImproperConfigurationError as exc:
            raise MigrationError(invalid_msg) from exc

    @staticmethod
    def _expand_channel_queue_name(template: str, channel: str) -> str:
        """Expand an Oracle AQ queue-name template containing `{channel}`."""
        return template.format(channel=channel.upper()) if "{" in template else template

    @staticmethod
    def _oracle_native_backend_targets(config: Any, settings: Mapping[str, Any], backend_name: str) -> tuple[str, ...]:
        """Validate and expand Oracle AQ or TxEventQ queue names for reconcile provisioning."""
        if backend_name not in _ORACLE_NATIVE_BACKENDS:
            return ()

        cache = getattr(config, "_oracle_version_cache", None)
        if cache is not None:
            if callable(getattr(cache, "snapshot", None)):
                resolved, version, _, _ = cache.snapshot()
            else:
                resolved, version = cache.resolved, cache.version
            if resolved and version is not None and version.major < _ORACLE_JSON_QUEUE_MIN_MAJOR:
                msg = (
                    f"Oracle events backend '{backend_name}' requires Oracle 21c or newer for JSON payload queues "
                    f"(detected major version {version.major}); upgrade to Oracle 21c+ or set manage_schema=False."
                )
                raise MigrationError(msg)

        raw_template = settings.get("aq_queue", _DEFAULT_AQ_QUEUE)
        if raw_template is None:
            template = _DEFAULT_AQ_QUEUE
        elif isinstance(raw_template, str):
            template = raw_template
        else:
            msg = f"Invalid Oracle aq_queue {raw_template!r}: configure a bare unquoted queue name."
            raise MigrationError(msg)

        raw_channels = settings.get("aq_channels")
        if raw_channels is None:
            channels: list[Any] = []
        elif isinstance(raw_channels, str) or not isinstance(raw_channels, Sequence):
            msg = "Oracle events setting 'aq_channels' must be a sequence of channel names."
            raise MigrationError(msg)
        else:
            channels = list(raw_channels)

        has_placeholder = "{channel}" in template
        if has_placeholder and not channels:
            msg = (
                "Oracle events aq_queue template contains '{channel}', which requires non-empty 'aq_channels' "
                "during reconcile; configure aq_channels or set manage_schema=False."
            )
            raise MigrationError(msg)
        if channels and not has_placeholder:
            msg = (
                "Oracle events 'aq_channels' requires '{channel}' in 'aq_queue'; "
                "omit aq_channels for a fixed queue name or include '{channel}' in aq_queue."
            )
            raise MigrationError(msg)

        if not has_placeholder:
            expanded = OracleEventQueueStore._expand_channel_queue_name(template, "").upper()
            OracleEventQueueStore._validate_bare_oracle_queue_name(expanded)
            return (expanded,)

        resolved_names: list[str] = []
        for raw_channel in channels:
            if not isinstance(raw_channel, str):
                msg = f"Invalid events channel name in 'aq_channels': {raw_channel!r}"
                raise MigrationError(msg)
            try:
                normalized_channel = normalize_event_channel_name(raw_channel)
            except EventChannelError as exc:
                raise MigrationError(str(exc)) from exc
            expanded = OracleEventQueueStore._expand_channel_queue_name(template, normalized_channel).upper()
            OracleEventQueueStore._validate_bare_oracle_queue_name(expanded)
            resolved_names.append(expanded)
        return tuple(dict.fromkeys(resolved_names))

    @staticmethod
    def _extract_queue_flags(row: Any) -> tuple[str, str]:
        """Extract upper-cased enqueue and dequeue enabled flags from a `user_queues` row."""
        if isinstance(row, Mapping):
            lower_map = {str(key).lower(): val for key, val in row.items()}
            enq = lower_map.get("enqueue_enabled", lower_map.get("trim(enqueue_enabled)"))
            deq = lower_map.get("dequeue_enabled", lower_map.get("trim(dequeue_enabled)"))
            if enq is not None and deq is not None:
                return str(enq).strip().upper(), str(deq).strip().upper()
            values = tuple(row.values())
            return str(values[1]).strip().upper(), str(values[2]).strip().upper()
        return str(row[1]).strip().upper(), str(row[2]).strip().upper()

    @staticmethod
    def _is_dbms_aqadm_privilege_error(exc: Exception) -> bool:
        text = str(exc).upper()
        return "ORA-01031" in text or ("ORA-06550" in text and "PLS-00201" in text and "DBMS_AQADM" in text)

    @staticmethod
    def _wrap_aqadm_privilege_error(queue_name: str) -> MigrationError:
        msg = (
            f"Oracle events queue provisioning for '{queue_name}' failed due to missing privileges; "
            "grant AQ_ADMINISTRATOR_ROLE and GRANT EXECUTE ON DBMS_AQADM to the database user."
        )
        return MigrationError(msg)

    @staticmethod
    def _plan_existing_queue_action(queue_name: str, rows: Any, *, create_schema: bool) -> str:
        if rows:
            enq_enabled, deq_enabled = OracleEventQueueStore._extract_queue_flags(rows[0])
            if enq_enabled == "YES" and deq_enabled == "YES":
                return "skip"
            if not create_schema:
                msg = (
                    f"Oracle events queue '{queue_name}' is stopped while create_schema=False; "
                    "start the queue manually or set create_schema=True."
                )
                raise MigrationError(msg)
            return "start"
        if not create_schema:
            msg = (
                f"Oracle events queue '{queue_name}' does not exist while create_schema=False; "
                "provision the queue manually or set create_schema=True."
            )
            raise MigrationError(msg)
        return "create"

    @staticmethod
    def _aq_create_steps(
        backend_name: str, queue_name: str, queue_table: str, *, has_queue_table: bool
    ) -> list[tuple[str, dict[str, Any]]]:
        steps: list[tuple[str, dict[str, Any]]] = []
        if backend_name == "aq":
            if not has_queue_table:
                steps.append((_CREATE_QUEUE_TABLE_PLSQL, {"queue_table": queue_table}))
            steps.append((_CREATE_QUEUE_PLSQL, {"queue_name": queue_name, "queue_table": queue_table}))
        else:
            steps.append((_CREATE_TXEVENTQ_PLSQL, {"queue_name": queue_name}))
        steps.append((_START_QUEUE_PLSQL, {"queue_name": queue_name}))
        return steps

    @staticmethod
    def _exec_aqadm_sync(driver: Any, queue_name: str, statement: str, parameters: dict[str, Any]) -> None:
        try:
            driver.execute(statement, parameters)
        except Exception as exc:
            if OracleEventQueueStore._is_dbms_aqadm_privilege_error(exc):
                raise OracleEventQueueStore._wrap_aqadm_privilege_error(queue_name) from exc
            raise

    @staticmethod
    async def _exec_aqadm_async(driver: Any, queue_name: str, statement: str, parameters: dict[str, Any]) -> None:
        try:
            await driver.execute(statement, parameters)
        except Exception as exc:
            if OracleEventQueueStore._is_dbms_aqadm_privilege_error(exc):
                raise OracleEventQueueStore._wrap_aqadm_privilege_error(queue_name) from exc
            raise

    @staticmethod
    def _reconcile_oracle_native_backend_sync(
        driver: Any, backend_name: str, targets: tuple[str, ...], *, create_schema: bool
    ) -> None:
        if not targets or backend_name not in _ORACLE_NATIVE_BACKENDS:
            return
        for raw_name in targets:
            queue_name = raw_name.upper()
            action = OracleEventQueueStore._plan_existing_queue_action(
                queue_name, driver.select(_PROBE_USER_QUEUE_SQL, {"name": queue_name}), create_schema=create_schema
            )
            if action == "skip":
                continue
            if action == "start":
                OracleEventQueueStore._exec_aqadm_sync(
                    driver, queue_name, _START_QUEUE_PLSQL, {"queue_name": queue_name}
                )
                continue
            queue_table = f"{queue_name[:125]}_QT"
            has_qt = backend_name != "aq" or bool(driver.select(_PROBE_USER_QUEUE_TABLE_SQL, {"name": queue_table}))
            for sql, params in OracleEventQueueStore._aq_create_steps(
                backend_name, queue_name, queue_table, has_queue_table=has_qt
            ):
                OracleEventQueueStore._exec_aqadm_sync(driver, queue_name, sql, params)

    @staticmethod
    async def _reconcile_oracle_native_backend_async(
        driver: Any, backend_name: str, targets: tuple[str, ...], *, create_schema: bool
    ) -> None:
        if not targets or backend_name not in _ORACLE_NATIVE_BACKENDS:
            return
        for raw_name in targets:
            queue_name = raw_name.upper()
            action = OracleEventQueueStore._plan_existing_queue_action(
                queue_name,
                await driver.select(_PROBE_USER_QUEUE_SQL, {"name": queue_name}),
                create_schema=create_schema,
            )
            if action == "skip":
                continue
            if action == "start":
                await OracleEventQueueStore._exec_aqadm_async(
                    driver, queue_name, _START_QUEUE_PLSQL, {"queue_name": queue_name}
                )
                continue
            queue_table = f"{queue_name[:125]}_QT"
            has_qt = backend_name != "aq" or bool(
                await driver.select(_PROBE_USER_QUEUE_TABLE_SQL, {"name": queue_table})
            )
            for sql, params in OracleEventQueueStore._aq_create_steps(
                backend_name, queue_name, queue_table, has_queue_table=has_qt
            ):
                await OracleEventQueueStore._exec_aqadm_async(driver, queue_name, sql, params)


class _OracleEventsBackendBase:
    """Shared state and pre-formatted SQL helpers for sync and async Oracle AQ event backends."""

    __slots__ = (
        "_ack_sql",
        "_aq_session",
        "_claim_select_sql",
        "_claim_update_sql",
        "_closed",
        "_config",
        "_insert_sql",
        "_nack_backoff_sql",
        "_nack_sql",
        "_owns_source",
        "_queue",
        "_source",
        "_subscribed",
        "_unacked",
    )

    backend_name: ClassVar[str] = "oracle_aq"
    _source: Any

    def _init_oracle_backend(
        self, config: Any, *, source: Any, queue: OracleEventQueueStore | None, aq_session: Any | None
    ) -> None:
        self._config = config
        self._source = source
        self._owns_source = False
        self._aq_session = aq_session
        self._queue = queue or OracleEventQueueStore(config)
        self._subscribed: set[str] = set()
        self._unacked: dict[str, tuple[str, EventMessage]] = {}
        self._closed = False
        table_ref = oracle_table_ref(self._queue.table_name)
        self._insert_sql = (
            f"INSERT INTO {table_ref} (event_id, channel, payload_json, metadata_json, status, available_at) "
            "VALUES (:event_id, :channel, :payload_json, :metadata_json, 'pending', SYSTIMESTAMP)"
        )
        self._ack_sql = f"UPDATE {table_ref} SET status = 'acked' WHERE event_id = :event_id"
        self._nack_sql = (
            f"UPDATE {table_ref} SET status = 'pending', available_at = SYSTIMESTAMP WHERE event_id = :event_id"
        )
        self._nack_backoff_sql = (
            f"UPDATE {table_ref} SET status = 'pending', "
            "available_at = SYSTIMESTAMP + NUMTODSINTERVAL(:backoff_seconds, 'SECOND') WHERE event_id = :event_id"
        )
        self._claim_select_sql = (
            "SELECT event_id, channel, payload_json, metadata_json, attempts, available_at, created_at "
            f"FROM {table_ref} WHERE channel = :channel AND status = 'pending' AND available_at <= SYSTIMESTAMP "
            "ORDER BY available_at ASC FOR UPDATE SKIP LOCKED"
        )
        self._claim_update_sql = (
            f"UPDATE {table_ref} SET status = 'leased', attempts = attempts + 1 "
            "WHERE event_id = :event_id AND status = 'pending'"
        )

    def _is_closed(self) -> bool:
        return self._closed

    def _current_source(self) -> Any:
        return self._source

    def _extract_notify_item(self, event: Any) -> tuple[str, Any]:
        return (normalize_event_channel_name(event.channel) if event.channel else ""), event

    def _prepare_publish(
        self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None
    ) -> tuple[str, str, str]:
        if self._closed:
            msg = f"{type(self).__name__} has been shut down"
            raise RuntimeError(msg)
        norm_channel = normalize_event_channel_name(channel)
        event_id = uuid.uuid4().hex
        return norm_channel, event_id, _encode_aq_frame(event_id, payload, metadata)

    @staticmethod
    def _table_insert_params(
        event_id: str, norm_channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None
    ) -> dict[str, Any]:
        return {
            "event_id": event_id,
            "channel": norm_channel,
            "payload_json": oracle_json_dumps(payload),
            "metadata_json": oracle_json_dumps(metadata) if metadata is not None else None,
        }

    def _nack_statement(self, event_id: str, attempts: int) -> tuple[str, dict[str, Any]]:
        backoff = _nack_backoff_seconds(self._queue, attempts)
        if backoff > 0.0:
            return self._nack_backoff_sql, {"event_id": event_id, "backoff_seconds": backoff}
        return self._nack_sql, {"event_id": event_id}

    def _source_nack_action(self, msg: EventMessage) -> tuple[Any | None, Any | None, str | None]:
        tx_session = _resolve_aq_tx_session(self._aq_session, self._source)
        if tx_session is not None:
            return tx_session, None, None
        publish_fn = getattr(self._source, "publish", None) or getattr(self._source, "publish_aq", None)
        if callable(publish_fn):
            return (
                None,
                publish_fn,
                _encode_aq_frame(msg.event_id, msg.payload, msg.metadata, attempts=msg.attempts + 1),
            )
        return None, None, None

    @staticmethod
    def _parse_rows_affected(res: object) -> int:
        rows_affected = getattr(res, "rows_affected", None)
        if rows_affected is not None:
            return int(rows_affected)
        return int(res) if isinstance(res, int) else 1


class OracleSyncEventsBackend(_OracleEventsBackendBase, SyncNotifyPumpMixin, SyncEventBackendProtocol):
    """Synchronous Oracle AQ / TxEventQ event backend over `SyncOracleNotificationSource`."""

    __slots__ = ("_cond", "_pump_done", "_pump_error", "_pump_stop", "_pump_thread", "_raw_queues")

    supports_sync: ClassVar[bool] = True
    _pump_log_label: ClassVar[str] = "Oracle sync event pump"

    def __init__(
        self,
        config: "OracleSyncConfig",
        *,
        source: SyncOracleNotificationSource | None = None,
        queue: OracleEventQueueStore | None = None,
        aq_session: Any | None = None,
    ) -> None:
        """Initialize the synchronous Oracle AQ event backend."""
        self._init_oracle_backend(config, source=source, queue=queue, aq_session=aq_session)
        self._init_sync_pump()
        register_hook = getattr(config, "register_pool_destroy_hook", None)
        if callable(register_hook):
            backend_ref = weakref.ref(self)

            def _shutdown_on_pool_close() -> None:
                instance = backend_ref()
                if instance is not None:
                    instance.shutdown()

            register_hook(_shutdown_on_pool_close)

    def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Enqueue an event message onto Oracle AQ or durable event queue storage."""
        norm_channel, event_id, encoded = self._prepare_publish(channel, payload, metadata)
        if self._source is not None:
            self._source.publish(norm_channel, encoded)
        else:
            with self._config.provide_session() as driver:
                driver.execute(self._insert_sql, self._table_insert_params(event_id, norm_channel, payload, metadata))
                driver.commit()
        return event_id

    def publish_many(self, events: Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]) -> list[str]:
        """Enqueue multiple Oracle events preserving input order."""
        return [self.publish(channel, payload, metadata) for channel, payload, metadata in events]

    def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        """Dequeue the next Oracle AQ event or pending queue row for `channel`."""
        with self._cond:
            if self._is_closed():
                return None
            source = self._source
            norm_channel = normalize_event_channel_name(channel)
            need_subscribe = source is not None and norm_channel not in self._subscribed
        if source is not None:
            if need_subscribe:
                source.subscribe([norm_channel])
                with self._cond:
                    if self._is_closed():
                        return None
                    self._subscribed.add(norm_channel)
            raw_ev = self._pop_or_wait_sync_pump(source, norm_channel, poll_interval)
            if raw_ev is None:
                return None
            msg = _decode_aq_event(raw_ev.channel or norm_channel, raw_ev.payload)
        else:
            deadline = time.monotonic() + max(0.0, float(poll_interval))
            claimed: tuple[Any, str] | None = None
            while True:
                with self._cond:
                    if self._is_closed():
                        break
                claimed = self._claim_table_row_sync(norm_channel)
                if claimed is not None or poll_interval <= 0:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                with self._cond:
                    if self._is_closed():
                        break
                    self._cond.wait(timeout=min(0.05, remaining))
            if claimed is None:
                return None
            msg = _row_to_oracle_event_message(claimed[0], claimed[1], norm_channel)
        with self._cond:
            if self._is_closed():
                return None
            self._unacked[msg.event_id] = (norm_channel, msg)
        return msg

    def ack(self, event_id: str) -> None:
        """Acknowledge an Oracle event message."""
        with self._cond:
            entry = self._unacked.get(event_id)
        if self._source is not None:
            if entry is None:
                return
            tx_session = _resolve_aq_tx_session(self._aq_session, self._source)
            if tx_session is not None:
                tx_session.commit()
        else:
            try:
                with self._config.provide_session() as driver:
                    driver.execute(self._ack_sql, {"event_id": event_id})
                    driver.commit()
            except Exception as exc:
                if not is_oracle_table_missing(exc):
                    raise
        with self._cond:
            self._unacked.pop(event_id, None)

    def nack(self, event_id: str) -> None:
        """Return an unacknowledged Oracle event message for redelivery."""
        with self._cond:
            entry = self._unacked.get(event_id)
        if entry is None:
            return
        channel, msg = entry
        if self._source is not None:
            tx_session, publish_fn, encoded = self._source_nack_action(msg)
            if tx_session is not None:
                tx_session.rollback()
            elif publish_fn is not None and encoded is not None:
                publish_fn(channel, encoded)
        else:
            sql, params = self._nack_statement(event_id, msg.attempts)
            try:
                with self._config.provide_session() as driver:
                    driver.execute(sql, params)
                    driver.commit()
            except Exception as exc:
                if not is_oracle_table_missing(exc):
                    raise
        with self._cond:
            self._unacked.pop(event_id, None)

    def shutdown(self) -> None:
        """Close owned Oracle notification sources and clear buffered messages."""
        with self._cond:
            self._closed = True
            self._pump_stop = True
            self._cond.notify_all()
        try:
            if self._source is not None and self._owns_source:
                self._source.close()
        finally:
            self._join_and_clear_sync_pump()
            with self._cond:
                self._unacked.clear()

    def _ensure_source(self) -> SyncOracleNotificationSource:
        with self._cond:
            if self._source is not None:
                return cast("SyncOracleNotificationSource", self._source)
        provide_conn = getattr(self._config, "provide_connection_instance", None)
        native_driver: Any = (
            provide_conn() if callable(provide_conn) else self._config._driver_cls(self._config.driver_config)
        )
        candidate = SyncOracleNotificationSource(native_driver)
        close_candidate = False
        with self._cond:
            if self._is_closed():
                close_candidate = True
                active = candidate
            elif (existing := self._current_source()) is not None:
                close_candidate = True
                active = cast("SyncOracleNotificationSource", existing)
            else:
                self._source = candidate
                self._owns_source = True
                active = candidate
        if close_candidate:
            candidate.close()
        return active

    def _claim_table_row_sync(self, norm_channel: str) -> tuple[Any, str] | None:
        with self._config.provide_session() as driver:
            row = driver.select_one_or_none(self._claim_select_sql, {"channel": norm_channel})
            if row is None:
                driver.rollback()
                return None
            ev_id = str(oracle_row_value(row, "event_id", 0))
            res: object = driver.execute(self._claim_update_sql, {"event_id": ev_id})
            driver.commit()
            return (row, ev_id) if self._parse_rows_affected(res) > 0 else None


class OracleAsyncEventsBackend(_OracleEventsBackendBase, AsyncNotifyPumpMixin, AsyncEventBackendProtocol):
    """Asynchronous Oracle AQ / TxEventQ event backend over `AsyncOracleNotificationSource`."""

    __slots__ = ("_channel_queues", "_pump_error", "_pump_stop", "_pump_task")

    supports_async: ClassVar[bool] = True
    _pump_log_label: ClassVar[str] = "Oracle async event pump"

    def __init__(
        self,
        config: "OracleAsyncConfig",
        *,
        source: AsyncOracleNotificationSource | None = None,
        queue: OracleEventQueueStore | None = None,
        aq_session: Any | None = None,
    ) -> None:
        """Initialize the asynchronous Oracle AQ event backend."""
        self._init_oracle_backend(config, source=source, queue=queue, aq_session=aq_session)
        self._init_async_pump()
        register_hook = getattr(config, "register_pool_destroy_hook", None)
        if callable(register_hook):
            backend_ref = weakref.ref(self)

            async def _shutdown_on_pool_close() -> None:
                instance = backend_ref()
                if instance is not None:
                    await instance.shutdown()

            register_hook(_shutdown_on_pool_close)

    async def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Asynchronously publish an event onto Oracle AQ or durable queue storage."""
        norm_channel, event_id, encoded = self._prepare_publish(channel, payload, metadata)
        if self._source is not None:
            await self._source.publish(norm_channel, encoded)
        else:
            async with self._config.provide_session() as driver:
                await driver.execute(
                    self._insert_sql, self._table_insert_params(event_id, norm_channel, payload, metadata)
                )
                await driver.commit()
        return event_id

    async def publish_many(self, events: Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]) -> list[str]:
        """Asynchronously publish multiple Oracle events preserving input order."""
        return [await self.publish(channel, payload, metadata) for channel, payload, metadata in events]

    async def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        """Asynchronously dequeue the next Oracle AQ event or pending queue row."""
        if self._closed:
            return None
        norm_channel = normalize_event_channel_name(channel)
        if self._source is not None:
            if norm_channel not in self._subscribed:
                await self._source.subscribe([norm_channel])
                self._subscribed.add(norm_channel)
            raw_ev = await self._pop_or_wait_async_pump(self._source, norm_channel, poll_interval)
            if raw_ev is None:
                return None
            msg = _decode_aq_event(raw_ev.channel or norm_channel, raw_ev.payload)
        else:
            deadline = time.monotonic() + max(0.0, float(poll_interval))
            claimed: tuple[Any, str] | None = None
            while not self._closed:
                claimed = await self._claim_table_row_async(norm_channel)
                if claimed is not None or poll_interval <= 0:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                await asyncio.sleep(min(0.05, remaining))
            if claimed is None:
                return None
            msg = _row_to_oracle_event_message(claimed[0], claimed[1], norm_channel)
        self._unacked[msg.event_id] = (norm_channel, msg)
        return msg

    async def ack(self, event_id: str) -> None:
        """Asynchronously acknowledge an Oracle event message."""
        entry = self._unacked.get(event_id)
        if self._source is not None:
            if entry is None:
                return
            tx_session = _resolve_aq_tx_session(self._aq_session, self._source)
            if tx_session is not None:
                res = tx_session.commit()
                if inspect.isawaitable(res):
                    await res
        else:
            try:
                async with self._config.provide_session() as driver:
                    await driver.execute(self._ack_sql, {"event_id": event_id})
                    await driver.commit()
            except Exception as exc:
                if not is_oracle_table_missing(exc):
                    raise
        self._unacked.pop(event_id, None)

    async def nack(self, event_id: str) -> None:
        """Asynchronously return an unacknowledged Oracle event message."""
        entry = self._unacked.get(event_id)
        if entry is None:
            return
        channel, msg = entry
        if self._source is not None:
            tx_session, publish_fn, encoded = self._source_nack_action(msg)
            if tx_session is not None:
                res = tx_session.rollback()
                if inspect.isawaitable(res):
                    await res
            elif publish_fn is not None and encoded is not None:
                res = publish_fn(channel, encoded)
                if inspect.isawaitable(res):
                    await res
        else:
            sql, params = self._nack_statement(event_id, msg.attempts)
            try:
                async with self._config.provide_session() as driver:
                    await driver.execute(sql, params)
                    await driver.commit()
            except Exception as exc:
                if not is_oracle_table_missing(exc):
                    raise
        self._unacked.pop(event_id, None)

    async def shutdown(self) -> None:
        """Asynchronously close owned Oracle notification sources and clear buffered work."""
        self._closed = True
        try:
            await self._cancel_and_clear_async_pump()
        finally:
            self._unacked.clear()
            if self._source is not None and self._owns_source:
                await self._source.aclose()

    async def _claim_table_row_async(self, norm_channel: str) -> tuple[Any, str] | None:
        async with self._config.provide_session() as driver:
            row = await driver.select_one_or_none(self._claim_select_sql, {"channel": norm_channel})
            if row is None:
                await driver.rollback()
                return None
            ev_id = str(oracle_row_value(row, "event_id", 0))
            res: object = await driver.execute(self._claim_update_sql, {"event_id": ev_id})
            await driver.commit()
            return (row, ev_id) if self._parse_rows_affected(res) > 0 else None


_ORACLE_NATIVE_BACKENDS: Final[frozenset[str]] = frozenset({"aq", "txeventq"})
_ORACLE_JSON_QUEUE_MIN_MAJOR: Final[int] = 21
_DEFAULT_AQ_QUEUE: Final[str] = "SQLSPEC_EVENTS_QUEUE"
_PROBE_USER_QUEUE_SQL: Final[str] = (
    "SELECT name, TRIM(enqueue_enabled), TRIM(dequeue_enabled) FROM user_queues WHERE name = :name"
)
_PROBE_USER_QUEUE_TABLE_SQL: Final[str] = "SELECT queue_table FROM user_queue_tables WHERE queue_table = :name"
_CREATE_QUEUE_TABLE_PLSQL: Final[str] = (
    "BEGIN DBMS_AQADM.CREATE_QUEUE_TABLE(queue_table => :queue_table, queue_payload_type => 'JSON'); END;"
)
_CREATE_QUEUE_PLSQL: Final[str] = (
    "BEGIN DBMS_AQADM.CREATE_QUEUE(queue_name => :queue_name, queue_table => :queue_table); END;"
)
_CREATE_TXEVENTQ_PLSQL: Final[str] = (
    "BEGIN DBMS_AQADM.CREATE_TRANSACTIONAL_EVENT_QUEUE(queue_name => :queue_name, queue_payload_type => 'JSON'); END;"
)
_START_QUEUE_PLSQL: Final[str] = "BEGIN DBMS_AQADM.START_QUEUE(queue_name => :queue_name); END;"


def _has_tx_methods(candidate: Any) -> bool:
    return (
        candidate is not None
        and callable(getattr(candidate, "commit", None))
        and callable(getattr(candidate, "rollback", None))
    )


def _resolve_aq_tx_session(aq_session: Any, source: Any) -> Any | None:
    if _has_tx_methods(aq_session):
        return aq_session
    for attr in ("aq_session", "session", "dequeue_session"):
        candidate = getattr(source, attr, None)
        if _has_tx_methods(candidate):
            return candidate
    return source if _has_tx_methods(source) else None


def _nack_backoff_seconds(queue: OracleEventQueueStore, attempts: int) -> float:
    raw = queue.settings.get("retry_backoff_seconds")
    if raw is None or isinstance(raw, bool):
        return 0.0
    base = float(raw)
    return float(base * (2 ** max(0, attempts - 1))) if math.isfinite(base) and base > 0.0 else 0.0


def _parse_aq_attempts(raw: Any) -> int:
    return raw if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 1 else 1


def _encode_aq_frame(
    event_id: str, payload: dict[str, Any], metadata: dict[str, Any] | None, *, attempts: int | None = None
) -> str:
    """Serialize an Oracle AQ notification envelope payload."""
    if attempts is None:
        try:
            return encode_notify_payload(event_id, payload, metadata)
        except (SQLSpecError, TypeError, ValueError):
            return encode_json({"event_id": event_id, "payload": payload, "metadata": metadata})
    return encode_json(
        {
            "event_id": event_id,
            "payload": payload,
            "metadata": metadata,
            "attempts": attempts,
            "published_at": datetime.now(UTC).isoformat(timespec="microseconds"),
        }
    )


def _decode_aq_event(event_channel: str, raw_payload: Any) -> EventMessage:
    """Decode an AQ `NotificationEvent` payload into an `EventMessage`."""
    now = datetime.now(UTC)
    if isinstance(raw_payload, dict):
        ev_id = str(raw_payload.get("event_id") or uuid.uuid4().hex)
        body: Any = raw_payload["payload"] if isinstance(raw_payload.get("payload"), dict) else dict(raw_payload)
        meta: Any = raw_payload.get("metadata")
        attempts = _parse_aq_attempts(raw_payload.get("attempts"))
    else:
        text = (
            bytes(raw_payload).decode("utf-8")
            if isinstance(raw_payload, (bytes, bytearray, memoryview))
            else str(raw_payload)
        )
        parsed: Any = None
        with contextlib.suppress(TypeError, ValueError):
            parsed = decode_json(text)
        attempts = _parse_aq_attempts(parsed.get("attempts")) if isinstance(parsed, dict) else 1
        try:
            decoded = decode_notify_payload(event_channel, text)
            ev_id, body, meta = decoded.event_id, decoded.payload, decoded.metadata
        except (SQLSpecError, TypeError, ValueError):
            if parsed is None:
                parsed = decode_json(text)
            if isinstance(parsed, dict):
                ev_id = str(parsed.get("event_id") or uuid.uuid4().hex)
                body = parsed.get("payload") if isinstance(parsed.get("payload"), dict) else parsed
                meta = parsed.get("metadata")
            else:
                ev_id, body, meta = uuid.uuid4().hex, {"value": parsed}, None
    return EventMessage(
        event_id=ev_id,
        channel=event_channel,
        payload=body if isinstance(body, dict) else {"value": body},
        metadata=meta if isinstance(meta, dict) else None,
        attempts=attempts,
        available_at=now,
        lease_expires_at=None,
        created_at=now,
    )


def _row_to_oracle_event_message(row: Any, event_id: str, fallback_channel: str) -> EventMessage:
    """Convert a claimed Oracle event queue row into an `EventMessage`."""
    return build_event_message_from_row(
        row,
        fallback_channel,
        event_id=event_id,
        json_loads=oracle_json_loads,
        row_value=oracle_row_value,
        ensure_utc=oracle_ensure_utc,
    )
