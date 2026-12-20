"""Cloud Spanner hash-sharded event queue store with ``BYTES`` payloads and TTL deletion policy."""

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Literal, NotRequired
from uuid import uuid4

from sqlspec.config import EventsConfig
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.sync_tools import async_

from vertebra.extensions.sqlspec.adapters.spanner.core import (
    farm_fingerprint_shard,
    normalize_spanner_dialect,
    parse_utc_timestamp,
    validate_spanner_identifier,
)
from vertebra.extensions.sqlspec.events import AdapterEventQueueStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "SpannerEventQueueStore",
    "SpannerEventsConfig",
)


class SpannerEventsConfig(EventsConfig, total=False):
    """Typed extension configuration keys supported by ``SpannerEventQueueStore``."""

    cleanup_on_ack: NotRequired[bool]
    """Delete acknowledged event rows immediately on acknowledgement."""
    table_options: NotRequired[str]
    """Raw GoogleSQL ``OPTIONS (...)`` clause contents appended to ``CREATE TABLE``."""
    index_options: NotRequired[str]
    """Raw GoogleSQL ``OPTIONS (...)`` clause contents appended to ``CREATE INDEX``."""


class SpannerEventQueueStore(AdapterEventQueueStore[Any]):
    """Cloud Spanner event queue store using ``FARM_FINGERPRINT`` sharding, ``BYTES``, and TTL."""

    __slots__ = ("_cleanup_on_ack", "_index_options", "_retention_days", "_shard_count", "_table_options")

    adapter_name = "vertebra_spanner"
    extension_config_options: ClassVar[frozenset[str]] = AdapterEventQueueStore.extension_config_options | frozenset(
        {"index_options", "table_options"}
    )
    _check_index_existence: ClassVar[bool] = True

    def __init__(self, config: Any) -> None:
        super().__init__(config)
        settings = self._extension_settings
        self._cleanup_on_ack = bool(settings.get("cleanup_on_ack", False))
        self._shard_count = max(1, int(settings.get("shard_count", 16) or 16))
        retention_seconds = int(settings.get("retention_seconds", 7 * 86400) or (7 * 86400))
        self._retention_days = max(1, retention_seconds // 86400)
        self._table_options = self._normalize_ddl_options(settings.get("table_options"), "table_options")
        self._index_options = self._normalize_ddl_options(settings.get("index_options"), "index_options")
        dialect = self._dialect()
        self._reject_spangres_ddl_options(dialect, "table_options", self._table_options)
        self._reject_spangres_ddl_options(dialect, "index_options", self._index_options)

    def ddl_statements(self) -> tuple[str, ...]:
        """Return idempotent Cloud Spanner queue table and covering index DDL statements."""
        return tuple(self.create_statements())

    def drop_statements(self) -> list[str]:
        """Return idempotent Cloud Spanner ``DROP INDEX`` and ``DROP TABLE`` statements."""
        table = validate_spanner_identifier(self.table_name, "queue_table")
        index_name = validate_spanner_identifier(self._index_name(), "queue_index")
        schema_name, _ = self._split_table_name()
        qualified_index = f"{schema_name}.{index_name}" if schema_name else index_name
        return [f"DROP INDEX IF EXISTS {qualified_index}", f"DROP TABLE IF EXISTS {table}"]

    def compute_shard_id(self, event_id: str) -> int:
        """Return the deterministic hash shard prefix for ``event_id``."""
        return farm_fingerprint_shard(event_id, self._shard_count)

    def create_tables_sync(self) -> None:
        """Create the Spanner event queue table and covering index synchronously."""
        with self._config.provide_session(transaction=False) as driver:
            for stmt in self.create_statements():
                driver.execute(stmt)

    async def create_tables(self) -> None:
        """Create the Spanner event queue table and covering index asynchronously."""
        if not self._is_async_config():
            await async_(self.create_tables_sync)()
            return
        async with self._config.provide_session(transaction=False) as driver:
            for stmt in self.create_statements():
                await driver.execute(stmt)

    def publish_sync(
        self,
        channel: str,
        payload: Mapping[str, Any] | bytes | str,
        *,
        event_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Publish an event record synchronously into a hash-sharded row."""
        sql, params, record = self._prepare_publish(channel, payload, event_id=event_id, metadata=metadata)
        with self._config.provide_session(transaction=True) as driver:
            driver.execute(sql, params)
        return record

    async def publish(
        self,
        channel: str,
        payload: Mapping[str, Any] | bytes | str,
        *,
        event_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Publish an event record asynchronously into a hash-sharded row."""
        if not self._is_async_config():
            return await async_(self.publish_sync)(channel, payload, event_id=event_id, metadata=metadata)
        sql, params, record = self._prepare_publish(channel, payload, event_id=event_id, metadata=metadata)
        async with self._config.provide_session(transaction=True) as driver:
            await driver.execute(sql, params)
        return record

    def consume_sync(self, channel: str, *, limit: int = 50) -> list[dict[str, Any]]:
        """Consume pending events via a lock-free ``ReadOnly`` snapshot."""
        sql, params = self._consume_query(channel, limit)
        with self._config.provide_session(transaction=False, read_only=True) as driver:
            rows = driver.select(sql, params)
        return self._decode_event_rows(rows)

    async def consume(self, channel: str, *, limit: int = 50) -> list[dict[str, Any]]:
        """Consume pending events asynchronously via a lock-free ``ReadOnly`` snapshot."""
        if not self._is_async_config():
            return await async_(self.consume_sync)(channel, limit=limit)
        sql, params = self._consume_query(channel, limit)
        async with self._config.provide_session(transaction=False, read_only=True) as driver:
            rows = await driver.select(sql, params)
        return self._decode_event_rows(rows)

    def ack_sync(self, event_id: str) -> bool:
        """Acknowledge or delete ``event_id`` by point key ``(shard_id, event_id)``."""
        sql, params = self._ack_query(event_id)
        with self._config.provide_session(transaction=True) as driver:
            res = driver.execute(sql, params)
        return self._rows_affected_positive(res)

    async def ack(self, event_id: str) -> bool:
        """Acknowledge or delete ``event_id`` asynchronously by point key ``(shard_id, event_id)``."""
        if not self._is_async_config():
            return await async_(self.ack_sync)(event_id)
        sql, params = self._ack_query(event_id)
        async with self._config.provide_session(transaction=True) as driver:
            res = await driver.execute(sql, params)
        return self._rows_affected_positive(res)

    def _schema_target(self) -> SchemaTarget:
        schema_name, bare_table = self._split_table_name()
        parse_dialect = "postgres" if self._dialect() == "spangres" else "spanner"
        return SchemaTarget.from_ddl(bare_table, self.create_statements()[0], schema=schema_name, dialect=parse_dialect)

    def _prepare_publish(
        self,
        channel: str,
        payload: Mapping[str, Any] | bytes | str,
        *,
        event_id: str | None,
        metadata: Mapping[str, Any] | None,
    ) -> tuple[str, dict[str, Any], dict[str, Any]]:
        eid = event_id or uuid4().hex
        shard_id = self.compute_shard_id(eid)
        now = datetime.now(UTC)
        expires_at = now + timedelta(days=self._retention_days)
        table = validate_spanner_identifier(self.table_name, "queue_table")
        payload_bytes = self._encode_payload_bytes(payload)
        metadata_dict = dict(metadata) if metadata is not None else None
        sql = (
            f"INSERT INTO {table} "
            "(shard_id, event_id, channel, payload_json, metadata_json, status, available_at, created_at, expires_at) "
            f"VALUES (@shard_id, @event_id, @channel, @payload_json, {self._metadata_expr(self._dialect())}, "
            "@status, @available_at, @created_at, @expires_at)"
        )
        params = {
            "shard_id": shard_id,
            "event_id": eid,
            "channel": channel,
            "payload_json": payload_bytes,
            "metadata_json": encode_json(metadata_dict) if metadata_dict is not None else None,
            "status": "PENDING",
            "available_at": now.isoformat(),
            "created_at": now.isoformat(),
            "expires_at": expires_at.isoformat(),
        }
        record = {
            "shard_id": shard_id,
            "event_id": eid,
            "channel": channel,
            "payload": self._decode_payload_value(payload_bytes),
            "metadata": metadata_dict,
            "status": "PENDING",
            "created_at": now,
            "expires_at": expires_at,
        }
        return sql, params, record

    def _consume_query(self, channel: str, limit: int) -> tuple[str, dict[str, Any]]:
        table = validate_spanner_identifier(self.table_name, "queue_table")
        sql = (
            "SELECT shard_id, event_id, channel, payload_json, metadata_json, status, created_at, expires_at "
            f"FROM {table} WHERE channel = @channel AND status = @status ORDER BY available_at ASC LIMIT @limit"
        )
        return sql, {"channel": channel, "status": "PENDING", "limit": int(limit)}

    def _decode_event_rows(self, rows: Any) -> list[dict[str, Any]]:
        return [
            {
                "shard_id": int(row["shard_id"]),
                "event_id": str(row["event_id"]),
                "channel": str(row["channel"]),
                "payload": self._decode_payload_value(row.get("payload_json")),
                "metadata": self._decode_payload_value(row.get("metadata_json"))
                if row.get("metadata_json") is not None
                else None,
                "status": str(row["status"]),
                "created_at": parse_utc_timestamp(row["created_at"]) if row.get("created_at") is not None else None,
                "expires_at": parse_utc_timestamp(row["expires_at"]) if row.get("expires_at") is not None else None,
            }
            for row in rows
        ]

    def _ack_query(self, event_id: str) -> tuple[str, dict[str, Any]]:
        table = validate_spanner_identifier(self.table_name, "queue_table")
        shard_id = self.compute_shard_id(event_id)
        if self._cleanup_on_ack:
            return (
                f"DELETE FROM {table} WHERE shard_id = @shard_id AND event_id = @event_id",
                {"shard_id": shard_id, "event_id": event_id},
            )
        sql = (
            f"UPDATE {table} SET status = @status, acknowledged_at = @acknowledged_at "
            "WHERE shard_id = @shard_id AND event_id = @event_id"
        )
        return sql, {
            "status": "ACKED",
            "acknowledged_at": datetime.now(UTC).isoformat(),
            "shard_id": shard_id,
            "event_id": event_id,
        }

    @staticmethod
    def _rows_affected_positive(res: Any) -> bool:
        return int(getattr(res, "rows_affected", 0) or getattr(res, "num_rows", 0) or 0) > 0

    def _dialect(self) -> Literal["googlesql", "spangres"]:
        return normalize_spanner_dialect(
            getattr(self._config, "spanner_dialect", None) or getattr(self._config, "dialect", "googlesql")
        )

    def _is_async_config(self) -> bool:
        return bool(getattr(self._config, "is_async", False))

    def _split_table_name(self) -> tuple[str | None, str]:
        table = validate_spanner_identifier(self.table_name, "queue_table")
        schema_name, dot, bare_table = table.partition(".")
        return (schema_name, bare_table) if dot else (None, table)

    def _column_types(self) -> tuple[str, str, str]:
        return (
            ("BYTEA", "JSONB", "TIMESTAMPTZ") if self._dialect() == "spangres" else ("BYTES(MAX)", "JSON", "TIMESTAMP")
        )

    def _string_type(self, length: int) -> str:
        return f"VARCHAR({length})" if self._dialect() == "spangres" else f"STRING({length})"

    def _integer_type(self) -> str:
        return "BIGINT" if self._dialect() == "spangres" else "INT64"

    def _timestamp_default(self) -> str:
        return "CURRENT_TIMESTAMP" if self._dialect() == "spangres" else "CURRENT_TIMESTAMP()"

    def _primary_key_syntax(self) -> str:
        return ", PRIMARY KEY (shard_id, event_id)" if self._dialect() == "spangres" else ""

    def _table_ddl(self) -> str:
        table = validate_spanner_identifier(self.table_name, "queue_table")
        payload_type, metadata_type, timestamp_type = self._column_types()
        dialect = self._dialect()
        if dialect == "spangres":
            self._reject_spangres_ddl_options(dialect, "table_options", self._table_options)
            return (
                f"CREATE TABLE {table} (shard_id BIGINT NOT NULL, event_id VARCHAR(64) NOT NULL, "
                f"channel VARCHAR(128) NOT NULL, payload_json {payload_type} NOT NULL, "
                f"metadata_json {metadata_type}, status VARCHAR(32) NOT NULL DEFAULT 'PENDING', "
                f"available_at {timestamp_type} NOT NULL, lease_expires_at {timestamp_type}, "
                f"attempts BIGINT NOT NULL DEFAULT 0, created_at {timestamp_type} NOT NULL, "
                f"expires_at {timestamp_type} NOT NULL, acknowledged_at {timestamp_type}, "
                f"PRIMARY KEY (shard_id, event_id)) TTL INTERVAL '{self._retention_days} days' ON expires_at"
            )
        options_clause = f", OPTIONS ({self._table_options})" if self._table_options else ""
        return (
            f"CREATE TABLE {table} ("
            f"shard_id INT64 NOT NULL DEFAULT (MOD(ABS(FARM_FINGERPRINT(event_id)), {self._shard_count})), "
            f"event_id STRING(64) NOT NULL, channel STRING(128) NOT NULL, "
            f"payload_json {payload_type} NOT NULL, metadata_json {metadata_type}, "
            "status STRING(32) NOT NULL DEFAULT ('PENDING'), "
            f"available_at {timestamp_type} NOT NULL OPTIONS (allow_commit_timestamp = true), "
            f"lease_expires_at {timestamp_type}, attempts INT64 NOT NULL DEFAULT (0), "
            f"created_at {timestamp_type} NOT NULL OPTIONS (allow_commit_timestamp = true), "
            f"expires_at {timestamp_type} NOT NULL, acknowledged_at {timestamp_type}"
            ") PRIMARY KEY (shard_id, event_id), "
            f"ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 0 DAY)){options_clause}"
        )

    def _index_ddl(self) -> str | None:
        table = validate_spanner_identifier(self.table_name, "queue_table")
        index_name = validate_spanner_identifier(self._index_name(), "queue_index")
        dialect = self._dialect()
        if dialect == "spangres":
            self._reject_spangres_ddl_options(dialect, "index_options", self._index_options)
            return (
                f"CREATE INDEX {index_name} ON {table}(channel, status, available_at) "
                "INCLUDE (payload_json, metadata_json, created_at, expires_at)"
            )
        options_clause = f" OPTIONS ({self._index_options})" if self._index_options else ""
        return (
            f"CREATE INDEX {index_name} ON {table}(channel, status, available_at) "
            f"STORING (payload_json, metadata_json, created_at, expires_at){options_clause}"
        )

    @staticmethod
    def _normalize_ddl_options(value: Any, key: str) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            msg = f"Spanner events extension config '{key}' must be a string"
            raise ImproperConfigurationError(msg)
        cleaned = value.strip()
        if not cleaned:
            return None
        if any(token in cleaned for token in (";", "--", "/*", "*/")) or "\x00" in cleaned:
            msg = f"Spanner events extension config '{key}' contains forbidden SQL tokens"
            raise ImproperConfigurationError(msg)
        depth = 0
        for ch in cleaned:
            depth += (ch == "(") - (ch == ")")
            if depth < 0:
                msg = f"Spanner events extension config '{key}' has unbalanced parentheses"
                raise ImproperConfigurationError(msg)
        if depth != 0:
            msg = f"Spanner events extension config '{key}' has unbalanced parentheses"
            raise ImproperConfigurationError(msg)
        return cleaned

    @staticmethod
    def _reject_spangres_ddl_options(dialect: Literal["googlesql", "spangres"], key: str, value: str | None) -> None:
        if dialect == "spangres" and value and value.strip():
            msg = f"Spanner events extension config '{key}' uses GoogleSQL OPTIONS and is not supported under spangres"
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _encode_payload_bytes(payload: Any) -> bytes:
        if isinstance(payload, (bytes, bytearray, memoryview)):
            return bytes(payload)
        return payload.encode("utf-8") if isinstance(payload, str) else encode_json(payload, as_bytes=True)

    @staticmethod
    def _decode_payload_value(raw: Any) -> Any:
        if raw is None:
            return {}
        if not isinstance(raw, (str, bytes, bytearray, memoryview)):
            return raw
        try:
            return decode_json(raw)
        except ValueError:
            if not isinstance(raw, str):
                try:
                    raw = str(raw, "utf-8")
                except UnicodeDecodeError:
                    return bytes(raw)
            return raw if raw.strip() else {}

    @staticmethod
    def _metadata_expr(dialect: Literal["googlesql", "spangres"]) -> str:
        return "CAST(@metadata_json AS JSONB)" if dialect == "spangres" else "PARSE_JSON(@metadata_json)"
