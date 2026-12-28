"""SQL queue row decoding, header serialization, and operations shared by sync and async adapters."""

import re
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from functools import lru_cache
from typing import Any, ClassVar, Literal

import msgspec

from vertebra.db.driver import NotSupportedError
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueExtraColumn,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
    SyncQueueStore,
)
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.text import validate_identifier

__all__ = (
    "AsyncClaimableSqlQueueStore",
    "BaseAsyncSqlQueueStore",
    "BaseSyncSqlQueueStore",
    "SqlQueueDialect",
    "SqlStatement",
    "SyncClaimableSqlQueueStore",
    "build_queue_statistics",
    "build_renewal_result",
    "compute_next_due_delay",
    "normalize_job_ids",
    "parse_headers",
    "parse_metadata",
    "parse_table_identifier",
    "resolve_companion_table",
    "row_to_queue_entry",
    "row_to_reservation",
    "serialize_headers",
    "serialize_metadata",
    "to_optional_bytes",
    "to_optional_int",
    "validate_positive_limit",
)


def serialize_headers(headers: dict[str, str] | None) -> str | None:
    """Encode dictionary headers to a JSON string, or ``None`` when empty."""
    if not headers:
        return None
    return encode_json(headers)


def parse_headers(val: Any) -> dict[str, str]:
    """Decode a raw database headers value into a string-keyed dictionary."""
    if val is None:
        return {}
    if isinstance(val, dict):
        return {str(k): str(v) for k, v in val.items()}
    if isinstance(val, (bytes, bytearray, memoryview)):
        parsed = decode_json(bytes(val))
        return {str(k): str(v) for k, v in parsed.items()} if isinstance(parsed, dict) else {}
    if isinstance(val, str):
        parsed = decode_json(val)
        return {str(k): str(v) for k, v in parsed.items()} if isinstance(parsed, dict) else {}
    return {}


def serialize_metadata(metadata: Mapping[str, Any] | None) -> str | None:
    """Encode dictionary metadata to a JSON string, or ``None`` when empty."""
    if not metadata:
        return None
    return encode_json(dict(metadata))


def parse_metadata(val: Any) -> dict[str, Any]:
    """Decode a raw database metadata value into a string-keyed dictionary."""
    if val is None:
        return {}
    if isinstance(val, Mapping):
        return {str(k): v for k, v in val.items()}
    if isinstance(val, (bytes, bytearray, memoryview)):
        raw = bytes(val)
        if not raw:
            return {}
        parsed = decode_json(raw)
        return {str(k): v for k, v in parsed.items()} if isinstance(parsed, dict) else {}
    if isinstance(val, str):
        if not val:
            return {}
        parsed = decode_json(val)
        return {str(k): v for k, v in parsed.items()} if isinstance(parsed, dict) else {}
    return {}


def to_optional_bytes(val: Any) -> bytes | None:
    """Convert a raw binary or string database value to optional bytes."""
    if val is None:
        return None
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val)
    if isinstance(val, str):
        return val.encode("utf-8")
    return bytes(val)


def to_optional_int(val: Any) -> int | None:
    """Convert a raw numeric database value to optional int."""
    return int(val) if val is not None else None


def row_to_reservation(row: Mapping[str, Any]) -> QueueReservation:
    """Convert a database result dictionary into a ``QueueReservation``."""
    lowered = {k.lower(): v for k, v in row.items()}
    return QueueReservation(
        key=str(lowered["unique_key"]),
        job_id=str(lowered.get("job_id") or ""),
        task_name=str(lowered.get("task_name") or ""),
        created_at_ms=int(lowered.get("created_at_ms") or 0),
    )


def parse_table_identifier(table_name: str, field_name: str) -> tuple[str | None, str]:
    """Validate a bare or ``schema.table`` identifier and return ``(schema, bare_table)``."""
    validated = validate_identifier(table_name, field_name)
    parts = validated.split(".")
    if len(parts) == 1:
        return None, parts[0]
    if len(parts) == 2:
        return parts[0], parts[1]
    msg = f"{field_name} must be a bare or schema-qualified 'schema.table' identifier, got {table_name!r}"
    raise ValueError(msg)


def resolve_companion_table(override: str | None, field_name: str, schema: str | None, default_table: str) -> str:
    """Use an explicit identifier as given and inherit the queue schema for defaults."""
    if override is not None:
        schema, default_table = parse_table_identifier(override, field_name)
    return f"{schema}.{default_table}" if schema is not None else default_table


def validate_positive_limit(limit: int) -> None:
    """Reject invalid batch sizes before issuing SQL."""
    if limit <= 0:
        msg = "limit must be > 0"
        raise ValueError(msg)


def normalize_job_ids(job_ids: Sequence[str]) -> list[str]:
    """Keep nonempty identifiers in first-seen order, treating one string as a single ID."""
    if isinstance(job_ids, str):
        return [job_ids] if job_ids else []
    ids = dict.fromkeys(job_ids)
    ids.pop("", None)
    return list(ids)


def build_renewal_result(
    job_ids: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
    *,
    id_column: str = "job_id",
    cancel_column: str | None = "cancel_requested",
) -> QueueHeartbeatResult:
    """Partition requested job IDs into renewed, missed, and cancel-requested sets."""
    id_key = id_column.lower()
    flag_key = cancel_column.lower() if cancel_column is not None else None
    touched: set[str] = set()
    cancel_requested: set[str] = set()
    for row in rows:
        lowered = {k.lower(): v for k, v in row.items()}
        job_id = str(lowered[id_key])
        touched.add(job_id)
        if flag_key is not None and _is_truthy_flag(lowered.get(flag_key)):
            cancel_requested.add(job_id)
    return QueueHeartbeatResult(
        touched_job_ids=frozenset(touched),
        missed_job_ids=frozenset(job_ids) - touched,
        cancel_requested_job_ids=frozenset(cancel_requested),
    )


_QUEUE_STATISTICS_STATUSES: tuple[str, ...] = (
    "ready",
    "scheduled",
    "claimed",
    "completed",
    "dead_letter",
    "cancelled",
    "expired",
)


def build_queue_statistics(
    status_rows: Sequence[Mapping[str, Any]],
    *,
    status_map: Mapping[str, str] | None = None,
) -> dict[str, int]:
    """Assemble normalized per-status, ``dlq``, and ``total`` counts from grouped status rows."""
    stats: dict[str, int] = dict.fromkeys(_QUEUE_STATISTICS_STATUSES, 0)
    total = 0
    for row in status_rows:
        lowered = {k.lower(): v for k, v in row.items()}
        raw_status = str(lowered["status"])
        key = status_map.get(raw_status, raw_status) if status_map is not None else raw_status
        cnt = int(lowered["cnt"])
        scheduled_cnt = int(lowered.get("scheduled_cnt") or 0)
        if key == "ready" and scheduled_cnt > 0:
            stats["ready"] += max(0, cnt - scheduled_cnt)
            stats["scheduled"] += scheduled_cnt
        else:
            stats[key] = stats.get(key, 0) + cnt
        total += cnt
    stats["dlq"] = stats["dead_letter"]
    stats["total"] = total
    return stats


def compute_next_due_delay(
    due: int | float | None,
    now: int | float,
    *,
    divisor: float = 1000.0,
) -> float | None:
    """Return non-negative seconds until ``due`` relative to ``now``, or ``None``."""
    if due is None:
        return None
    return max(0.0, (float(due) - float(now)) / divisor)


def row_to_queue_entry(
    row: Mapping[str, Any],
    *,
    id_column: str = "job_id",
    max_attempts_column: str = "max_attempts",
    extra_columns: Sequence[QueueExtraColumn] = (),
) -> QueueEntry:
    """Decode a queue row, including unquoted identifiers returned in uppercase by Oracle."""
    if id_column not in row or extra_columns:
        row = {name.lower(): value for name, value in row.items()}
    error = row.get("error")
    if error is None:
        error = row.get("last_error")
    raw_metadata = row.get("metadata") if "metadata" in row else row.get("METADATA")
    merged_metadata = parse_metadata(raw_metadata)
    if extra_columns:
        merged_metadata.update({column.key: row.get(column.name.lower()) for column in extra_columns})
    return QueueEntry(
        job_id=str(row[id_column]),
        queue=str(row["queue"]),
        task_name=str(row["task_name"]),
        payload=to_optional_bytes(row.get("payload")) or b"",
        attempt=int(row["attempt"]),
        max_attempts=int(row[max_attempts_column]),
        lease_until_ms=int(row.get("lease_until_ms") or 0),
        scheduled_at_ms=to_optional_int(row.get("scheduled_at_ms")),
        headers=parse_headers(row.get("headers")),
        priority=int(row.get("priority") or 0),
        expires_at_ms=to_optional_int(row.get("expires_at_ms")),
        completed_at_ms=to_optional_int(row.get("completed_at_ms")),
        worker_id=str(row["worker_id"]) if row.get("worker_id") is not None else None,
        heartbeat_at_ms=to_optional_int(row.get("heartbeat_at_ms")),
        result=to_optional_bytes(row.get("result")),
        error=str(error) if error is not None else None,
        metadata=merged_metadata,
    )


type SqlStatement = tuple[str, tuple[Any, ...] | dict[str, Any]]
type _Pairs = list[tuple[str, Any]]

_PARAM = re.compile(r"(?<!:):([a-z][a-z0-9_]*)")


class SqlQueueDialect(msgspec.Struct, frozen=True, gc=False):
    """Bind style and schema conventions for a SQL queue store."""

    name: str
    placeholder_style: Literal["qmark", "dollar", "colon", "at"]
    named_params: bool = False
    id_column: str = "job_id"
    lease_key_column: str = "lease_key"
    lease_owner_column: str = "owner_id"
    list_predicate: Literal["in", "any"] = "in"
    limit_style: Literal["limit", "fetch_next"] = "limit"
    supports_returning: bool = False
    has_dlq_table: bool = False
    has_metadata_column: bool = True
    has_cancel_request_column: bool = True
    boolean_cancel_flag: bool = False

    def param(self, index: int, name: str) -> str:
        """Render one placeholder using a one-based positional index."""
        if self.placeholder_style == "dollar":
            return f"${index}"
        if self.placeholder_style == "qmark":
            return "?"
        return f":{name}" if self.placeholder_style == "colon" else f"@{name}"

    def bind(self, pairs: Sequence[tuple[str, Any]]) -> tuple[Any, ...] | dict[str, Any]:
        """Bind an ordered sequence of values for the underlying driver."""
        if self.named_params:
            return dict(pairs)
        if len(pairs) == 1:
            return (pairs[0][1],)
        return tuple(value for _, value in pairs)

    def in_clause(
        self, column: str, values: Sequence[Any], *, start_index: int, name_prefix: str
    ) -> tuple[str, _Pairs]:
        """Build a membership predicate and its parameters for a nonempty input."""
        if self.list_predicate == "any":
            return f"{column} = ANY({self.param(start_index, name_prefix)})", [(name_prefix, list(values))]
        pairs = [(f"{name_prefix}{i}", value) for i, value in enumerate(values)]
        placeholders = ", ".join(self.param(i, name) for i, (name, _) in enumerate(pairs, start_index))
        return f"{column} IN ({placeholders})", pairs

    def limit_clause(self, limit: int, *, next_index: int, name: str = "limit_val") -> tuple[str, _Pairs]:
        """Render a bound row limit."""
        return self.render_limit(self.param(next_index, name)), [(name, limit)]

    def render_limit(self, placeholder: str) -> str:
        """Apply this dialect's row limit syntax to a parameter placeholder."""
        return f"FETCH FIRST {placeholder} ROWS ONLY" if self.limit_style == "fetch_next" else f"LIMIT {placeholder}"

    def statement(self, template: str, **values: Any) -> SqlStatement:
        """Bind a fixed queue statement written with named placeholders."""
        if self.placeholder_style == "colon":
            return template, values
        sql, order = _compile_statement(self, template, tuple(values))
        if self.named_params:
            return sql, values
        if self.placeholder_style == "dollar":
            return sql, tuple(values.values())
        return sql, tuple(values[name] for name in order)


class _BaseSqlQueueStore:
    """Build queue statements without owning a transaction or performing driver I/O."""

    __slots__ = ("_driver", "_lease_table_name", "_notification_source", "_table_name", "_unique_keys_table_name")

    _driver: Any
    _notification_source: Any
    _table_name: str
    _lease_table_name: str
    _unique_keys_table_name: str
    _sql_dialect: ClassVar[SqlQueueDialect]
    _statistics_status_map: ClassVar[Mapping[str, str] | None] = None
    _ddl_in_transaction: ClassVar[bool] = False
    _claim_mode: ClassVar[Literal["single", "select_update", "custom"]] = "custom"
    _renew_claims_returns_rows: ClassVar[bool] = False
    _pop_dl_returns_rows: ClassVar[bool] = False
    _identity_max_retries: ClassVar[int] = 1

    @property
    def table_name(self) -> str:
        """Return the resolved jobs table identifier."""
        return self._table_name

    @property
    def lease_table_name(self) -> str:
        """Return the resolved leases table identifier."""
        return self._lease_table_name

    @property
    def unique_keys_table_name(self) -> str:
        """Return the resolved identity reservation table identifier."""
        return self._unique_keys_table_name

    def _init_sql_store(
        self,
        driver: Any,
        table_name: str,
        *,
        notification_source: Any = None,
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        self._driver = driver
        self._notification_source = notification_source
        schema, table = parse_table_identifier(table_name, "table_name")
        self._table_name = f"{schema}.{table}" if schema is not None else table
        self._lease_table_name = resolve_companion_table(
            lease_table_name, "lease_table_name", schema, "vertebra_queue_leases"
        )
        self._unique_keys_table_name = resolve_companion_table(
            unique_keys_table_name, "unique_keys_table_name", schema, "vertebra_queue_unique_keys"
        )

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    def _select_entry_columns(self) -> str:
        columns = (
            f"{self._sql_dialect.id_column}, queue, task_name, payload, attempt, max_attempts, "
            "lease_until_ms, scheduled_at_ms, headers, priority, expires_at_ms, "
            "completed_at_ms, worker_id, heartbeat_at_ms, result, error, last_error"
        )
        if self._sql_dialect.has_metadata_column:
            return f"{columns}, metadata"
        return columns

    def _decode_entry(self, row: Mapping[str, Any]) -> QueueEntry:
        return row_to_queue_entry(row, id_column=self._sql_dialect.id_column)

    def _cancel_request_column_name(self) -> str | None:
        return "cancel_requested" if self._sql_dialect.has_cancel_request_column else None

    def _cancel_true_literal(self) -> str:
        return "TRUE" if self._sql_dialect.boolean_cancel_flag else "1"

    def _cancel_false_literal(self) -> str:
        return "FALSE" if self._sql_dialect.boolean_cancel_flag else "0"

    def _claim_update(
        self, changes: str, job_id: str, attempt: int, worker_id: str | None, **values: Any
    ) -> SqlStatement:
        cancel_col = self._cancel_request_column_name()
        cancel_clear = f", {cancel_col} = {self._cancel_false_literal()}" if cancel_col is not None else ""
        sql = (
            f"UPDATE {self._table_name} SET {changes}{cancel_clear}, lease_until_ms = 0, worker_id = NULL, updated_at_ms = :now_ms "
            f"WHERE {self._sql_dialect.id_column} = :job_id AND attempt = :attempt AND status = 'claimed'"
        )
        if worker_id is not None:
            sql += " AND worker_id = :worker_id"
            values["worker_id"] = worker_id
        return self._sql_dialect.statement(sql, job_id=job_id, attempt=attempt, **values)

    def _ack_sql(self, job_id: str, *, attempt: int, worker_id: str | None) -> SqlStatement:
        return self._claim_update(
            "status = 'completed', completed_at_ms = :now_ms", job_id, attempt, worker_id, now_ms=self._now_ms()
        )

    def _nack_sql(
        self, entry: QueueEntry, *, error: str, retry_delay_s: float | None, worker_id: str | None
    ) -> SqlStatement:
        now_ms = self._now_ms()
        if entry.attempt >= entry.max_attempts or retry_delay_s is None:
            return self._claim_update(
                "status = 'dead_letter', error = :error, last_error = :error, completed_at_ms = :now_ms",
                entry.job_id,
                entry.attempt,
                worker_id,
                error=error,
                now_ms=now_ms,
            )
        return self._claim_update(
            "status = 'ready', attempt = attempt + 1, scheduled_at_ms = :retry_sched_ms, error = :error, last_error = :error",
            entry.job_id,
            entry.attempt,
            worker_id,
            retry_sched_ms=now_ms + int(retry_delay_s * 1000),
            error=error,
            now_ms=now_ms,
        )

    def _release_sql(
        self, job_id: str, *, attempt: int, worker_id: str | None, delay_seconds: float | None
    ) -> SqlStatement:
        now_ms = self._now_ms()
        scheduled = now_ms + int(delay_seconds * 1000) if delay_seconds is not None and delay_seconds > 0 else None
        return self._claim_update(
            "status = 'ready', scheduled_at_ms = :scheduled_at_ms",
            job_id,
            attempt,
            worker_id,
            scheduled_at_ms=scheduled,
            now_ms=now_ms,
        )

    def _heartbeat_sql(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> SqlStatement:
        d = self._sql_dialect
        now_ms = self._now_ms()
        pairs: _Pairs = [("lease_until_ms", now_ms + int(lease_seconds * 1000)), ("now_ms", now_ms)]
        if d.placeholder_style == "qmark":
            pairs.append(("now_ms", now_ms))
        ids, jobs = d.in_clause(d.id_column, job_ids, start_index=len(pairs) + 1, name_prefix="j")
        pairs.extend(jobs)
        pairs.append(("worker_id", worker_id))
        now = d.param(2, "now_ms")
        sql = (
            f"UPDATE {self._table_name} SET lease_until_ms = {d.param(1, 'lease_until_ms')}, "
            f"heartbeat_at_ms = {now}, updated_at_ms = {now} "
            f"WHERE {ids} AND worker_id = {d.param(len(pairs), 'worker_id')} AND status = 'claimed'"
        )
        return sql, d.bind(pairs)

    def _request_cancel_sql(self, job_id: str) -> SqlStatement:
        cancel_col = self._cancel_request_column_name()
        if cancel_col is None:
            msg = f"{type(self).__name__} does not configure a cancel_requested column"
            raise NotSupportedError(msg)
        return self._sql_dialect.statement(
            f"UPDATE {self._table_name} SET {cancel_col} = {self._cancel_true_literal()}, updated_at_ms = :now_ms "
            f"WHERE {self._sql_dialect.id_column} = :job_id AND status = 'claimed'",
            job_id=job_id,
            now_ms=self._now_ms(),
        )

    def _renew_claims_sql(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> SqlStatement:
        sql, params = self._heartbeat_sql(job_ids, worker_id=worker_id, lease_seconds=lease_seconds)
        cancel_col = self._cancel_request_column_name()
        returning = (
            f"{self._sql_dialect.id_column}, {cancel_col}" if cancel_col is not None else self._sql_dialect.id_column
        )
        return f"{sql} RETURNING {returning}", params

    def _renew_claims_select_sql(self, job_ids: Sequence[str], *, worker_id: str) -> SqlStatement:
        d = self._sql_dialect
        cancel_col = self._cancel_request_column_name()
        columns = f"{d.id_column}, {cancel_col}" if cancel_col is not None else d.id_column
        ids, jobs = d.in_clause(d.id_column, job_ids, start_index=1, name_prefix="j")
        pairs: _Pairs = [*jobs, ("worker_id", worker_id)]
        sql = (
            f"SELECT {columns} FROM {self._table_name} "
            f"WHERE {ids} AND worker_id = {d.param(len(pairs), 'worker_id')} AND status = 'claimed'"
        )
        return sql, d.bind(pairs)

    def _renewal_result(self, job_ids: Sequence[str], rows: Sequence[Mapping[str, Any]]) -> QueueHeartbeatResult:
        return build_renewal_result(
            job_ids,
            rows,
            id_column=self._sql_dialect.id_column,
            cancel_column=self._cancel_request_column_name(),
        )

    def _reap_stale_sql(self) -> SqlStatement:
        cancel_col = self._cancel_request_column_name()
        cancel_clear = f", {cancel_col} = {self._cancel_false_literal()}" if cancel_col is not None else ""
        return self._sql_dialect.statement(
            f"""
            UPDATE {self._table_name}
            SET status = CASE WHEN attempt >= max_attempts THEN 'dead_letter' ELSE 'ready' END,
                attempt = CASE WHEN attempt >= max_attempts THEN attempt ELSE attempt + 1 END,
                last_error = CASE WHEN attempt >= max_attempts THEN COALESCE(last_error, 'Visibility lease expired') ELSE last_error END,
                error = CASE WHEN attempt >= max_attempts THEN COALESCE(error, last_error, 'Visibility lease expired') ELSE error END,
                completed_at_ms = CASE WHEN attempt >= max_attempts THEN :now_ms ELSE completed_at_ms END,
                worker_id = NULL, lease_until_ms = 0{cancel_clear}, updated_at_ms = :now_ms
            WHERE status = 'claimed' AND lease_until_ms <= :now_ms
            """,
            now_ms=self._now_ms(),
        )

    def _maintenance_sql(
        self, operation: str, predicate: str, *, order_by: str, limit: int | None, **values: int
    ) -> SqlStatement:
        """Recheck eligibility on the write if a worker changed a selected row."""
        d = self._sql_dialect
        sql = f"{operation} WHERE {predicate}"
        if limit is not None:
            sql += (
                f" AND {d.id_column} IN (SELECT {d.id_column} FROM {self._table_name} WHERE {predicate} "
                f"ORDER BY {order_by} ASC {d.render_limit(':limit_val')})"
            )
            values["limit_val"] = limit
        return d.statement(sql, **values)

    def _promote_scheduled_sql(self, *, limit: int, now_ms: int | None = None) -> SqlStatement:
        return self._maintenance_sql(
            f"UPDATE {self._table_name} SET scheduled_at_ms = NULL, updated_at_ms = :now_ms",
            "status = 'ready' AND scheduled_at_ms IS NOT NULL AND scheduled_at_ms <= :now_ms",
            order_by="scheduled_at_ms",
            limit=limit,
            now_ms=self._now_ms() if now_ms is None else now_ms,
        )

    def _cancel_sql(self, job_id: str) -> SqlStatement:
        return self._interrupt_task_sql(job_id, error=None)

    def _cancel_task_sql(self, job_id: str, *, include_running: bool = False) -> SqlStatement:
        if include_running:
            return self._interrupt_task_sql(job_id, error=None)
        sql = (
            f"UPDATE {self._table_name} SET status = 'cancelled', lease_until_ms = 0, worker_id = NULL, "
            f"completed_at_ms = :now_ms, updated_at_ms = :now_ms "
            f"WHERE {self._sql_dialect.id_column} = :job_id AND status = 'ready'"
        )
        return self._sql_dialect.statement(sql, job_id=job_id, now_ms=self._now_ms())

    def _cancel_claimed_sql(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> SqlStatement:
        changes = "status = 'cancelled', completed_at_ms = :now_ms"
        values: dict[str, Any] = {"now_ms": self._now_ms()}
        if error is not None:
            changes += ", error = :error, last_error = :error"
            values["error"] = error
        return self._claim_update(changes, job_id, attempt, worker_id, **values)

    def _get_entry_sql(self, job_id: str) -> SqlStatement:
        d = self._sql_dialect
        sql = f"SELECT {self._select_entry_columns()} FROM {self._table_name} WHERE {d.id_column} = {d.param(1, 'job_id')}"
        return sql, d.bind((("job_id", job_id),))

    def _get_entry_status_sql(self, job_id: str) -> SqlStatement:
        d = self._sql_dialect
        sql = f"SELECT status FROM {self._table_name} WHERE {d.id_column} = {d.param(1, 'job_id')}"
        return sql, d.bind((("job_id", job_id),))

    def _list_entries_sql(self, queue: str | None, status: str | None, limit: int) -> SqlStatement:
        d = self._sql_dialect
        pairs = [(name, value) for name, value in (("queue", queue), ("status", status)) if value is not None]
        conditions = " AND ".join(f"{name} = {d.param(i, name)}" for i, (name, _) in enumerate(pairs, 1))
        where = f"WHERE {conditions}" if conditions else ""
        rows, binds = d.limit_clause(limit, next_index=len(pairs) + 1)
        sql = f"SELECT {self._select_entry_columns()} FROM {self._table_name} {where} ORDER BY created_at_ms ASC {rows}"
        return sql, d.bind([*pairs, *binds])

    def _cleanup_terminal_sql(self, before_ms: int, limit: int | None) -> SqlStatement:
        return self._maintenance_sql(
            f"DELETE FROM {self._table_name}",
            "status IN ('completed', 'cancelled', 'dead_letter', 'expired') "
            "AND COALESCE(completed_at_ms, updated_at_ms) < :before_ms",
            order_by="COALESCE(completed_at_ms, updated_at_ms)",
            limit=limit,
            before_ms=before_ms,
        )

    def _cleanup_expired_unique_keys_sql(self, before_ms: int) -> SqlStatement:
        return self._sql_dialect.statement(
            f"DELETE FROM {self._unique_keys_table_name} WHERE expires_at_ms IS NOT NULL AND expires_at_ms <= :before_ms",
            before_ms=before_ms,
        )

    def _get_entry_by_key_sql(self, key: str, queue: str | None) -> SqlStatement:
        d = self._sql_dialect
        sql = (
            f"SELECT {self._select_entry_columns()} FROM {self._table_name} WHERE {d.id_column} IN "
            f"(SELECT {d.id_column} FROM {self._unique_keys_table_name} WHERE unique_key = {d.param(1, 'key')})"
        )
        if queue is None:
            return sql, d.bind((("key", key),))
        return f"{sql} AND queue = {d.param(2, 'queue')}", d.bind((("key", key), ("queue", queue)))

    def _get_reservation_sql(self, key: str) -> SqlStatement:
        return self._sql_dialect.statement(
            f"SELECT unique_key, job_id, task_name, created_at_ms FROM {self._unique_keys_table_name} "
            "WHERE unique_key = :key AND (expires_at_ms IS NULL OR expires_at_ms > :now_ms)",
            key=key,
            now_ms=self._now_ms(),
        )

    def _reset_identity_sql(self, key: str, expected_job_id: str | None) -> SqlStatement:
        sql = f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = :key"
        if expected_job_id is None:
            return self._sql_dialect.statement(sql, key=key)
        sql += f" AND {self._sql_dialect.id_column} = :expected_job_id"
        return self._sql_dialect.statement(sql, key=key, expected_job_id=expected_job_id)

    def _assign_worker_sql(self, job_id: str, *, worker_id: str, attempt: int) -> SqlStatement:
        return self._sql_dialect.statement(
            f"UPDATE {self._table_name} SET worker_id = :worker_id, updated_at_ms = :now_ms "
            f"WHERE {self._sql_dialect.id_column} = :job_id AND attempt = :attempt AND status = 'claimed'",
            job_id=job_id,
            worker_id=worker_id,
            attempt=attempt,
            now_ms=self._now_ms(),
        )

    def _touch_heartbeats_sql(self, job_ids: Sequence[str], heartbeat_at_ms: int) -> SqlStatement:
        d = self._sql_dialect
        ids, jobs = d.in_clause(d.id_column, job_ids, start_index=3, name_prefix="j")
        sql = (
            f"UPDATE {self._table_name} SET heartbeat_at_ms = {d.param(1, 'heartbeat_at_ms')}, "
            f"updated_at_ms = {d.param(2, 'now_ms')} WHERE status = 'claimed' AND {ids}"
        )
        return sql, d.bind([("heartbeat_at_ms", heartbeat_at_ms), ("now_ms", self._now_ms()), *jobs])

    def _null_heartbeats_sql(self, job_ids: Sequence[str]) -> SqlStatement:
        d = self._sql_dialect
        ids, jobs = d.in_clause(d.id_column, job_ids, start_index=2, name_prefix="j")
        sql = (
            f"UPDATE {self._table_name} SET heartbeat_at_ms = NULL, updated_at_ms = {d.param(1, 'now_ms')} WHERE {ids}"
        )
        return sql, d.bind([("now_ms", self._now_ms()), *jobs])

    def _interrupt_task_sql(self, job_id: str, *, error: str | None) -> SqlStatement:
        errors = ", error = :error, last_error = :error" if error is not None else ""
        sql = (
            f"UPDATE {self._table_name} SET status = 'cancelled', lease_until_ms = 0, worker_id = NULL, "
            f"completed_at_ms = :now_ms, updated_at_ms = :now_ms{errors} "
            f"WHERE {self._sql_dialect.id_column} = :job_id AND status IN ('ready', 'claimed')"
        )
        if error is None:
            return self._sql_dialect.statement(sql, job_id=job_id, now_ms=self._now_ms())
        return self._sql_dialect.statement(sql, job_id=job_id, now_ms=self._now_ms(), error=error)

    def _replace_payload_sql(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> SqlStatement:
        status_predicate = {
            "unfinished": "status IN ('ready', 'claimed')",
            "unclaimed": "status = 'ready'",
            "claimed": "status = 'claimed'",
        }[status_scope]
        return self._sql_dialect.statement(
            f"UPDATE {self._table_name} SET payload = :payload, updated_at_ms = :now_ms "
            f"WHERE {self._sql_dialect.id_column} = :job_id AND attempt = :attempt "
            f"AND payload = :expected AND {status_predicate}",
            payload=payload,
            now_ms=self._now_ms(),
            job_id=job_id,
            attempt=attempt,
            expected=expected,
        )

    def _get_statistics_sql(self, queue: str | None) -> SqlStatement:
        now_ms = self._now_ms()
        where = " WHERE queue = :queue" if queue is not None else ""
        sql = (
            "SELECT status, COUNT(*) AS cnt, "
            "SUM(CASE WHEN status = 'ready' AND scheduled_at_ms IS NOT NULL "
            "AND scheduled_at_ms > :now_ms THEN 1 ELSE 0 END) AS scheduled_cnt "
            f"FROM {self._table_name}{where} GROUP BY status"
        )
        if queue is not None:
            return self._sql_dialect.statement(sql, now_ms=now_ms, queue=queue)
        return self._sql_dialect.statement(sql, now_ms=now_ms)

    def _expire_overdue_sql(self, now_ms: int, limit: int | None) -> SqlStatement:
        return self._maintenance_sql(
            f"UPDATE {self._table_name} SET status = 'expired', lease_until_ms = 0, worker_id = NULL, "
            "completed_at_ms = :now_ms, updated_at_ms = :now_ms",
            "status = 'ready' AND expires_at_ms IS NOT NULL AND expires_at_ms <= :now_ms",
            order_by="expires_at_ms",
            limit=limit,
            now_ms=now_ms,
        )

    def _next_due_delay_sql(self, queues: Sequence[str], *, now_ms: int) -> SqlStatement:
        d = self._sql_dialect
        lanes, pairs = d.in_clause("queue", queues, start_index=1, name_prefix="q")
        sql = (
            f"SELECT MIN(scheduled_at_ms) AS min_sched FROM {self._table_name} "
            f"WHERE {lanes} AND status = 'ready' AND scheduled_at_ms > {d.param(len(pairs) + 1, 'now_ms')}"
        )
        pairs.append(("now_ms", now_ms))
        return sql, d.bind(pairs)

    def _release_unique_key_sql(self, key: str) -> SqlStatement:
        return self._reset_identity_sql(key, None)

    def _ddl_statements(self) -> tuple[str, ...]:
        raise NotImplementedError

    @staticmethod
    def _is_ignored_ddl_error(exc: Exception) -> bool:
        _ = exc
        return False

    def _wakeup_channel(self, entry: QueueEntry) -> str:
        return f"vtb:queue:{entry.queue}"

    def _enqueue_sql(self, entry: QueueEntry, job_id: str, now_ms: int) -> SqlStatement:
        raise NotImplementedError

    def _claim_sql(self, queues: Sequence[str], *, limit: int, worker_id: str, lease_seconds: float) -> SqlStatement:
        raise NotImplementedError

    def _claim_job_sql(
        self, job_id: str, *, worker_id: str, lease_seconds: float, expected_attempt: int | None
    ) -> SqlStatement:
        raise NotImplementedError

    def _claim_select_sql(self, queues: Sequence[str], *, now_ms: int, limit: int) -> SqlStatement:
        raise NotImplementedError

    def _claim_job_select_sql(self, job_id: str, now_ms: int) -> SqlStatement:
        raise NotImplementedError

    def _claim_update_sql(
        self, row: Mapping[str, Any], *, worker_id: str, lease_until_ms: int, now_ms: int
    ) -> tuple[str, tuple[Any, ...] | dict[str, Any], dict[str, Any]]:
        raise NotImplementedError

    def _pop_dead_letter_sql(self, job_id: str) -> SqlStatement:
        raise NotImplementedError

    def _dead_letter_select_sql(self, job_id: str) -> SqlStatement:
        raise NotImplementedError

    def _dead_letter_delete_sql(self, job_id: str) -> SqlStatement:
        return self._sql_dialect.statement(
            f"DELETE FROM {self._table_name} WHERE {self._sql_dialect.id_column} = :job_id AND status = 'dead_letter'",
            job_id=job_id,
        )

    def _reserve_identity_sql(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None
    ) -> SqlStatement:
        raise NotImplementedError

    def _reserve_unique_key_sql(self, key: str, ttl_seconds: float) -> SqlStatement:
        raise NotImplementedError

    def _acquire_lease_sql(self, lease_key: str, owner_id: str, ttl_seconds: float) -> SqlStatement:
        raise NotImplementedError

    def _release_lease_sql(self, lease_key: str, *, owner_id: str) -> SqlStatement:
        d = self._sql_dialect
        return d.statement(
            f"DELETE FROM {self._lease_table_name} WHERE {d.lease_key_column} = :lease_key AND {d.lease_owner_column} = :owner_id",
            lease_key=lease_key,
            owner_id=owner_id,
        )


class BaseSyncSqlQueueStore(_BaseSqlQueueStore, SyncQueueStore, SyncQueueCancelRequestCapable, SyncQueuePayloadCapable):
    """Execute common synchronous queue operations with adapter-specific SQL hooks."""

    __slots__ = ()

    def _execute_write_won(self, sql: str, params: Any) -> bool:
        if self._sql_dialect.supports_returning:
            return len(self._driver.select(sql, params)) > 0
        return bool(self._driver.execute(sql, params) > 0)

    def _reserve_identity_with(self, key: str, build_sql: Callable[[], SqlStatement]) -> QueueReservation | None:
        if self._identity_max_retries <= 1:
            if self._execute_write_won(*build_sql()):
                return None
            return self.get_reservation(key)
        for _ in range(self._identity_max_retries):
            if self._execute_write_won(*build_sql()):
                return None
            existing = self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {self._identity_max_retries} attempts"
        raise RuntimeError(msg)

    def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        stmts = self._ddl_statements()
        if self._ddl_in_transaction:
            with self._driver.transaction():
                for stmt in stmts:
                    self._driver.execute(stmt)
            return
        for stmt in stmts:
            try:
                self._driver.execute(stmt)
            except Exception as exc:
                if self._is_ignored_ddl_error(exc):
                    continue
                raise

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional notification wakeup."""
        jid = entry.job_id or uuid.uuid4().hex
        self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            self._notification_source.publish(self._wakeup_channel(entry), f"wakeup:{jid}")
        return jid

    def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease."""
        if self._claim_mode == "custom":
            raise NotImplementedError
        validate_positive_limit(limit)
        if not queues:
            return []
        if self._claim_mode == "single":
            rows = self._driver.select(
                *self._claim_sql(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)
            )
            return [self._decode_entry(row) for row in rows]
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        results: list[QueueEntry] = []
        with self._driver.transaction():
            for row in self._driver.select(*self._claim_select_sql(queues, now_ms=now_ms, limit=limit)):
                upd_sql, upd_params, lowered = self._claim_update_sql(
                    row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
                )
                self._driver.execute(upd_sql, upd_params)
                results.append(self._decode_entry(lowered))
        return results

    def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        if self._sql_dialect.supports_returning or self._pop_dl_returns_rows:
            rows = self._driver.select(*self._pop_dead_letter_sql(job_id))
            return self._decode_entry(rows[0]) if rows else None
        select_sql, select_params = self._dead_letter_select_sql(job_id)
        with self._driver.transaction():
            row = self._driver.select_one_or_none(select_sql, select_params)
            if row is None:
                return None
            self._driver.execute(*self._dead_letter_delete_sql(job_id))
            return self._decode_entry(row)

    def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        return self._reserve_identity_with(
            key,
            lambda: self._reserve_identity_sql(key, job_id=job_id, task_name=task_name, ttl_seconds=ttl_seconds),
        )

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return self._execute_write_won(*self._reserve_unique_key_sql(key, ttl_seconds))

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return self._execute_write_won(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))

    def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Enqueue each entry and return its assigned identifier in input order."""
        return [self.enqueue(entry) for entry in entries]

    def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Acknowledge an active claim fenced by attempt and optional worker."""
        sql, params = self._ack_sql(job_id, attempt=attempt, worker_id=worker_id)
        return bool(self._driver.execute(sql, params) > 0)

    def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Retry a failed claim or dead-letter it after the final attempt."""
        entry = self.get_entry(job_id)
        if entry is None or entry.attempt != attempt:
            return False
        if worker_id is not None and entry.worker_id is not None and entry.worker_id != worker_id:
            return False
        sql, params = self._nack_sql(entry, error=error, retry_delay_s=retry_delay_s, worker_id=worker_id)
        return bool(self._driver.execute(sql, params) > 0)

    def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claim to the queue without consuming an attempt."""
        sql, params = self._release_sql(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)
        return bool(self._driver.execute(sql, params) > 0)

    def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend active claims held by this worker."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        sql, params = self._heartbeat_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds)
        return int(self._driver.execute(sql, params))

    def request_cancel(self, job_id: str) -> bool:
        """Flag a claimed job as cancel-requested without clearing its worker lease."""
        return bool(self._driver.execute(*self._request_cancel_sql(job_id)) > 0)

    def renew_claims(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> QueueHeartbeatResult:
        """Renew leases for ``job_ids`` and report renewed, missed, and cancel-requested jobs."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        if self._sql_dialect.supports_returning or self._renew_claims_returns_rows:
            rows = self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
            return self._renewal_result(ids, rows)
        affected = int(
            self._driver.execute(*self._heartbeat_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        )
        if affected <= 0:
            return QueueHeartbeatResult(missed_job_ids=frozenset(ids))
        rows = self._driver.select(*self._renew_claims_select_sql(ids, worker_id=worker_id))
        return self._renewal_result(ids, rows)

    def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Retry or dead-letter claims whose stored lease deadline has passed."""
        return int(self._driver.execute(*self._reap_stale_sql()))

    def promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int:
        """Promote up to limit scheduled jobs due at the given cutoff."""
        validate_positive_limit(limit)
        return int(self._driver.execute(*self._promote_scheduled_sql(limit=limit, now_ms=now_ms)))

    def cancel(self, job_id: str) -> bool:
        """Cancel a pending or claimed job."""
        return bool(self._driver.execute(*self._cancel_sql(job_id)) > 0)

    def cancel_task(self, job_id: str, *, include_running: bool = False) -> bool:
        """Cancel a queued job, or also interrupt a claimed running job when ``include_running`` is True."""
        return bool(self._driver.execute(*self._cancel_task_sql(job_id, include_running=include_running)) > 0)

    def cancel_claimed(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> bool:
        """Cancel a claimed job fenced by attempt and optional worker identifier."""
        sql, params = self._cancel_claimed_sql(job_id, attempt=attempt, worker_id=worker_id, error=error)
        return bool(self._driver.execute(sql, params) > 0)

    def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a job by identifier."""
        row = self._driver.select_one_or_none(*self._get_entry_sql(job_id))
        return self._decode_entry(row) if row is not None else None

    def get_entry_status(self, job_id: str) -> str | None:
        """Retrieve the stored job status, if present."""
        row = self._driver.select_one_or_none(*self._get_entry_status_sql(job_id))
        status = row.get("status", row.get("STATUS")) if row is not None else None
        return str(status) if status is not None else None

    def list_entries(
        self, queue: str | None = None, *, status: str | None = None, limit: int = 100
    ) -> list[QueueEntry]:
        """List entries matching the optional queue and status filters."""
        validate_positive_limit(limit)
        rows = self._driver.select(*self._list_entries_sql(queue, status, limit))
        return [self._decode_entry(row) for row in rows]

    def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status, DLQ, and total counts."""
        rows = self._driver.select(*self._get_statistics_sql(queue))
        return build_queue_statistics(rows, status_map=self._statistics_status_map)

    def replace_payload(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> bool:
        """Atomically replace a job's payload when status scope, attempt, and expected bytes match."""
        sql, params = self._replace_payload_sql(
            job_id, attempt=attempt, expected=expected, payload=payload, status_scope=status_scope
        )
        return bool(self._driver.execute(sql, params) > 0)

    def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Prune terminal jobs and expired reservations, preserving permanent reservations."""
        if limit is not None:
            validate_positive_limit(limit)
        count = self._driver.execute(*self._cleanup_terminal_sql(before_ms, limit))
        self._driver.execute(*self._cleanup_expired_unique_keys_sql(before_ms))
        return int(count)

    def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Find a job matching a reservation or idempotency key."""
        row = self._driver.select_one_or_none(*self._get_entry_by_key_sql(key, queue))
        return self._decode_entry(row) if row is not None else None

    def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation."""
        row = self._driver.select_one_or_none(*self._get_reservation_sql(key))
        return row_to_reservation(row) if row is not None else None

    def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release a reservation only if the optional owner matches."""
        return bool(self._driver.execute(*self._reset_identity_sql(key, expected_job_id)) > 0)

    def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Assign a worker to the specified claim attempt."""
        sql, params = self._assign_worker_sql(job_id, worker_id=worker_id, attempt=attempt)
        return bool(self._driver.execute(sql, params) > 0)

    def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update heartbeat times for active claims."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        return int(self._driver.execute(*self._touch_heartbeats_sql(ids, heartbeat_at_ms)))

    def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear heartbeat times for the given jobs."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        return int(self._driver.execute(*self._null_heartbeats_sql(ids)))

    def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Cancel a pending or active job with optional error detail."""
        return bool(self._driver.execute(*self._interrupt_task_sql(job_id, error=error)) > 0)

    def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Expire jobs that have reached their deadline."""
        if limit is not None:
            validate_positive_limit(limit)
        return int(self._driver.execute(*self._expire_overdue_sql(now_ms, limit)))

    def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return seconds until the next scheduled job across the supplied queues."""
        if not queues:
            return None
        now_ms = self._now_ms()
        row = self._driver.select_one_or_none(*self._next_due_delay_sql(queues, now_ms=now_ms))
        due = row.get("min_sched", row.get("MIN_SCHED")) if row is not None else None
        return compute_next_due_delay(due, now_ms)

    def release_unique_key(self, key: str) -> bool:
        """Release a unique key."""
        return bool(self._driver.execute(*self._release_unique_key_sql(key)) > 0)

    def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a lease only if its owner still matches."""
        return bool(self._driver.execute(*self._release_lease_sql(lease_key, owner_id=owner_id)) > 0)

    def close(self) -> None:
        """Close the backing driver."""
        self._driver.close()


class BaseAsyncSqlQueueStore(
    _BaseSqlQueueStore, AsyncQueueStore, AsyncQueueCancelRequestCapable, AsyncQueuePayloadCapable
):
    """Execute common asynchronous queue operations with adapter-specific SQL hooks."""

    __slots__ = ()

    async def _execute_write_won(self, sql: str, params: Any) -> bool:
        if self._sql_dialect.supports_returning:
            return len(await self._driver.select(sql, params)) > 0
        return bool((await self._driver.execute(sql, params)) > 0)

    async def _reserve_identity_with(self, key: str, build_sql: Callable[[], SqlStatement]) -> QueueReservation | None:
        if self._identity_max_retries <= 1:
            if await self._execute_write_won(*build_sql()):
                return None
            return await self.get_reservation(key)
        for _ in range(self._identity_max_retries):
            if await self._execute_write_won(*build_sql()):
                return None
            existing = await self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {self._identity_max_retries} attempts"
        raise RuntimeError(msg)

    async def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        stmts = self._ddl_statements()
        if self._ddl_in_transaction:
            async with self._driver.transaction():
                for stmt in stmts:
                    await self._driver.execute(stmt)
            return
        for stmt in stmts:
            try:
                await self._driver.execute(stmt)
            except Exception as exc:
                if self._is_ignored_ddl_error(exc):
                    continue
                raise

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional notification wakeup."""
        jid = entry.job_id or uuid.uuid4().hex
        await self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            await self._notification_source.publish(self._wakeup_channel(entry), f"wakeup:{jid}")
        return jid

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease."""
        if self._claim_mode == "custom":
            raise NotImplementedError
        validate_positive_limit(limit)
        if not queues:
            return []
        if self._claim_mode == "single":
            rows = await self._driver.select(
                *self._claim_sql(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)
            )
            return [self._decode_entry(row) for row in rows]
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        results: list[QueueEntry] = []
        async with self._driver.transaction():
            for row in await self._driver.select(*self._claim_select_sql(queues, now_ms=now_ms, limit=limit)):
                upd_sql, upd_params, lowered = self._claim_update_sql(
                    row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
                )
                await self._driver.execute(upd_sql, upd_params)
                results.append(self._decode_entry(lowered))
        return results

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        if self._sql_dialect.supports_returning or self._pop_dl_returns_rows:
            rows = await self._driver.select(*self._pop_dead_letter_sql(job_id))
            return self._decode_entry(rows[0]) if rows else None
        select_sql, select_params = self._dead_letter_select_sql(job_id)
        async with self._driver.transaction():
            row = await self._driver.select_one_or_none(select_sql, select_params)
            if row is None:
                return None
            await self._driver.execute(*self._dead_letter_delete_sql(job_id))
            return self._decode_entry(row)

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        return await self._reserve_identity_with(
            key,
            lambda: self._reserve_identity_sql(key, job_id=job_id, task_name=task_name, ttl_seconds=ttl_seconds),
        )

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return await self._execute_write_won(*self._reserve_unique_key_sql(key, ttl_seconds))

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return await self._execute_write_won(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))

    async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Enqueue each entry and return its assigned identifier in input order."""
        return [await self.enqueue(entry) for entry in entries]

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Acknowledge an active claim fenced by attempt and optional worker."""
        sql, params = self._ack_sql(job_id, attempt=attempt, worker_id=worker_id)
        return bool(await self._driver.execute(sql, params) > 0)

    async def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Retry a failed claim or dead-letter it after the final attempt."""
        entry = await self.get_entry(job_id)
        if entry is None or entry.attempt != attempt:
            return False
        if worker_id is not None and entry.worker_id is not None and entry.worker_id != worker_id:
            return False
        sql, params = self._nack_sql(entry, error=error, retry_delay_s=retry_delay_s, worker_id=worker_id)
        return bool(await self._driver.execute(sql, params) > 0)

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claim to the queue without consuming an attempt."""
        sql, params = self._release_sql(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)
        return bool(await self._driver.execute(sql, params) > 0)

    async def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend active claims held by this worker."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        sql, params = self._heartbeat_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds)
        return int(await self._driver.execute(sql, params))

    async def request_cancel(self, job_id: str) -> bool:
        """Flag a claimed job as cancel-requested without clearing its worker lease."""
        return bool((await self._driver.execute(*self._request_cancel_sql(job_id))) > 0)

    async def renew_claims(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> QueueHeartbeatResult:
        """Renew leases for ``job_ids`` and report renewed, missed, and cancel-requested jobs."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        if self._sql_dialect.supports_returning or self._renew_claims_returns_rows:
            rows = await self._driver.select(
                *self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds)
            )
            return self._renewal_result(ids, rows)
        affected = int(
            await self._driver.execute(*self._heartbeat_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        )
        if affected <= 0:
            return QueueHeartbeatResult(missed_job_ids=frozenset(ids))
        rows = await self._driver.select(*self._renew_claims_select_sql(ids, worker_id=worker_id))
        return self._renewal_result(ids, rows)

    async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Retry or dead-letter claims whose stored lease deadline has passed."""
        return int(await self._driver.execute(*self._reap_stale_sql()))

    async def promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int:
        """Promote up to limit scheduled jobs due at the given cutoff."""
        validate_positive_limit(limit)
        return int(await self._driver.execute(*self._promote_scheduled_sql(limit=limit, now_ms=now_ms)))

    async def cancel(self, job_id: str) -> bool:
        """Cancel a pending or claimed job."""
        return bool(await self._driver.execute(*self._cancel_sql(job_id)) > 0)

    async def cancel_task(self, job_id: str, *, include_running: bool = False) -> bool:
        """Cancel a queued job, or also interrupt a claimed running job when ``include_running`` is True."""
        return bool((await self._driver.execute(*self._cancel_task_sql(job_id, include_running=include_running))) > 0)

    async def cancel_claimed(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> bool:
        """Cancel a claimed job fenced by attempt and optional worker identifier."""
        sql, params = self._cancel_claimed_sql(job_id, attempt=attempt, worker_id=worker_id, error=error)
        return bool((await self._driver.execute(sql, params)) > 0)

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a job by identifier."""
        row = await self._driver.select_one_or_none(*self._get_entry_sql(job_id))
        return self._decode_entry(row) if row is not None else None

    async def get_entry_status(self, job_id: str) -> str | None:
        """Retrieve the stored job status, if present."""
        row = await self._driver.select_one_or_none(*self._get_entry_status_sql(job_id))
        status = row.get("status", row.get("STATUS")) if row is not None else None
        return str(status) if status is not None else None

    async def list_entries(
        self, queue: str | None = None, *, status: str | None = None, limit: int = 100
    ) -> list[QueueEntry]:
        """List entries matching the optional queue and status filters."""
        validate_positive_limit(limit)
        rows = await self._driver.select(*self._list_entries_sql(queue, status, limit))
        return [self._decode_entry(row) for row in rows]

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status, DLQ, and total counts."""
        rows = await self._driver.select(*self._get_statistics_sql(queue))
        return build_queue_statistics(rows, status_map=self._statistics_status_map)

    async def replace_payload(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> bool:
        """Atomically replace a job's payload when status scope, attempt, and expected bytes match."""
        sql, params = self._replace_payload_sql(
            job_id, attempt=attempt, expected=expected, payload=payload, status_scope=status_scope
        )
        return bool((await self._driver.execute(sql, params)) > 0)

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Prune terminal jobs and expired reservations, preserving permanent reservations."""
        if limit is not None:
            validate_positive_limit(limit)
        count = await self._driver.execute(*self._cleanup_terminal_sql(before_ms, limit))
        await self._driver.execute(*self._cleanup_expired_unique_keys_sql(before_ms))
        return int(count)

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Find a job matching a reservation or idempotency key."""
        row = await self._driver.select_one_or_none(*self._get_entry_by_key_sql(key, queue))
        return self._decode_entry(row) if row is not None else None

    async def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation."""
        row = await self._driver.select_one_or_none(*self._get_reservation_sql(key))
        return row_to_reservation(row) if row is not None else None

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release a reservation only if the optional owner matches."""
        return bool(await self._driver.execute(*self._reset_identity_sql(key, expected_job_id)) > 0)

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Assign a worker to the specified claim attempt."""
        sql, params = self._assign_worker_sql(job_id, worker_id=worker_id, attempt=attempt)
        return bool(await self._driver.execute(sql, params) > 0)

    async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update heartbeat times for active claims."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        return int(await self._driver.execute(*self._touch_heartbeats_sql(ids, heartbeat_at_ms)))

    async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear heartbeat times for the given jobs."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        return int(await self._driver.execute(*self._null_heartbeats_sql(ids)))

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Cancel a pending or active job with optional error detail."""
        return bool(await self._driver.execute(*self._interrupt_task_sql(job_id, error=error)) > 0)

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Expire jobs that have reached their deadline."""
        if limit is not None:
            validate_positive_limit(limit)
        return int(await self._driver.execute(*self._expire_overdue_sql(now_ms, limit)))

    async def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return seconds until the next scheduled job across the supplied queues."""
        if not queues:
            return None
        now_ms = self._now_ms()
        row = await self._driver.select_one_or_none(*self._next_due_delay_sql(queues, now_ms=now_ms))
        due = row.get("min_sched", row.get("MIN_SCHED")) if row is not None else None
        return compute_next_due_delay(due, now_ms)

    async def release_unique_key(self, key: str) -> bool:
        """Release a unique key."""
        return bool(await self._driver.execute(*self._release_unique_key_sql(key)) > 0)

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a lease only if its owner still matches."""
        return bool(await self._driver.execute(*self._release_lease_sql(lease_key, owner_id=owner_id)) > 0)

    async def aclose(self) -> None:
        """Close the backing driver."""
        await self._driver.close()


class SyncClaimableSqlQueueStore(BaseSyncSqlQueueStore):
    """Synchronous SQL queue store base adding targeted ``claim_job`` support."""

    def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        if self._claim_mode == "custom":
            raise NotImplementedError
        if self._claim_mode == "single":
            rows = self._driver.select(
                *self._claim_job_sql(
                    job_id,
                    worker_id=worker_id,
                    lease_seconds=lease_seconds,
                    expected_attempt=expected_attempt,
                )
            )
            return self._decode_entry(rows[0]) if rows else None
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        with self._driver.transaction():
            row = self._driver.select_one_or_none(*self._claim_job_select_sql(job_id, now_ms))
            if row is None:
                return None
            upd_sql, upd_params, lowered = self._claim_update_sql(
                row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
            )
            if expected_attempt is not None and lowered["attempt"] != expected_attempt:
                return None
            self._driver.execute(upd_sql, upd_params)
            return self._decode_entry(lowered)


class AsyncClaimableSqlQueueStore(BaseAsyncSqlQueueStore):
    """Asynchronous SQL queue store base adding targeted ``claim_job`` support."""

    async def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        if self._claim_mode == "custom":
            raise NotImplementedError
        if self._claim_mode == "single":
            rows = await self._driver.select(
                *self._claim_job_sql(
                    job_id,
                    worker_id=worker_id,
                    lease_seconds=lease_seconds,
                    expected_attempt=expected_attempt,
                )
            )
            return self._decode_entry(rows[0]) if rows else None
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        async with self._driver.transaction():
            row = await self._driver.select_one_or_none(*self._claim_job_select_sql(job_id, now_ms))
            if row is None:
                return None
            upd_sql, upd_params, lowered = self._claim_update_sql(
                row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
            )
            if expected_attempt is not None and lowered["attempt"] != expected_attempt:
                return None
            await self._driver.execute(upd_sql, upd_params)
            return self._decode_entry(lowered)


@lru_cache(maxsize=256)
def _compile_statement(dialect: SqlQueueDialect, template: str, names: tuple[str, ...]) -> tuple[str, tuple[str, ...]]:
    """Resolve placeholder order once per query shape. Only question marks repeat values."""
    if dialect.placeholder_style == "qmark":
        return _PARAM.sub("?", template), tuple(_PARAM.findall(template))
    params = {name: dialect.param(index, name) for index, name in enumerate(names, 1)}
    return _PARAM.sub(lambda match: params[match[1]], template), names


def _is_truthy_flag(val: Any) -> bool:
    if val is None or isinstance(val, bool):
        return bool(val)
    if isinstance(val, (int, float)):
        return val != 0
    if isinstance(val, str):
        return val.strip().lower() not in {"", "0", "false", "f", "no", "n"}
    return bool(val)
