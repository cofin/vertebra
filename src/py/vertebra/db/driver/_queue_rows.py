"""Shared SQL queue row decoding, header serialization, and table identifier helpers."""

from collections.abc import Mapping, Sequence
from typing import Any

from vertebra.db.driver.capabilities import QueueEntry, QueueExtraColumn, QueueReservation
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.text import validate_identifier

__all__ = (
    "normalize_job_ids",
    "parse_headers",
    "parse_table_identifier",
    "resolve_companion_table",
    "row_to_queue_entry",
    "row_to_reservation",
    "serialize_headers",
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
        metadata={column.key: row.get(column.name.lower()) for column in extra_columns},
    )
