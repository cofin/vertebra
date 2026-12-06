"""Shared SQL queue row decoding, header serialization, and table identifier helpers."""

from __future__ import annotations

from typing import Any

from vertebra.db.driver.capabilities import QueueReservation
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.text import validate_identifier

__all__ = (
    "parse_headers",
    "parse_table_identifier",
    "row_to_reservation",
    "serialize_headers",
    "to_optional_bytes",
    "to_optional_int",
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


def row_to_reservation(row: dict[str, Any]) -> QueueReservation:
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
