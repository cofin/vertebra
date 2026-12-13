"""UTC datetime normalization and ISO parsing helpers for Litestar queue backends."""

from __future__ import annotations

from datetime import UTC, datetime

__all__ = (
    "_ensure_utc",
    "_parse_dt",
)


def _ensure_utc(value: datetime) -> datetime:
    """Return ``value`` normalized to UTC, assuming naive timestamps are UTC."""
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _parse_dt(value: object) -> datetime | None:
    """Parse an ISO-8601 string or ``datetime`` into a UTC-aware ``datetime``."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return _ensure_utc(value)
    if isinstance(value, str):
        return _ensure_utc(datetime.fromisoformat(value))
    return None
