"""Rust-accelerated humanize formatting, English noun inflection, and byte/duration/rate unit parsing."""

import math

from vertebra._vertebra import (
    humanize,
    ordinalize,
    pluralize,
    singularize,
    titleize,
)
from vertebra._vertebra import (
    humanize_bytes as _native_humanize_bytes,
)
from vertebra._vertebra import (
    humanize_duration as _native_humanize_duration,
)
from vertebra._vertebra import (
    humanize_number as _native_humanize_number,
)
from vertebra._vertebra import (
    humanize_rate as _native_humanize_rate,
)
from vertebra._vertebra import (
    parse_bytes as _native_parse_bytes,
)
from vertebra._vertebra import (
    parse_duration as _native_parse_duration,
)

__all__ = (
    "humanize",
    "humanize_bytes",
    "humanize_duration",
    "humanize_number",
    "humanize_rate",
    "ordinalize",
    "parse_bytes",
    "parse_duration",
    "pluralize",
    "singularize",
    "titleize",
)


def humanize_bytes(num_bytes: int | float, *, binary: bool = True, precision: int = 1) -> str:
    """Format a byte count using IEC binary (``KiB``, ``MiB``, ``GiB``) or SI decimal (``KB``, ``MB``, ``GB``) units."""
    non_negative = max(0, round(num_bytes))
    return _native_humanize_bytes(non_negative, binary=binary, precision=precision)


def parse_bytes(value: str | int) -> int:
    """Parse a human-formatted byte size string (``64MiB``, ``64 MB``, ``512K``) or int into exact bytes."""
    if isinstance(value, int) and not isinstance(value, bool):
        if value < 0:
            msg = f"Byte size must be non-negative: {value}"
            raise ValueError(msg)
        return value
    return int(_native_parse_bytes(str(value)))


def humanize_duration(seconds: float | int, *, precision: int = 1) -> str:
    """Format a duration in seconds into human-readable units (``ns``, ``µs``, ``ms``, ``s``, ``m``, ``h``, ``d``)."""
    return _native_humanize_duration(float(seconds), precision=precision)


def parse_duration(value: str | float | int) -> float:
    """Parse a single or compound duration string (``500ms``, ``1.5s``, ``1m 30s``) or number into seconds."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        val_f = float(value)
        if not math.isfinite(val_f) or val_f < 0.0:
            msg = f"Duration must be non-negative: {value}"
            raise ValueError(msg)
        return val_f
    return float(_native_parse_duration(str(value)))


def humanize_number(value: int | float, *, precision: int = 1) -> str:
    """Format a number with compact magnitude suffixes (``K``, ``M``, ``B``, ``T``)."""
    return _native_humanize_number(float(value), precision=precision)


def humanize_rate(
    count: int | float,
    seconds: float = 1.0,
    *,
    unit: str = "req",
    precision: int = 1,
) -> str:
    """Format a throughput rate (``count / seconds``) with compact magnitude suffix (``123.8K req/s``)."""
    return _native_humanize_rate(float(count), float(seconds), unit=unit, precision=precision)
