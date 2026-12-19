"""Shared numeric, probability, usage, and HTTP error parsing helpers for classifiers."""

import math
from collections.abc import Mapping

import msgspec

from vertebra.agent.classifiers.types import ClassifierError
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.http_client import HttpResponse
from vertebra.utils.serializers import decode_json

__all__ = (
    "build_http_error",
    "non_negative_int",
    "optional_non_negative_int",
    "parse_finite_float",
    "parse_optional_unit_float",
    "parse_probabilities",
    "parse_unit_float",
    "parse_usage",
)


def build_http_error(response: HttpResponse, *, provider: str) -> ClassifierError:
    """Decode a non-2xx classifier HTTP response into a ``ClassifierError``."""
    detail: str | None = None
    code: str | None = None
    try:
        decoded = decode_json(response.content)
    except (msgspec.DecodeError, ValueError, TypeError):
        decoded = None
    if isinstance(decoded, Mapping):
        error_obj = decoded.get("error")
        if isinstance(error_obj, Mapping):
            raw_msg = error_obj.get("message")
            raw_code = error_obj.get("code")
            detail = str(raw_msg) if raw_msg is not None else None
            code = str(raw_code) if raw_code is not None else None
        elif isinstance(error_obj, str):
            detail = error_obj
            raw_code = decoded.get("code")
            code = str(raw_code) if raw_code is not None else None
        else:
            raw_msg = decoded.get("message")
            raw_code = decoded.get("code")
            detail = str(raw_msg) if raw_msg is not None else None
            code = str(raw_code) if raw_code is not None else None
    msg = (
        f"{provider} Decisions API returned HTTP {response.status}: {detail}"
        if detail
        else f"{provider} Decisions API returned HTTP {response.status}"
    )
    return ClassifierError(msg, status_code=response.status, code=code, provider=provider)


def parse_usage(raw_usage: object) -> GenAiUsage | None:
    """Decode OpenAI-style or standard Decisions API token usage mappings into ``GenAiUsage``."""
    if not isinstance(raw_usage, Mapping):
        return None
    input_raw = raw_usage.get("input_tokens") if "input_tokens" in raw_usage else raw_usage.get("prompt_tokens")
    output_raw = raw_usage.get("output_tokens") if "output_tokens" in raw_usage else raw_usage.get("completion_tokens")
    thought_raw = raw_usage.get("thought_tokens")
    if thought_raw is None:
        details = raw_usage.get("output_tokens_details") or raw_usage.get("completion_tokens_details")
        if isinstance(details, Mapping):
            thought_raw = details.get("reasoning_tokens")
    cached_raw = raw_usage.get("cached_input_tokens")
    if cached_raw is None:
        in_details = raw_usage.get("input_tokens_details") or raw_usage.get("prompt_tokens_details")
        if isinstance(in_details, Mapping):
            cached_raw = in_details.get("cached_tokens")
    cache_write = optional_non_negative_int(raw_usage.get("cache_write_input_tokens"))
    return GenAiUsage(
        input_tokens=non_negative_int(input_raw),
        output_tokens=non_negative_int(output_raw),
        thought_tokens=non_negative_int(thought_raw),
        cached_input_tokens=non_negative_int(cached_raw),
        cache_write_input_tokens=cache_write,
    )


def non_negative_int(value: object) -> int:
    """Return ``value`` when it is a non-negative non-bool int, else 0."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return value


def optional_non_negative_int(value: object) -> int | None:
    """Return ``value`` when it is a non-negative non-bool int, else None."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def parse_finite_float(value: object) -> tuple[float | None, bool]:
    """Parse a finite numeric value while rejecting booleans, NaN, and infinities."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None, False
    parsed = float(value)
    if not math.isfinite(parsed):
        return None, False
    return parsed, True


def parse_unit_float(value: object) -> tuple[float | None, bool]:
    """Parse a finite probability or confidence float within ``[0.0, 1.0]``."""
    parsed, ok = parse_finite_float(value)
    if not ok or parsed is None or not (0.0 <= parsed <= 1.0):
        return None, False
    return parsed, True


def parse_optional_unit_float(value: object) -> tuple[float | None, bool]:
    """Parse ``None`` or a unit-interval float within ``[0.0, 1.0]``."""
    if value is None:
        return None, True
    return parse_unit_float(value)


def parse_probabilities(value: object) -> tuple[dict[str, float], bool]:
    """Parse an optional label-to-probability mapping with values in ``[0.0, 1.0]``."""
    if value is None:
        return {}, True
    if not isinstance(value, Mapping):
        return {}, False
    parsed: dict[str, float] = {}
    for label, prob_raw in value.items():
        if not isinstance(label, str):
            return {}, False
        prob, ok = parse_unit_float(prob_raw)
        if not ok or prob is None:
            return {}, False
        parsed[label] = prob
    return parsed, True
