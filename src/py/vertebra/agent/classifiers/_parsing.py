"""Shared numeric, probability, usage, and HTTP error parsing helpers for classifiers."""

import math
from collections.abc import Callable, Mapping
from types import TracebackType
from typing import Self

import msgspec

from vertebra.agent.classifiers.types import (
    Answer,
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    ClassifierError,
    Question,
    RefusalAnswer,
    ScoreAnswer,
)
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.http_client import HttpResponse
from vertebra.utils.serializers import decode_json

__all__ = (
    "AsyncClassifierMixin",
    "build_http_error",
    "decode_answer_item",
    "non_negative_int",
    "optional_non_negative_int",
    "parse_finite_float",
    "parse_optional_unit_float",
    "parse_probabilities",
    "parse_unit_float",
    "parse_usage",
)


class AsyncClassifierMixin:
    """Shared async context manager lifecycle for classifier implementations."""

    __slots__ = ()

    async def aclose(self) -> None:
        """Release any owned resources."""
        return

    async def __aenter__(self) -> Self:
        """Enter the async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit the async context manager and invoke ``aclose``."""
        await self.aclose()


def decode_answer_item(
    key: str,
    question: Question,
    raw_item: object,
    *,
    reason_keys: tuple[str, ...] = ("reason",),
    code_keys: tuple[str, ...] = ("code",),
    binary_types: tuple[str, ...] | None = None,
    invalid_type_code: str = "invalid_answer_type",
    binary_label: str = "binary",
    allow_bool_value: bool = False,
    allow_noul: bool = False,
    choice_keys: tuple[str, ...] = ("choice",),
    score_keys: tuple[str, ...] = ("score",),
    prob_keys: tuple[str, ...] = ("probabilities",),
    choice_prob_parser: Callable[[object], tuple[dict[str, float], bool]] | None = None,
    score_prob_parser: Callable[[object, tuple[str, ...]], tuple[dict[str, float], bool]] | None = None,
) -> Answer:
    """Decode one provider answer mapping into a typed ``Answer`` or ``RefusalAnswer``."""
    if not isinstance(raw_item, Mapping):
        return RefusalAnswer(reason=f"Missing or invalid answer for question '{key}'", code="missing_answer")
    raw_type = raw_item.get("type")
    if raw_type == "refusal":
        reason_raw = next((raw_item[k] for k in reason_keys if raw_item.get(k) is not None), None)
        code_raw = next((raw_item[k] for k in code_keys if raw_item.get(k) is not None), None)
        return RefusalAnswer(
            reason=str(reason_raw) if reason_raw is not None else "",
            code=str(code_raw) if code_raw is not None else None,
        )

    confidence, confidence_ok = parse_optional_unit_float(raw_item.get("confidence"))
    if not confidence_ok:
        return RefusalAnswer(reason=f"Invalid confidence value for question '{key}'", code="invalid_confidence")

    if isinstance(question, Binary):
        if binary_types is not None and raw_type is not None and raw_type not in binary_types:
            return RefusalAnswer(
                reason=f"Unexpected answer type {raw_type!r} for question '{key}'",
                code=invalid_type_code,
            )
        prob_raw = raw_item.get("probability")
        if prob_raw is None and allow_bool_value and isinstance(raw_item.get("value"), bool):
            prob_raw = 1.0 if raw_item["value"] else 0.0
        elif prob_raw is None and allow_noul:
            noul_val = raw_item.get("noul")
            if isinstance(noul_val, Mapping):
                prob_raw = noul_val.get("probability")
                if confidence is None:
                    confidence, confidence_ok = parse_optional_unit_float(noul_val.get("confidence"))
                    if not confidence_ok:
                        return RefusalAnswer(
                            reason=f"Invalid confidence value for question '{key}'",
                            code="invalid_confidence",
                        )
            elif noul_val is not None:
                prob_raw = noul_val
            else:
                prob_raw = raw_item.get("score")
        prob, prob_ok = parse_unit_float(prob_raw)
        if not prob_ok or prob is None:
            return RefusalAnswer(
                reason=f"Invalid probability for {binary_label} question '{key}'",
                code="invalid_probability",
            )
        return BinaryAnswer(probability=prob, confidence=confidence)

    raw_probs = next((raw_item[k] for k in prob_keys if raw_item.get(k) is not None), None)

    if isinstance(question, Choice):
        if binary_types is not None and raw_type is not None and raw_type != "choice":
            return RefusalAnswer(
                reason=f"Unexpected answer type {raw_type!r} for question '{key}'",
                code=invalid_type_code,
            )
        choice_val = next((raw_item[k] for k in choice_keys if k in raw_item and raw_item[k] is not None), None)
        if not isinstance(choice_val, str) or choice_val not in question.labels():
            return RefusalAnswer(reason=f"Unknown choice label for question '{key}'", code="invalid_choice")
        probabilities, probs_ok = (
            choice_prob_parser(raw_probs) if choice_prob_parser is not None else parse_probabilities(raw_probs)
        )
        if not probs_ok:
            return RefusalAnswer(reason=f"Invalid probabilities for question '{key}'", code="invalid_probabilities")
        return ChoiceAnswer(choice=choice_val, probabilities=probabilities, confidence=confidence)

    if binary_types is not None and raw_type is not None and raw_type != "score":
        return RefusalAnswer(
            reason=f"Unexpected answer type {raw_type!r} for question '{key}'",
            code=invalid_type_code,
        )
    score_raw = next((raw_item[k] for k in score_keys if k in raw_item and raw_item[k] is not None), None)
    score_val, score_ok = parse_finite_float(score_raw)
    if not score_ok or score_val is None:
        return RefusalAnswer(reason=f"Invalid score for question '{key}'", code="invalid_score")
    probabilities, probs_ok = (
        score_prob_parser(raw_probs, question.levels)
        if score_prob_parser is not None
        else parse_probabilities(raw_probs)
    )
    if not probs_ok:
        return RefusalAnswer(reason=f"Invalid probabilities for question '{key}'", code="invalid_probabilities")
    return ScoreAnswer(
        score=score_val,
        probabilities=probabilities,
        confidence=confidence,
        legend=question.levels,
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
