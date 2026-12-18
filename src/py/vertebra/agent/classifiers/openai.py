"""OpenAI Decisions API classifier adapter over ``ClassifierHttpTransport``."""

import asyncio
import math
import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import TracebackType
from typing import Any, Self

import msgspec

from vertebra.agent.classifiers._transport import ClassifierHttpTransport
from vertebra.agent.classifiers.types import (
    Answer,
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    ClassifierError,
    ClassifierInput,
    ClassifierInputPart,
    ClassifierResponse,
    Question,
    RefusalAnswer,
    ScoreAnswer,
    validate_questions,
)
from vertebra.agent.runtime import RetryPolicy
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester, HttpResponse
from vertebra.utils.serializers import decode_json

__all__ = (
    "DEFAULT_OPENAI_DECISIONS_MODEL",
    "OpenAIDecisionsClassifier",
)

DEFAULT_OPENAI_DECISIONS_MODEL: str = "gpt-6-luna"
_DEFAULT_OPENAI_BASE_URL: str = "https://api.openai.com/v1"
_MAX_OPENAI_QUESTIONS: int = 400
_MAX_OPENAI_SCORE_LEVELS: int = 10


class OpenAIDecisionsClassifier:
    """Decisions API classifier targeting OpenAI ``/decisions`` endpoints."""

    __slots__ = (
        "_client_supplies_auth",
        "_transport",
        "_url",
        "api_key",
        "base_url",
        "model",
        "organization",
    )

    def __init__(
        self,
        model: str = DEFAULT_OPENAI_DECISIONS_MODEL,
        *,
        api_key: str | None = None,
        base_url: str = _DEFAULT_OPENAI_BASE_URL,
        organization: str | None = None,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        retry_policy: RetryPolicy | None = None,
        timeout_s: float = 30.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if not model.strip():
            msg = "model must be a non-empty string"
            raise ValueError(msg)
        normalized_base = base_url.rstrip("/")
        if not normalized_base:
            msg = "base_url must be a non-empty URL"
            raise ValueError(msg)
        self.model: str = model
        self.base_url: str = normalized_base
        self.organization: str | None = organization
        self.api_key: str | None = (
            api_key
            if api_key is not None
            else (os.getenv("OPENAI_API_KEY") if normalized_base == _DEFAULT_OPENAI_BASE_URL else None)
        )
        self._url: str = f"{normalized_base}/decisions"
        self._client_supplies_auth: bool = client is not None
        self._transport: ClassifierHttpTransport = ClassifierHttpTransport(
            client,
            retry_policy=retry_policy,
            timeout_s=timeout_s,
            sleep=sleep,
        )

    async def __aenter__(self) -> Self:
        """Enter the async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit the async context manager and release any owned HTTP client."""
        await self.aclose()

    async def aclose(self) -> None:
        """Close the underlying HTTP transport if owned by this classifier."""
        await self._transport.aclose()

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        """Classify ``input`` against ``questions`` via OpenAI's Decisions endpoint."""
        validate_questions(
            questions,
            max_questions=_MAX_OPENAI_QUESTIONS,
            max_score_levels=_MAX_OPENAI_SCORE_LEVELS,
        )
        encoded_input = self._encode_input(input)
        encoded_questions = self._encode_questions(questions)
        headers = self._auth_headers()
        payload: dict[str, Any] = {
            "model": self.model,
            "input": encoded_input,
            "questions": encoded_questions,
        }
        response = await self._transport.post_json(
            self._url,
            headers=headers,
            payload=payload,
            provider="openai",
        )
        if not (200 <= response.status < 300):
            raise _build_http_error(response, provider="openai")
        return self._decode_response(response, questions)

    def _auth_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        elif not self._client_supplies_auth:
            msg = "OpenAI Decisions classifier requires an API key"
            raise ValueError(msg)
        if self.organization:
            headers["OpenAI-Organization"] = self.organization
        return headers

    @staticmethod
    def _encode_input(input_value: ClassifierInput) -> Any:
        raw_input: object = input_value
        if isinstance(raw_input, (bytes, bytearray)):
            msg = "OpenAIDecisionsClassifier does not accept raw bytes input"
            raise ValueError(msg)
        if isinstance(input_value, str):
            return input_value
        if isinstance(input_value, Mapping):
            return dict(input_value)
        encoded: list[Any] = []
        for item in input_value:
            if isinstance(item, str):
                encoded.append(item)
            elif isinstance(item, ClassifierInputPart):
                if item.kind != "text" or item.text is None:
                    msg = f"OpenAIDecisionsClassifier only supports text ClassifierInputPart, got {item.kind!r}"
                    raise ValueError(msg)
                encoded.append(item.text)
            else:
                encoded.append(dict(item))
        return encoded

    @staticmethod
    def _encode_questions(questions: Mapping[str, Question]) -> list[dict[str, Any]]:
        encoded: list[dict[str, Any]] = []
        for key, question in questions.items():
            if isinstance(question, Binary):
                entry: dict[str, Any] = {
                    "name": key,
                    "type": "predicate",
                    "instructions": question.instructions,
                }
                if question.true_description is not None or question.false_description is not None:
                    criteria: dict[str, str] = {}
                    if question.true_description is not None:
                        criteria["true_description"] = question.true_description
                    if question.false_description is not None:
                        criteria["false_description"] = question.false_description
                    entry["criteria"] = criteria
                encoded.append(entry)
            elif isinstance(question, Choice):
                encoded.append(
                    {
                        "name": key,
                        "type": "choice",
                        "instructions": question.instructions,
                        "choices": [
                            {"value": label, "description": desc} if desc is not None else {"value": label}
                            for label, desc in question.label_descriptions()
                        ],
                    }
                )
            else:
                encoded.append(
                    {
                        "name": key,
                        "type": "score",
                        "instructions": question.instructions,
                        "levels": [
                            {"level": idx, "description": desc} for idx, desc in enumerate(question.levels, start=1)
                        ],
                    }
                )
        return encoded

    def _decode_response(
        self,
        response: HttpResponse,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        try:
            decoded = decode_json(response.content)
        except (msgspec.DecodeError, ValueError, TypeError) as exc:
            msg = "OpenAI Decisions response contained invalid JSON"
            raise ClassifierError(msg, status_code=response.status, provider="openai") from exc
        if not isinstance(decoded, Mapping):
            msg = "OpenAI Decisions response JSON root must be an object"
            raise ClassifierError(msg, status_code=response.status, provider="openai")

        answers_raw = decoded.get("answers")
        answer_map: dict[str, Any] = {}
        if isinstance(answers_raw, Mapping):
            answer_map = {str(k): v for k, v in answers_raw.items()}
        elif isinstance(answers_raw, Sequence) and not isinstance(answers_raw, (str, bytes, bytearray)):
            for entry in answers_raw:
                if isinstance(entry, Mapping):
                    name = entry.get("name")
                    if isinstance(name, str):
                        answer_map[name] = entry
        else:
            msg = "OpenAI Decisions response omitted a valid 'answers' collection"
            raise ClassifierError(msg, status_code=response.status, provider="openai")

        decoded_answers = {
            key: _decode_openai_answer(key, question, answer_map.get(key)) for key, question in questions.items()
        }
        model_raw = decoded.get("model")
        resolved_model = str(model_raw) if isinstance(model_raw, str) and model_raw else self.model
        usage = _parse_usage(decoded.get("usage"))
        return ClassifierResponse(
            answers=decoded_answers,
            model=resolved_model,
            usage=usage,
            raw_response=dict(decoded),
        )


def _decode_openai_answer(key: str, question: Question, raw_item: object) -> Answer:
    if not isinstance(raw_item, Mapping):
        return RefusalAnswer(reason=f"Missing or invalid answer for question '{key}'", code="missing_answer")
    if raw_item.get("type") == "refusal":
        reason_raw = raw_item.get("reason")
        if reason_raw is None:
            reason_raw = raw_item.get("refusal")
        if reason_raw is None:
            reason_raw = raw_item.get("message")
        code_raw = raw_item.get("code")
        return RefusalAnswer(
            reason=str(reason_raw) if reason_raw is not None else "",
            code=str(code_raw) if code_raw is not None else None,
        )

    raw_type = raw_item.get("type")
    if isinstance(question, Binary):
        if raw_type is not None and raw_type not in ("predicate", "binary"):
            return RefusalAnswer(
                reason=f"Unexpected answer type {raw_type!r} for question '{key}'",
                code="invalid_answer_type",
            )
        prob_raw = raw_item.get("probability")
        if prob_raw is None and isinstance(raw_item.get("value"), bool):
            prob_raw = 1.0 if raw_item["value"] else 0.0
        prob, prob_ok = _parse_unit_float(prob_raw)
        if not prob_ok or prob is None:
            return RefusalAnswer(
                reason=f"Invalid probability for predicate question '{key}'",
                code="invalid_probability",
            )
        return BinaryAnswer(probability=prob, confidence=None)

    confidence, confidence_ok = _parse_optional_unit_float(raw_item.get("confidence"))
    if not confidence_ok:
        return RefusalAnswer(reason=f"Invalid confidence value for question '{key}'", code="invalid_confidence")
    probabilities, probs_ok = _parse_probabilities(raw_item.get("probabilities"))
    if not probs_ok:
        return RefusalAnswer(reason=f"Invalid probabilities for question '{key}'", code="invalid_probabilities")

    if isinstance(question, Choice):
        if raw_type is not None and raw_type != "choice":
            return RefusalAnswer(
                reason=f"Unexpected answer type {raw_type!r} for question '{key}'",
                code="invalid_answer_type",
            )
        choice_val = raw_item.get("choice") if "choice" in raw_item else raw_item.get("value")
        if not isinstance(choice_val, str) or choice_val not in question.labels():
            return RefusalAnswer(reason=f"Unknown choice label for question '{key}'", code="invalid_choice")
        return ChoiceAnswer(choice=choice_val, probabilities=probabilities, confidence=confidence)

    if raw_type is not None and raw_type != "score":
        return RefusalAnswer(
            reason=f"Unexpected answer type {raw_type!r} for question '{key}'",
            code="invalid_answer_type",
        )
    score_raw = raw_item.get("score") if "score" in raw_item else raw_item.get("level")
    score_val, score_ok = _parse_finite_float(score_raw)
    if not score_ok or score_val is None:
        return RefusalAnswer(reason=f"Invalid score for question '{key}'", code="invalid_score")
    return ScoreAnswer(
        score=score_val,
        probabilities=probabilities,
        confidence=confidence,
        legend=question.levels,
    )


def _build_http_error(response: HttpResponse, *, provider: str) -> ClassifierError:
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


def _parse_usage(raw_usage: object) -> GenAiUsage | None:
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
    cache_write = _optional_non_negative_int(raw_usage.get("cache_write_input_tokens"))
    return GenAiUsage(
        input_tokens=_non_negative_int(input_raw),
        output_tokens=_non_negative_int(output_raw),
        thought_tokens=_non_negative_int(thought_raw),
        cached_input_tokens=_non_negative_int(cached_raw),
        cache_write_input_tokens=cache_write,
    )


def _non_negative_int(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return value


def _optional_non_negative_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _parse_finite_float(value: object) -> tuple[float | None, bool]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None, False
    parsed = float(value)
    if not math.isfinite(parsed):
        return None, False
    return parsed, True


def _parse_unit_float(value: object) -> tuple[float | None, bool]:
    parsed, ok = _parse_finite_float(value)
    if not ok or parsed is None or not (0.0 <= parsed <= 1.0):
        return None, False
    return parsed, True


def _parse_optional_unit_float(value: object) -> tuple[float | None, bool]:
    if value is None:
        return None, True
    return _parse_unit_float(value)


def _parse_probabilities(value: object) -> tuple[dict[str, float], bool]:
    if value is None:
        return {}, True
    if not isinstance(value, Mapping):
        return {}, False
    parsed: dict[str, float] = {}
    for label, prob_raw in value.items():
        if not isinstance(label, str):
            return {}, False
        prob, ok = _parse_unit_float(prob_raw)
        if not ok or prob is None:
            return {}, False
        parsed[label] = prob
    return parsed, True
