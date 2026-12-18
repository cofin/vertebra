"""Gemini Developer and Vertex AI Decisions API classifier."""

import asyncio
import base64
import math
import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import TracebackType
from typing import Any, Self

import msgspec

from vertebra._vertebra import AsyncGcpTokenCache, GcpTokenSnapshot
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
from vertebra.agent.core.validation import is_googleapis_https_url
from vertebra.agent.runtime import RetryPolicy
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "DEFAULT_GEMINI_DECISIONS_MODEL",
    "VERTEX_DECISIONS_LOCATIONS",
    "GeminiDecisionsClassifier",
)

DEFAULT_GEMINI_DECISIONS_MODEL: str = "gemini-decision-2"
VERTEX_DECISIONS_LOCATIONS: frozenset[str] = frozenset({"global", "us", "eu"})

_DEVELOPER_BASE_URL: str = "https://generativelanguage.googleapis.com"
_VERTEX_GLOBAL_BASE_URL: str = "https://aiplatform.googleapis.com"
_MAX_GEMINI_QUESTIONS: int = 1000
_REFUSAL_CODES: frozenset[str] = frozenset(
    {
        "safety",
        "prohibited_content",
        "blocklist",
        "image_safety",
        "jailbreak",
        "model_armor",
        "content_blocked",
    }
)


class GeminiDecisionsClassifier:
    """Decisions API classifier supporting Gemini Developer and Vertex AI endpoints."""

    __slots__ = (
        "_api_key",
        "_token_cache",
        "_transport",
        "base_url",
        "location",
        "model",
        "priority",
        "project",
        "url",
        "vertexai",
    )

    def __init__(
        self,
        model: str = DEFAULT_GEMINI_DECISIONS_MODEL,
        *,
        api_key: str | None = None,
        vertexai: bool | None = None,
        project: str | None = None,
        location: str | None = None,
        base_url: str | None = None,
        priority: bool = False,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        token_cache: AsyncGcpTokenCache | None = None,
        retry_policy: RetryPolicy | None = None,
        timeout_s: float = 30.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if not model.strip():
            msg = "model must be a non-empty string"
            raise ValueError(msg)
        if api_key is not None and not api_key.strip():
            msg = "api_key must not be empty"
            raise ValueError(msg)

        cleaned_base: str | None = None
        if base_url is not None:
            cleaned_base = base_url.strip().rstrip("/")
            if not cleaned_base:
                msg = "base_url must not be empty"
                raise ValueError(msg)

        if vertexai is None:
            env_vertex = os.getenv("GOOGLE_GENAI_USE_ENTERPRISE") or os.getenv("GOOGLE_GENAI_USE_VERTEXAI") or ""
            vertexai = bool(project or location or env_vertex.lower() in ("true", "1"))

        if vertexai:
            if api_key is not None:
                msg = "Vertex AI Decisions API requires Google Cloud credentials, not api_key"
                raise ValueError(msg)
            resolved_project = (project or os.getenv("GOOGLE_CLOUD_PROJECT") or "").strip()
            if not resolved_project:
                msg = "Vertex AI Decisions API requires a Google Cloud project"
                raise ValueError(msg)
            resolved_location = (location or os.getenv("GOOGLE_CLOUD_LOCATION") or "global").strip()
            if resolved_location not in VERTEX_DECISIONS_LOCATIONS:
                msg = (
                    f"Unsupported Vertex AI Decisions location {resolved_location!r}; "
                    "expected one of 'global', 'us', or 'eu'"
                )
                raise ValueError(msg)
            if cleaned_base is not None:
                endpoint_base = cleaned_base
            elif resolved_location == "global":
                endpoint_base = _VERTEX_GLOBAL_BASE_URL
            else:
                endpoint_base = f"https://aiplatform.{resolved_location}.rep.googleapis.com"
            self.project: str | None = resolved_project
            self.location: str | None = resolved_location
            self.url: str = (
                f"{endpoint_base}/v1beta1/projects/{resolved_project}/locations/{resolved_location}/decisions"
            )
        else:
            if project is not None or location is not None:
                msg = "project and location are only supported when vertexai=True"
                raise ValueError(msg)
            if priority:
                msg = "priority=True is only supported on Vertex AI"
                raise ValueError(msg)
            endpoint_base = cleaned_base or _DEVELOPER_BASE_URL
            self.project = None
            self.location = None
            self.url = f"{endpoint_base}/v1beta/decisions"

        self.model: str = model
        self.vertexai: bool = vertexai
        self.base_url: str | None = cleaned_base
        self.priority: bool = priority
        self._api_key: str | None = api_key
        self._token_cache: AsyncGcpTokenCache | None = token_cache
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
        """Exit the async context manager and release owned HTTP resources."""
        await self.aclose()

    async def aclose(self) -> None:
        """Close any internally created HTTP client."""
        await self._transport.aclose()

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        """Evaluate ``questions`` against ``input`` on the Gemini Decisions endpoint."""
        validate_questions(questions, max_questions=_MAX_GEMINI_QUESTIONS)
        payload: dict[str, Any] = {
            "model": self.model,
            "input": self._encode_input(input),
            "questions": self._encode_questions(questions),
        }
        if self.vertexai:
            headers, on_unauthorized = await self._prepare_vertex_auth()
        else:
            headers = self._developer_auth_headers()
            on_unauthorized = None

        response = await self._transport.post_json(
            self.url,
            headers=headers,
            payload=payload,
            provider="gemini",
            on_unauthorized=on_unauthorized,
        )
        return self._decode_response(response.status, response.content, questions)

    async def _prepare_vertex_auth(
        self,
    ) -> tuple[dict[str, str], Callable[[], Awaitable[Mapping[str, str] | None]]]:
        if self._token_cache is None and not is_googleapis_https_url(self.url):
            msg = "Ambient Google Cloud ADC credentials cannot be sent outside https://*.googleapis.com"
            raise ClassifierError(msg, provider="gemini")
        cache = self._token_cache
        if cache is None:
            cache = AsyncGcpTokenCache()
            self._token_cache = cache
        snapshot = await cache.get_token()
        headers = self._build_vertex_headers(snapshot)

        async def refresh_headers() -> Mapping[str, str]:
            nonlocal snapshot
            cache.invalidate(snapshot.generation)
            snapshot = await cache.get_token()
            return self._build_vertex_headers(snapshot)

        return headers, refresh_headers

    def _build_vertex_headers(self, snapshot: GcpTokenSnapshot) -> dict[str, str]:
        headers: dict[str, str] = {"Authorization": f"Bearer {snapshot.access_token}"}
        quota_project = snapshot.quota_project_id or self.project
        if quota_project:
            headers["x-goog-user-project"] = quota_project
        if self.priority:
            headers["X-Vertex-AI-LLM-Shared-Request-Type"] = "priority"
        return headers

    def _developer_auth_headers(self) -> dict[str, str]:
        api_key = self._api_key
        if api_key is None:
            if self.base_url is not None and not is_googleapis_https_url(self.url):
                msg = "Gemini Developer API requires an explicit api_key for non-googleapis.com base_url"
                raise ClassifierError(msg, provider="gemini")
            api_key = (os.getenv("GOOGLE_API_KEY") or "").strip() or (os.getenv("GEMINI_API_KEY") or "").strip() or None
        if not api_key:
            msg = "Gemini Developer API requires an API key via api_key, GOOGLE_API_KEY, or GEMINI_API_KEY"
            raise ClassifierError(msg, provider="gemini")
        return {"x-goog-api-key": api_key}

    @staticmethod
    def _encode_input(input_value: ClassifierInput) -> str | list[dict[str, Any]]:
        if isinstance(input_value, str):
            return input_value
        if isinstance(input_value, Mapping):
            return encode_json(dict(input_value))
        encoded: list[dict[str, Any]] = []
        for item in input_value:
            if isinstance(item, str):
                encoded.append({"text": item})
            elif isinstance(item, ClassifierInputPart):
                encoded.append(_encode_input_part(item))
            else:
                encoded.append(dict(item))
        return encoded

    @staticmethod
    def _encode_questions(questions: Mapping[str, Question]) -> dict[str, dict[str, Any]]:
        encoded: dict[str, dict[str, Any]] = {}
        for key, question in questions.items():
            if isinstance(question, Binary):
                entry: dict[str, Any] = {
                    "type": "noul",
                    "instructions": question.instructions,
                }
                criteria: dict[str, str] = {}
                if question.true_description is not None:
                    criteria["true_description"] = question.true_description
                if question.false_description is not None:
                    criteria["false_description"] = question.false_description
                if criteria:
                    entry["criteria"] = criteria
                encoded[key] = entry
            elif isinstance(question, Choice):
                encoded[key] = {
                    "type": "choice",
                    "instructions": question.instructions,
                    "choices": [
                        {"value": label, "description": desc} if desc is not None else {"value": label}
                        for label, desc in question.label_descriptions()
                    ],
                }
            else:
                encoded[key] = {
                    "type": "score",
                    "instructions": question.instructions,
                    "criteria": list(question.levels),
                }
        return encoded

    def _decode_response(
        self,
        status: int,
        body: bytes,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        decoded = _try_decode_mapping(body)
        if status == 400 and decoded is not None:
            refusal = _extract_http_400_refusal(decoded)
            if refusal is not None:
                return ClassifierResponse(
                    answers=dict.fromkeys(questions, refusal),
                    model=self.model,
                    raw_response=dict(decoded),
                )

        if not (200 <= status < 300):
            err_code, err_detail = _extract_error_info(decoded)
            suffix = f": {err_detail}" if err_detail else ""
            msg = f"Gemini Decisions request failed with HTTP {status}{suffix}"
            raise ClassifierError(msg, status_code=status, code=err_code, provider="gemini")

        if decoded is None:
            msg = "Gemini Decisions returned an invalid JSON response"
            raise ClassifierError(msg, status_code=status, provider="gemini")

        raw_response = dict(decoded)
        resolved_model = _extract_model_name(decoded) or self.model
        usage = _extract_usage(decoded)

        prompt_refusal = _extract_prompt_feedback_refusal(decoded)
        if prompt_refusal is not None:
            return ClassifierResponse(
                answers=dict.fromkeys(questions, prompt_refusal),
                model=resolved_model,
                usage=usage,
                raw_response=raw_response,
            )

        answers_raw = decoded.get("answers")
        if not isinstance(answers_raw, Mapping):
            msg = "Gemini Decisions response omitted 'answers' mapping"
            raise ClassifierError(msg, status_code=status, provider="gemini")

        decoded_answers = {
            key: _decode_question_answer(key, question, answers_raw.get(key)) for key, question in questions.items()
        }
        return ClassifierResponse(
            answers=decoded_answers,
            model=resolved_model,
            usage=usage,
            raw_response=raw_response,
        )


def _encode_input_part(part: ClassifierInputPart) -> dict[str, Any]:
    if part.kind == "text":
        return {"text": part.text}
    if part.kind == "bytes":
        return {
            "inline_data": {
                "mime_type": part.mime_type,
                "data": base64.b64encode(part.data or b"").decode("ascii"),
            }
        }
    return {
        "file_data": {
            "mime_type": part.mime_type,
            "file_uri": part.uri,
        }
    }


def _try_decode_mapping(body: bytes) -> Mapping[str, Any] | None:
    if not body:
        return None
    try:
        decoded = decode_json(body)
    except (msgspec.DecodeError, ValueError, TypeError):
        return None
    if isinstance(decoded, Mapping):
        return decoded
    return None


def _extract_http_400_refusal(decoded: Mapping[str, Any]) -> RefusalAnswer | None:
    error = decoded.get("error")
    if not isinstance(error, Mapping):
        return None

    matched_code: str | None = None
    for field in ("code", "status"):
        raw_val = error.get(field)
        if isinstance(raw_val, str):
            normalized = raw_val.strip().lower()
            if normalized in _REFUSAL_CODES:
                matched_code = normalized
                break

    if matched_code is None:
        details = error.get("details")
        if isinstance(details, Sequence) and not isinstance(details, (str, bytes)):
            for detail in details:
                if isinstance(detail, Mapping):
                    reason_val = detail.get("reason")
                    if isinstance(reason_val, str):
                        normalized = reason_val.strip().lower()
                        if normalized in _REFUSAL_CODES:
                            matched_code = normalized
                            break

    if matched_code is None:
        return None

    raw_message = error.get("message")
    reason = raw_message.strip() if isinstance(raw_message, str) and raw_message.strip() else matched_code
    return RefusalAnswer(reason=reason, code=matched_code)


def _extract_error_info(decoded: Mapping[str, Any] | None) -> tuple[str | None, str | None]:
    if decoded is None:
        return None, None
    error = decoded.get("error")
    if not isinstance(error, Mapping):
        return None, None
    raw_code = error.get("status") if isinstance(error.get("status"), str) else error.get("code")
    code = raw_code.strip() if isinstance(raw_code, str) and raw_code.strip() else None
    raw_message = error.get("message")
    detail = raw_message.strip() if isinstance(raw_message, str) and raw_message.strip() else None
    return code, detail


def _extract_model_name(decoded: Mapping[str, Any]) -> str | None:
    for key in ("modelVersion", "model_version", "model"):
        value = decoded.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _extract_usage(decoded: Mapping[str, Any]) -> GenAiUsage | None:
    raw_usage = decoded.get("usageMetadata")
    if not isinstance(raw_usage, Mapping):
        raw_usage = decoded.get("usage_metadata")
    if not isinstance(raw_usage, Mapping):
        raw_usage = decoded.get("usage")
    if not isinstance(raw_usage, Mapping) or not raw_usage:
        return None
    prompt_tokens = _int_field(raw_usage, "promptTokenCount", "prompt_token_count", "input_tokens")
    tool_prompt_tokens = _int_field(raw_usage, "toolUsePromptTokenCount", "tool_use_prompt_token_count")
    output_tokens = _int_field(raw_usage, "candidatesTokenCount", "candidates_token_count", "output_tokens")
    thought_tokens = _int_field(raw_usage, "thoughtsTokenCount", "thoughts_token_count", "thought_tokens")
    cached_tokens = _int_field(
        raw_usage, "cachedContentTokenCount", "cached_content_token_count", "cached_input_tokens"
    )
    return GenAiUsage(
        input_tokens=prompt_tokens + tool_prompt_tokens,
        output_tokens=output_tokens,
        thought_tokens=thought_tokens,
        cached_input_tokens=cached_tokens,
    )


def _int_field(mapping: Mapping[str, Any], *keys: str) -> int:
    for key in keys:
        value = mapping.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
    return 0


def _extract_prompt_feedback_refusal(decoded: Mapping[str, Any]) -> RefusalAnswer | None:
    feedback = decoded.get("prompt_feedback")
    if not isinstance(feedback, Mapping):
        feedback = decoded.get("promptFeedback")
    if not isinstance(feedback, Mapping):
        return None
    block_reason = feedback.get("block_reason")
    if block_reason is None:
        block_reason = feedback.get("blockReason")
    if not isinstance(block_reason, str) or not block_reason.strip():
        return None
    cleaned = block_reason.strip()
    reason_message = feedback.get("block_reason_message")
    if not isinstance(reason_message, str) or not reason_message.strip():
        reason_message = feedback.get("blockReasonMessage")
    reason = (
        reason_message.strip()
        if isinstance(reason_message, str) and reason_message.strip()
        else f"Blocked by Gemini prompt feedback: {cleaned}"
    )
    return RefusalAnswer(reason=reason, code=cleaned.lower())


def _decode_question_answer(key: str, question: Question, raw_item: object) -> Answer:
    if not isinstance(raw_item, Mapping):
        return RefusalAnswer(reason=f"Missing or invalid answer for question '{key}'", code="missing_answer")
    raw_type = raw_item.get("type")
    if raw_type == "refusal":
        reason_raw = raw_item.get("reason")
        if reason_raw is None:
            reason_raw = raw_item.get("message")
        code_raw = raw_item.get("code")
        if code_raw is None:
            code_raw = raw_item.get("block_reason")
        if code_raw is None:
            code_raw = raw_item.get("blockReason")
        return RefusalAnswer(
            reason=str(reason_raw) if reason_raw is not None else "",
            code=str(code_raw) if code_raw is not None else None,
        )

    confidence, confidence_ok = _parse_optional_unit_float(raw_item.get("confidence"))
    if not confidence_ok:
        return RefusalAnswer(reason=f"Invalid confidence value for question '{key}'", code="invalid_confidence")

    if isinstance(question, Binary):
        if raw_type is not None and raw_type not in ("noul", "binary"):
            return RefusalAnswer(
                reason=f"Unexpected answer type {raw_type!r} for Binary question '{key}'", code="invalid_type"
            )
        prob_raw = raw_item.get("probability")
        if prob_raw is None:
            noul_val = raw_item.get("noul")
            if isinstance(noul_val, Mapping):
                prob_raw = noul_val.get("probability")
                if confidence is None:
                    confidence, confidence_ok = _parse_optional_unit_float(noul_val.get("confidence"))
                    if not confidence_ok:
                        return RefusalAnswer(
                            reason=f"Invalid confidence value for question '{key}'",
                            code="invalid_confidence",
                        )
            elif noul_val is not None:
                prob_raw = noul_val
            else:
                prob_raw = raw_item.get("score")
        prob, prob_ok = _parse_unit_float(prob_raw)
        if not prob_ok or prob is None:
            return RefusalAnswer(
                reason=f"Invalid probability for binary question '{key}'",
                code="invalid_probability",
            )
        return BinaryAnswer(probability=prob, confidence=confidence)

    if isinstance(question, Choice):
        if raw_type is not None and raw_type != "choice":
            return RefusalAnswer(
                reason=f"Unexpected answer type {raw_type!r} for Choice question '{key}'", code="invalid_type"
            )
        choice_val = raw_item.get("choice")
        if choice_val is None:
            choice_val = raw_item.get("value")
        if not isinstance(choice_val, str) or choice_val not in question.labels():
            return RefusalAnswer(reason=f"Unknown choice label for question '{key}'", code="invalid_choice")
        raw_probs = raw_item.get("probabilities")
        if raw_probs is None:
            raw_probs = raw_item.get("scores")
        probabilities, probs_ok = _parse_choice_probabilities(raw_probs)
        if not probs_ok:
            return RefusalAnswer(reason=f"Invalid probabilities for question '{key}'", code="invalid_probabilities")
        return ChoiceAnswer(choice=choice_val, probabilities=probabilities, confidence=confidence)

    if raw_type is not None and raw_type != "score":
        return RefusalAnswer(
            reason=f"Unexpected answer type {raw_type!r} for Score question '{key}'", code="invalid_type"
        )
    raw_score = raw_item.get("score")
    if raw_score is None:
        raw_score = raw_item.get("value")
    score_val, score_ok = _parse_finite_float(raw_score)
    if not score_ok or score_val is None:
        return RefusalAnswer(reason=f"Invalid score for question '{key}'", code="invalid_score")
    raw_probs = raw_item.get("probabilities")
    if raw_probs is None:
        raw_probs = raw_item.get("scores")
    probabilities, probs_ok = _parse_score_probabilities(raw_probs, question.levels)
    if not probs_ok:
        return RefusalAnswer(reason=f"Invalid probabilities for question '{key}'", code="invalid_probabilities")
    return ScoreAnswer(
        score=score_val,
        probabilities=probabilities,
        confidence=confidence,
        legend=question.levels,
    )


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


def _parse_choice_probabilities(value: object) -> tuple[dict[str, float], bool]:
    if value is None:
        return {}, True
    if isinstance(value, Mapping):
        parsed: dict[str, float] = {}
        for label, raw_prob in value.items():
            if not isinstance(label, str):
                return {}, False
            prob, ok = _parse_unit_float(raw_prob)
            if not ok or prob is None:
                return {}, False
            parsed[label] = prob
        return parsed, True
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        parsed_seq: dict[str, float] = {}
        for item in value:
            if not isinstance(item, Mapping):
                return {}, False
            label = item.get("value") or item.get("choice") or item.get("label")
            if not isinstance(label, str):
                return {}, False
            raw_prob = item.get("probability") if item.get("probability") is not None else item.get("score")
            prob, ok = _parse_unit_float(raw_prob)
            if not ok or prob is None:
                return {}, False
            parsed_seq[label] = prob
        return parsed_seq, True
    return {}, False


def _parse_score_probabilities(value: object, levels: tuple[str, ...]) -> tuple[dict[str, float], bool]:
    if value is None:
        return {}, True
    if (
        isinstance(value, Sequence)
        and not isinstance(value, (str, bytes))
        and all(isinstance(item, (int, float)) and not isinstance(item, bool) for item in value)
    ):
        if len(value) != len(levels):
            return {}, False
        parsed: dict[str, float] = {}
        for level, raw_prob in zip(levels, value, strict=True):
            prob, ok = _parse_unit_float(raw_prob)
            if not ok or prob is None:
                return {}, False
            parsed[level] = prob
        return parsed, True
    return _parse_choice_probabilities(value)
