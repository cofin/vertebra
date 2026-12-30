"""Typesafe System One Decisions API classifier adapter over ``ClassifierHttpTransport``."""

import asyncio
import os
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import msgspec

from vertebra.agent.classifiers._parsing import (
    AsyncClassifierMixin,
    build_http_error,
    decode_answer_item,
    parse_usage,
)
from vertebra.agent.classifiers._transport import ClassifierHttpTransport
from vertebra.agent.classifiers.types import (
    Answer,
    Binary,
    Choice,
    ClassifierError,
    ClassifierInput,
    ClassifierInputPart,
    ClassifierResponse,
    Question,
    validate_questions,
)
from vertebra.agent.runtime import RetryPolicy
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester, HttpResponse
from vertebra.utils.serializers import decode_json

__all__ = (
    "DEFAULT_TYPESAFE_MODEL",
    "TypesafeDecisionsClassifier",
)

DEFAULT_TYPESAFE_MODEL: str = "jev-latest"
_DEFAULT_TYPESAFE_URL: str = "https://api.typesafe.ai/v1/systemone"


class TypesafeDecisionsClassifier(AsyncClassifierMixin):
    """Decisions API classifier targeting Typesafe System One endpoints."""

    __slots__ = (
        "_client_supplies_auth",
        "_transport",
        "_url",
        "api_key",
        "base_url",
        "model",
    )

    def __init__(
        self,
        model: str = DEFAULT_TYPESAFE_MODEL,
        *,
        api_key: str | None = None,
        base_url: str = _DEFAULT_TYPESAFE_URL,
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
        self.api_key: str | None = (
            api_key
            if api_key is not None
            else (os.getenv("TYPESAFE_API_KEY") if normalized_base == _DEFAULT_TYPESAFE_URL else None)
        )
        self._url: str = normalized_base
        self._client_supplies_auth: bool = client is not None
        self._transport: ClassifierHttpTransport = ClassifierHttpTransport(
            client,
            retry_policy=retry_policy,
            timeout_s=timeout_s,
            sleep=sleep,
        )

    async def aclose(self) -> None:
        """Close the underlying HTTP transport if owned by this classifier."""
        await self._transport.aclose()

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        """Classify ``input`` against ``questions`` via Typesafe System One."""
        validate_questions(questions)
        encoded_state = self._encode_state(input)
        encoded_questions = self._encode_questions(questions)
        headers = self._auth_headers()
        payload: dict[str, Any] = {
            "model": self.model,
            "state": encoded_state,
            "questions": encoded_questions,
        }
        response = await self._transport.post_json(
            self._url,
            headers=headers,
            payload=payload,
            provider="typesafe",
        )
        if not (200 <= response.status < 300):
            raise build_http_error(response, provider="typesafe")
        return self._decode_response(response, questions)

    def _auth_headers(self) -> dict[str, str]:
        if not self.api_key:
            if self._client_supplies_auth:
                return {}
            msg = "Typesafe Decisions classifier requires an API key"
            raise ValueError(msg)
        return {"Authorization": f"Bearer {self.api_key}"}

    @staticmethod
    def _encode_state(input_value: ClassifierInput) -> Any:
        raw_input: object = input_value
        if isinstance(raw_input, (bytes, bytearray)):
            msg = "TypesafeDecisionsClassifier does not accept raw bytes state"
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
                    msg = f"TypesafeDecisionsClassifier only supports text ClassifierInputPart, got {item.kind!r}"
                    raise ValueError(msg)
                encoded.append(item.text)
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
                if question.true_description is not None or question.false_description is not None:
                    criteria: dict[str, str] = {}
                    if question.true_description is not None:
                        criteria["true_description"] = question.true_description
                    if question.false_description is not None:
                        criteria["false_description"] = question.false_description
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
                    "levels": list(question.levels),
                }
        return encoded

    def _decode_response(
        self,
        response: HttpResponse,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        try:
            decoded = decode_json(response.content)
        except (msgspec.DecodeError, ValueError, TypeError) as exc:
            msg = "Typesafe Decisions response contained invalid JSON"
            raise ClassifierError(msg, status_code=response.status, provider="typesafe") from exc
        if not isinstance(decoded, Mapping):
            msg = "Typesafe Decisions response JSON root must be an object"
            raise ClassifierError(msg, status_code=response.status, provider="typesafe")

        answers_raw = decoded.get("answers")
        if not isinstance(answers_raw, Mapping):
            msg = "Typesafe Decisions response omitted 'answers' mapping"
            raise ClassifierError(msg, status_code=response.status, provider="typesafe")

        decoded_answers = {
            key: _decode_typesafe_answer(key, question, answers_raw.get(key)) for key, question in questions.items()
        }
        model_raw = decoded.get("model")
        resolved_model = str(model_raw) if isinstance(model_raw, str) and model_raw else self.model
        usage = parse_usage(decoded.get("usage"))
        return ClassifierResponse(
            answers=decoded_answers,
            model=resolved_model,
            usage=usage,
            raw_response=dict(decoded),
        )


def _decode_typesafe_answer(key: str, question: Question, raw_item: object) -> Answer:
    return decode_answer_item(
        key,
        question,
        raw_item,
        reason_keys=("reason", "message"),
        binary_types=("noul", "binary"),
        invalid_type_code="invalid_answer_type",
        binary_label="noul",
        allow_bool_value=True,
        choice_keys=("choice", "value"),
        score_keys=("score", "level"),
    )
