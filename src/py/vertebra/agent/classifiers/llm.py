"""ModelProvider-backed structured JSON fallback classifier."""

import base64
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, cast

import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.classifiers._parsing import (
    parse_finite_float,
    parse_optional_unit_float,
    parse_probabilities,
    parse_unit_float,
)
from vertebra.agent.classifiers.types import (
    Answer,
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    ClassifierInput,
    ClassifierInputPart,
    ClassifierResponse,
    Question,
    RefusalAnswer,
    ScoreAnswer,
    validate_questions,
)
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.runtime import BatchedModelProvider, ModelDelta, ModelProvider
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.telemetry.genai import GenAiUsage

__all__ = ("LLMClassifier",)

_DEFAULT_SYSTEM_INSTRUCTION: str = (
    "You are a structured classification engine. Evaluate the input against each named question and "
    "respond with a single JSON object matching this schema with no extra prose:\n"
    '{"answers": {"<question_key>": <answer_object>}}\n'
    "Answer schemas by question type:\n"
    '- choice: {"type": "choice", "choice": "<allowed_label>", "probabilities": {"<label>": <float 0..1>}, "confidence": <float 0..1>}\n'
    '- binary: {"type": "binary", "probability": <float 0..1>, "confidence": <float 0..1>}\n'
    '- score: {"type": "score", "score": <float>, "probabilities": {"<level>": <float 0..1>}, "confidence": <float 0..1>}\n'
    '- refusal: {"type": "refusal", "reason": "<reason>", "code": "<code_or_null>"}'
)


class LLMClassifier:
    """Fallback classifier backed by any ``ModelProvider`` or ``BatchedModelProvider`` implementation."""

    __slots__ = ("model", "provider", "system_instruction")

    def __init__(
        self,
        provider: ModelProvider | BatchedModelProvider,
        *,
        system_instruction: str | None = None,
        model: str | None = None,
    ) -> None:
        self.provider = provider
        self.system_instruction = system_instruction
        self.model = model

    async def __aenter__(self) -> Self:
        """Enter the async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit the async context manager and run ``aclose``."""
        await self.aclose()

    async def aclose(self) -> None:
        """No-op close hook because ``provider`` ownership remains with the caller."""
        return

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        """Classify ``input`` against ``questions`` using ``provider.stream_chat`` or ``stream_chat_batches``."""
        validate_questions(questions)
        system_prompt = (
            f"{self.system_instruction}\n\n{_DEFAULT_SYSTEM_INSTRUCTION}"
            if self.system_instruction
            else _DEFAULT_SYSTEM_INSTRUCTION
        )
        prompt_payload = {
            "input": self._encode_input(input),
            "questions": self._encode_questions(questions),
        }
        messages = (AgentMessage(role="user", content=encode_json(prompt_payload)),)

        text_parts: list[str] = []
        usage: GenAiUsage | None = None
        response_model: str | None = None

        def _collect(delta: ModelDelta) -> None:
            nonlocal usage, response_model
            if delta.raw_started:
                return
            if delta.event_type == "delta" and delta.text:
                text_parts.append(delta.text)
            if delta.usage is not None:
                usage = delta.usage
            if delta.response_model is not None:
                response_model = delta.response_model

        start_batches: Callable[..., AsyncIterator[Sequence[ModelDelta]]] | None = getattr(
            self.provider, "stream_chat_batches", None
        )
        stream: AsyncIterator[Any] = (
            start_batches(messages, (), system_prompt)
            if start_batches is not None
            else cast("ModelProvider", self.provider).stream_chat(messages, (), system_prompt)
        )
        try:
            if start_batches is not None:
                async for batch in cast("AsyncIterator[Sequence[ModelDelta]]", stream):
                    for delta in batch:
                        _collect(delta)
            else:
                async for delta in cast("AsyncIterator[ModelDelta]", stream):
                    _collect(delta)
        finally:
            await aclose_quietly(stream)

        resolved_model = response_model or self.model or getattr(self.provider, "model", None)
        raw_text = "".join(text_parts).strip()
        if not raw_text:
            return ClassifierResponse(
                answers=_refuse_all(questions, reason="Model returned an empty response", code="empty_response"),
                model=resolved_model,
                usage=usage,
            )

        cleaned = _strip_markdown_fence(raw_text)
        try:
            decoded = decode_json(cleaned)
        except (msgspec.DecodeError, ValueError, TypeError):
            return ClassifierResponse(
                answers=_refuse_all(questions, reason="Model returned invalid JSON", code="invalid_json"),
                model=resolved_model,
                usage=usage,
            )

        if not isinstance(decoded, Mapping):
            return ClassifierResponse(
                answers=_refuse_all(questions, reason="Model JSON root must be an object", code="invalid_response"),
                model=resolved_model,
                usage=usage,
            )

        raw_response = dict(decoded)
        answers_raw = decoded.get("answers")
        if not isinstance(answers_raw, Mapping):
            return ClassifierResponse(
                answers=_refuse_all(
                    questions, reason="Model response omitted 'answers' mapping", code="missing_answers"
                ),
                model=resolved_model,
                usage=usage,
                raw_response=raw_response,
            )

        decoded_answers = {
            key: _decode_question_answer(key, question, answers_raw.get(key)) for key, question in questions.items()
        }
        return ClassifierResponse(
            answers=decoded_answers,
            model=resolved_model,
            usage=usage,
            raw_response=raw_response,
        )

    @staticmethod
    def _encode_input(input_value: ClassifierInput) -> Any:
        if isinstance(input_value, str):
            return input_value
        if isinstance(input_value, Mapping):
            return dict(input_value)
        encoded: list[Any] = []
        for item in input_value:
            if isinstance(item, str):
                encoded.append(item)
            elif isinstance(item, ClassifierInputPart):
                encoded.append(_encode_input_part(item))
            else:
                encoded.append(dict(item))
        return encoded

    @staticmethod
    def _encode_questions(questions: Mapping[str, Question]) -> dict[str, dict[str, Any]]:
        encoded: dict[str, dict[str, Any]] = {}
        for key, question in questions.items():
            if isinstance(question, Choice):
                encoded[key] = {
                    "type": "choice",
                    "instructions": question.instructions,
                    "choices": [
                        {"label": label, "description": desc} if desc is not None else {"label": label}
                        for label, desc in question.label_descriptions()
                    ],
                }
            elif isinstance(question, Binary):
                entry: dict[str, Any] = {
                    "type": "binary",
                    "instructions": question.instructions,
                }
                if question.true_description is not None:
                    entry["true_description"] = question.true_description
                if question.false_description is not None:
                    entry["false_description"] = question.false_description
                encoded[key] = entry
            else:
                encoded[key] = {
                    "type": "score",
                    "instructions": question.instructions,
                    "levels": list(question.levels),
                }
        return encoded


def _encode_input_part(part: ClassifierInputPart) -> dict[str, Any]:
    if part.kind == "text":
        return {"kind": "text", "text": part.text}
    if part.kind == "bytes":
        return {
            "kind": "bytes",
            "mime_type": part.mime_type,
            "data_base64": base64.b64encode(part.data or b"").decode("ascii"),
        }
    return {"kind": "uri", "mime_type": part.mime_type, "uri": part.uri}


def _strip_markdown_fence(text: str) -> str:
    stripped = text.strip()
    if not stripped.startswith("```"):
        return stripped
    newline_index = stripped.find("\n")
    body = stripped[newline_index + 1 :] if newline_index != -1 else stripped[3:]
    body = body.removesuffix("```")
    return body.strip()


def _refuse_all(questions: Mapping[str, Question], *, reason: str, code: str) -> dict[str, Answer]:
    refusal = RefusalAnswer(reason=reason, code=code)
    return dict.fromkeys(questions, refusal)


def _decode_question_answer(key: str, question: Question, raw_item: object) -> Answer:
    if not isinstance(raw_item, Mapping):
        return RefusalAnswer(reason=f"Missing or invalid answer for question '{key}'", code="missing_answer")
    if raw_item.get("type") == "refusal":
        reason_raw = raw_item.get("reason")
        code_raw = raw_item.get("code")
        return RefusalAnswer(
            reason=str(reason_raw) if reason_raw is not None else "",
            code=str(code_raw) if code_raw is not None else None,
        )

    confidence, confidence_ok = parse_optional_unit_float(raw_item.get("confidence"))
    if not confidence_ok:
        return RefusalAnswer(reason=f"Invalid confidence value for question '{key}'", code="invalid_confidence")

    if isinstance(question, Choice):
        choice_val = raw_item.get("choice")
        if not isinstance(choice_val, str) or choice_val not in question.labels():
            return RefusalAnswer(reason=f"Unknown choice label for question '{key}'", code="invalid_choice")
        probabilities, probs_ok = parse_probabilities(raw_item.get("probabilities"))
        if not probs_ok:
            return RefusalAnswer(reason=f"Invalid probabilities for question '{key}'", code="invalid_probabilities")
        return ChoiceAnswer(choice=choice_val, probabilities=probabilities, confidence=confidence)

    if isinstance(question, Binary):
        prob, prob_ok = parse_unit_float(raw_item.get("probability"))
        if not prob_ok or prob is None:
            return RefusalAnswer(reason=f"Invalid probability for binary question '{key}'", code="invalid_probability")
        return BinaryAnswer(probability=prob, confidence=confidence)

    score_val, score_ok = parse_finite_float(raw_item.get("score"))
    if not score_ok or score_val is None:
        return RefusalAnswer(reason=f"Invalid score for question '{key}'", code="invalid_score")
    probabilities, probs_ok = parse_probabilities(raw_item.get("probabilities"))
    if not probs_ok:
        return RefusalAnswer(reason=f"Invalid probabilities for question '{key}'", code="invalid_probabilities")
    return ScoreAnswer(
        score=score_val,
        probabilities=probabilities,
        confidence=confidence,
        legend=question.levels,
    )
