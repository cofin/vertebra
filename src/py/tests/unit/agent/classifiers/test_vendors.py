"""Unit tests for OpenAIDecisionsClassifier and TypesafeDecisionsClassifier."""

from typing import Any

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient
from vertebra.agent.classifiers.openai import (
    DEFAULT_OPENAI_DECISIONS_MODEL,
    OpenAIDecisionsClassifier,
)
from vertebra.agent.classifiers.types import (
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    Classifier,
    ClassifierError,
    ClassifierInput,
    ClassifierInputPart,
    Question,
    RefusalAnswer,
    Score,
    ScoreAnswer,
)
from vertebra.agent.classifiers.typesafe import (
    DEFAULT_TYPESAFE_MODEL,
    TypesafeDecisionsClassifier,
)
from vertebra.agent.runtime import RetryPolicy
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.anyio
@pytest.mark.parametrize("answer_shape", ["list", "dict"])
async def test_openai_decisions_wire_contract_and_decoding(answer_shape: str) -> None:
    """OpenAIDecisionsClassifier encodes predicate/choice/score, forces BinaryAnswer.confidence=None, and decodes refusals and usage."""
    captured: list[tuple[WireRequest, dict[str, Any]]] = []

    def handle(request: WireRequest) -> WireResponse:
        body = decode_json(request.body)
        captured.append((request, body))
        answers: Any
        if answer_shape == "list":
            answers = [
                {"name": "safe", "type": "predicate", "probability": 0.91, "confidence": 0.99},
                {
                    "name": "route",
                    "type": "choice",
                    "value": "billing",
                    "probabilities": {"billing": 0.85, "support": 0.15},
                    "confidence": 0.85,
                },
                {
                    "name": "severity",
                    "type": "score",
                    "level": 2,
                    "probabilities": {"low": 0.1, "high": 0.9},
                    "confidence": 0.8,
                },
                {"name": "blocked", "type": "refusal", "reason": "policy_violation", "code": "safety"},
            ]
        else:
            answers = {
                "safe": {"type": "predicate", "probability": 0.91, "confidence": 0.99},
                "route": {
                    "type": "choice",
                    "choice": "billing",
                    "probabilities": {"billing": 0.85, "support": 0.15},
                    "confidence": 0.85,
                },
                "severity": {
                    "type": "score",
                    "score": 2.0,
                    "probabilities": {"low": 0.1, "high": 0.9},
                    "confidence": 0.8,
                },
                "blocked": {"type": "refusal", "reason": "policy_violation", "code": "safety"},
            }
        return WireResponse(
            status=200,
            chunks=(
                encode_json_bytes(
                    {
                        "model": "gpt-6-luna-2026",
                        "answers": answers,
                        "usage": {
                            "input_tokens": 42,
                            "output_tokens": 0,
                            "input_tokens_details": {"cached_tokens": 10},
                            "output_tokens_details": {"reasoning_tokens": 3},
                        },
                    }
                ),
            ),
        )

    questions: dict[str, Question] = {
        "safe": Binary(instructions="Is request safe?", true_description="No risk"),
        "route": Choice(instructions="Pick queue", choices={"billing": "Invoice", "support": "Help"}),
        "severity": Score(instructions="Rate impact", levels=("low", "high")),
        "blocked": Binary(instructions="Evaluate restricted prompt"),
    }

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            classifier = OpenAIDecisionsClassifier(
                api_key="test-token-placeholder",
                base_url=server.url,
                organization="org-test",
                client=client,
            )
            assert isinstance(classifier, Classifier)
            assert classifier.model == DEFAULT_OPENAI_DECISIONS_MODEL == "gpt-6-luna"
            response = await classifier.classify(input={"ticket_id": 7, "tier": "pro"}, questions=questions)
    finally:
        client.close()

    assert len(captured) == 1
    req, payload = captured[0]
    assert req.method == "POST"
    assert req.target == "/decisions"
    assert req.header("authorization") == "Bearer test-token-placeholder"
    assert req.header("openai-organization") == "org-test"
    assert payload["model"] == "gpt-6-luna"
    assert payload["input"] == {"ticket_id": 7, "tier": "pro"}
    assert payload["questions"] == [
        {
            "name": "safe",
            "type": "predicate",
            "instructions": "Is request safe?",
            "criteria": {"true_description": "No risk"},
        },
        {
            "name": "route",
            "type": "choice",
            "instructions": "Pick queue",
            "choices": [
                {"value": "billing", "description": "Invoice"},
                {"value": "support", "description": "Help"},
            ],
        },
        {
            "name": "severity",
            "type": "score",
            "instructions": "Rate impact",
            "levels": [
                {"level": 1, "description": "low"},
                {"level": 2, "description": "high"},
            ],
        },
        {
            "name": "blocked",
            "type": "predicate",
            "instructions": "Evaluate restricted prompt",
        },
    ]

    assert response.model == "gpt-6-luna-2026"
    assert response.usage == GenAiUsage(
        input_tokens=42,
        output_tokens=0,
        thought_tokens=3,
        cached_input_tokens=10,
    )
    safe_answer = response.answers["safe"]
    assert isinstance(safe_answer, BinaryAnswer)
    assert safe_answer.probability == 0.91
    assert safe_answer.confidence == pytest.approx(0.99)
    assert response.answers["route"] == ChoiceAnswer(
        choice="billing",
        probabilities={"billing": 0.85, "support": 0.15},
        confidence=0.85,
    )
    assert response.answers["severity"] == ScoreAnswer(
        score=2.0,
        probabilities={"low": 0.1, "high": 0.9},
        confidence=0.8,
        legend=("low", "high"),
    )
    assert response.answers["blocked"] == RefusalAnswer(reason="policy_violation", code="safety")


@pytest.mark.anyio
async def test_openai_decisions_sequence_input_and_rejects_binary_parts() -> None:
    """OpenAIDecisionsClassifier accepts text ClassifierInputPart and rejects bytes/uri parts."""
    received_inputs: list[Any] = []

    def handle(request: WireRequest) -> WireResponse:
        body = decode_json(request.body)
        received_inputs.append(body["input"])
        return WireResponse(
            status=200,
            chunks=(encode_json_bytes({"answers": {"q": {"type": "predicate", "probability": 0.6}}}),),
        )

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            classifier = OpenAIDecisionsClassifier(
                api_key="test-token-placeholder",
                base_url=server.url,
                client=client,
            )
            valid_input: ClassifierInput = [
                "first",
                ClassifierInputPart(kind="text", text="second"),
                {"meta": True},
            ]
            res = await classifier.classify(input=valid_input, questions={"q": Binary(instructions="Check")})
            assert res.answers["q"] == BinaryAnswer(probability=0.6, confidence=None)

            with pytest.raises(ValueError, match="text ClassifierInputPart"):
                await classifier.classify(
                    input=[ClassifierInputPart(kind="bytes", data=b"raw", mime_type="image/png")],
                    questions={"q": Binary(instructions="Check")},
                )
            with pytest.raises(ValueError, match="text ClassifierInputPart"):
                await classifier.classify(
                    input=[ClassifierInputPart(kind="uri", uri="gs://bucket/doc.pdf", mime_type="application/pdf")],
                    questions={"q": Binary(instructions="Check")},
                )
    finally:
        client.close()

    assert received_inputs == [["first", "second", {"meta": True}]]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "questions",
    [
        {f"q{idx}": Binary(instructions="Check") for idx in range(401)},
        {"s": Score(instructions="Rate", levels=tuple(f"l{idx}" for idx in range(11)))},
    ],
)
async def test_openai_decisions_enforces_question_and_level_limits(questions: dict[str, Question]) -> None:
    """OpenAIDecisionsClassifier enforces 400 questions and 10 Score levels before sending requests."""
    calls = 0

    def handle(_request: WireRequest) -> WireResponse:
        nonlocal calls
        calls += 1
        return WireResponse(status=200, chunks=(b"{}",))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            classifier = OpenAIDecisionsClassifier(
                api_key="test-token-placeholder",
                base_url=server.url,
                client=client,
            )
            with pytest.raises(ValueError):
                await classifier.classify(input="check", questions=questions)
    finally:
        client.close()

    assert calls == 0


@pytest.mark.anyio
async def test_openai_decisions_scopes_ambient_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient OPENAI_API_KEY is read only on default base_url and never leaked to custom endpoints."""
    monkeypatch.setenv("OPENAI_API_KEY", "test-token-placeholder")

    default_classifier = OpenAIDecisionsClassifier()
    assert default_classifier.api_key == "test-token-placeholder"
    await default_classifier.aclose()

    observed_auth: list[str | None] = []

    def handle(request: WireRequest) -> WireResponse:
        observed_auth.append(request.header("authorization"))
        return WireResponse(
            status=200,
            chunks=(encode_json_bytes({"answers": {"q": {"type": "predicate", "probability": 0.5}}}),),
        )

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            custom_with_client = OpenAIDecisionsClassifier(base_url=server.url, client=client)
            assert custom_with_client.api_key is None
            await custom_with_client.classify(input="hello", questions={"q": Binary(instructions="Check")})

            custom_without_client = OpenAIDecisionsClassifier(base_url=server.url)
            assert custom_without_client.api_key is None
            with pytest.raises(ValueError, match="API key"):
                await custom_without_client.classify(input="hello", questions={"q": Binary(instructions="Check")})
    finally:
        client.close()

    assert observed_auth == [None]


@pytest.mark.anyio
async def test_typesafe_decisions_wire_contract_and_ambient_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """TypesafeDecisionsClassifier targets /v1/systemone with jev-latest, state/noul/choice/score, and scoped ambient key."""
    monkeypatch.setenv("TYPESAFE_API_KEY", "test-token-placeholder")

    default_classifier = TypesafeDecisionsClassifier()
    assert default_classifier.model == DEFAULT_TYPESAFE_MODEL == "jev-latest"
    assert default_classifier.base_url == "https://api.typesafe.ai/v1/systemone"
    assert default_classifier.api_key == "test-token-placeholder"
    await default_classifier.aclose()

    captured: list[tuple[WireRequest, dict[str, Any]]] = []

    def handle(request: WireRequest) -> WireResponse:
        body = decode_json(request.body)
        captured.append((request, body))
        return WireResponse(
            status=200,
            chunks=(
                encode_json_bytes(
                    {
                        "model": "jev-latest",
                        "answers": {
                            "flag": {"type": "noul", "probability": 0.88, "confidence": 0.77},
                            "route": {
                                "type": "choice",
                                "choice": "escalate",
                                "probabilities": {"allow": 0.1, "escalate": 0.9},
                                "confidence": 0.9,
                            },
                            "risk": {
                                "type": "score",
                                "score": 3.0,
                                "probabilities": {"low": 0.05, "med": 0.15, "high": 0.8},
                                "confidence": 0.82,
                            },
                            "safety": {"type": "refusal", "reason": "blocked", "code": "content_policy"},
                        },
                        "usage": {"input_tokens": 25, "output_tokens": 0, "thought_tokens": 2},
                    }
                ),
            ),
        )

    questions: dict[str, Question] = {
        "flag": Binary(instructions="Should flag?", true_description="Suspicious"),
        "route": Choice(instructions="Pick action", choices=("allow", "escalate")),
        "risk": Score(instructions="Score risk", levels=("low", "med", "high")),
        "safety": Binary(instructions="Check safety"),
    }
    state_input: ClassifierInput = ["step1", ClassifierInputPart(kind="text", text="step2"), {"user": "alex"}]

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            custom_url = f"{server.url}/v1/systemone"
            custom_no_key = TypesafeDecisionsClassifier(base_url=custom_url)
            assert custom_no_key.api_key is None
            with pytest.raises(ValueError, match="API key"):
                await custom_no_key.classify(input="x", questions={"flag": Binary(instructions="Check")})

            classifier = TypesafeDecisionsClassifier(
                api_key="test-token-placeholder",
                base_url=custom_url,
                client=client,
            )
            assert isinstance(classifier, Classifier)
            response = await classifier.classify(input=state_input, questions=questions)

            with pytest.raises(ValueError, match="text ClassifierInputPart"):
                await classifier.classify(
                    input=[
                        ClassifierInputPart(kind="uri", uri="https://example.invalid/a.txt", mime_type="text/plain")
                    ],
                    questions={"flag": Binary(instructions="Check")},
                )
    finally:
        client.close()

    assert len(captured) == 1
    req, payload = captured[0]
    assert req.method == "POST"
    assert req.target == "/v1/systemone"
    assert req.header("authorization") == "Bearer test-token-placeholder"
    assert payload == {
        "model": "jev-latest",
        "state": ["step1", "step2", {"user": "alex"}],
        "questions": {
            "flag": {
                "type": "noul",
                "instructions": "Should flag?",
                "criteria": {"true_description": "Suspicious"},
            },
            "route": {
                "type": "choice",
                "instructions": "Pick action",
                "choices": [{"value": "allow"}, {"value": "escalate"}],
            },
            "risk": {
                "type": "score",
                "instructions": "Score risk",
                "levels": ["low", "med", "high"],
            },
            "safety": {
                "type": "noul",
                "instructions": "Check safety",
            },
        },
    }

    assert response.model == "jev-latest"
    assert response.usage == GenAiUsage(input_tokens=25, output_tokens=0, thought_tokens=2)
    assert response.answers["flag"] == BinaryAnswer(probability=0.88, confidence=0.77)
    assert response.answers["route"] == ChoiceAnswer(
        choice="escalate",
        probabilities={"allow": 0.1, "escalate": 0.9},
        confidence=0.9,
    )
    assert response.answers["risk"] == ScoreAnswer(
        score=3.0,
        probabilities={"low": 0.05, "med": 0.15, "high": 0.8},
        confidence=0.82,
        legend=("low", "med", "high"),
    )
    assert response.answers["safety"] == RefusalAnswer(reason="blocked", code="content_policy")


@pytest.mark.anyio
@pytest.mark.parametrize("vendor", ["openai", "typesafe"])
@pytest.mark.parametrize("status_code", [429, 500, 503, 529])
async def test_vendor_classifiers_retry_transient_http_statuses(vendor: str, status_code: int) -> None:
    """OpenAIDecisionsClassifier and TypesafeDecisionsClassifier retry HTTP 429, 500, 503, and 529."""
    attempts = 0
    sleeps: list[float] = []

    def handle(_request: WireRequest) -> WireResponse:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return WireResponse(status=status_code, headers=(("Retry-After", "0.2"),), chunks=(b'{"error":"busy"}',))
        answer_key = "predicate" if vendor == "openai" else "noul"
        return WireResponse(
            status=200,
            chunks=(encode_json_bytes({"answers": {"q": {"type": answer_key, "probability": 0.75}}}),),
        )

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    policy = RetryPolicy(max_attempts=2, base_delay_seconds=0.05, max_delay_seconds=0.5, jitter_ratio=0.0)
    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            classifier: OpenAIDecisionsClassifier | TypesafeDecisionsClassifier
            if vendor == "openai":
                classifier = OpenAIDecisionsClassifier(
                    api_key="test-token-placeholder",
                    base_url=server.url,
                    client=client,
                    retry_policy=policy,
                    sleep=fake_sleep,
                )
            else:
                classifier = TypesafeDecisionsClassifier(
                    api_key="test-token-placeholder",
                    base_url=f"{server.url}/v1/systemone",
                    client=client,
                    retry_policy=policy,
                    sleep=fake_sleep,
                )
            response = await classifier.classify(input="ping", questions={"q": Binary(instructions="Check")})
    finally:
        client.close()

    assert attempts == 2
    assert sleeps == [0.2]
    assert response.answers["q"] == BinaryAnswer(probability=0.75, confidence=None)


@pytest.mark.anyio
@pytest.mark.parametrize("vendor", ["openai", "typesafe"])
@pytest.mark.parametrize("status_code", [302, 400])
async def test_vendor_classifiers_reject_redirects_and_non_2xx_errors(vendor: str, status_code: int) -> None:
    """Vendor classifiers do not follow HTTP 302 redirects and raise ClassifierError on non-2xx responses."""

    def handle(_request: WireRequest) -> WireResponse:
        if status_code == 302:
            return WireResponse(status=302, headers=(("Location", "https://example.invalid/redirect"),))
        return WireResponse(
            status=400,
            chunks=(encode_json_bytes({"error": {"message": "bad request", "code": "invalid_input"}}),),
        )

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            classifier: OpenAIDecisionsClassifier | TypesafeDecisionsClassifier
            if vendor == "openai":
                classifier = OpenAIDecisionsClassifier(
                    api_key="test-token-placeholder",
                    base_url=server.url,
                    client=client,
                )
            else:
                classifier = TypesafeDecisionsClassifier(
                    api_key="test-token-placeholder",
                    base_url=f"{server.url}/v1/systemone",
                    client=client,
                )
            with pytest.raises(ClassifierError) as exc_info:
                await classifier.classify(input="ping", questions={"q": Binary(instructions="Check")})
    finally:
        client.close()

    assert len(server.requests) == 1
    assert exc_info.value.status_code == status_code
    assert exc_info.value.provider == vendor
    if status_code == 400:
        assert exc_info.value.code == "invalid_input"


@pytest.mark.anyio
@pytest.mark.parametrize("vendor", ["openai", "typesafe"])
async def test_vendor_classifiers_aclose_respects_client_ownership(vendor: str) -> None:
    """aclose closes internally created clients and leaves caller-supplied clients open."""
    caller_client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    borrowed: OpenAIDecisionsClassifier | TypesafeDecisionsClassifier
    owned: OpenAIDecisionsClassifier | TypesafeDecisionsClassifier
    if vendor == "openai":
        borrowed = OpenAIDecisionsClassifier(api_key="test-token-placeholder", client=caller_client)
        owned = OpenAIDecisionsClassifier(api_key="test-token-placeholder")
    else:
        borrowed = TypesafeDecisionsClassifier(api_key="test-token-placeholder", client=caller_client)
        owned = TypesafeDecisionsClassifier(api_key="test-token-placeholder")

    await borrowed.aclose()
    assert caller_client.closed is False
    caller_client.close()

    owned_client = owned._transport._ensure_client()
    assert isinstance(owned_client, AsyncHttpClient)
    assert owned_client.closed is False
    async with owned:
        pass
    assert owned_client.closed is True
