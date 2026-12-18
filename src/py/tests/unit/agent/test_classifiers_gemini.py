"""Unit tests for GeminiDecisionsClassifier over WireServer and AsyncHttpClient."""

import base64
from typing import Any, cast

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import GcpTokenSnapshot
from vertebra.agent.classifiers._transport import RETRYABLE_STATUS_CODES
from vertebra.agent.classifiers.gemini import (
    DEFAULT_GEMINI_DECISIONS_MODEL,
    VERTEX_DECISIONS_LOCATIONS,
    GeminiDecisionsClassifier,
)
from vertebra.agent.classifiers.types import (
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    Classifier,
    ClassifierError,
    ClassifierInputPart,
    Question,
    RefusalAnswer,
    Score,
    ScoreAnswer,
)
from vertebra.agent.runtime import RetryPolicy
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _FixtureTokenCache:
    """Async token cache test double tracking generation invalidations."""

    def __init__(self, *, quota_project_id: str | None = None) -> None:
        self.quota_project_id = quota_project_id
        self.generation = 1
        self.invalidated: list[int] = []

    async def get_token(self) -> GcpTokenSnapshot:
        return GcpTokenSnapshot(
            access_token=f"test-token-placeholder-{self.generation}",
            expires_at_unix_ms=2**62,
            generation=self.generation,
            quota_project_id=self.quota_project_id,
        )

    def invalidate(self, generation: int) -> None:
        self.invalidated.append(generation)
        if generation == self.generation:
            self.generation += 1


def test_gemini_classifier_constants_and_protocol() -> None:
    """Verify module defaults, supported Vertex locations, and Classifier protocol conformance."""
    assert DEFAULT_GEMINI_DECISIONS_MODEL == "gemini-decision-2"
    assert set(VERTEX_DECISIONS_LOCATIONS) == {"global", "us", "eu"}
    classifier = GeminiDecisionsClassifier(api_key="test-token-placeholder")
    assert isinstance(classifier, Classifier)
    assert classifier.url == "https://generativelanguage.googleapis.com/v1beta/decisions"


@pytest.mark.parametrize(
    ("location", "expected_url"),
    [
        ("global", "https://aiplatform.googleapis.com/v1beta1/projects/proj-1/locations/global/decisions"),
        ("us", "https://aiplatform.us.rep.googleapis.com/v1beta1/projects/proj-1/locations/us/decisions"),
        ("eu", "https://aiplatform.eu.rep.googleapis.com/v1beta1/projects/proj-1/locations/eu/decisions"),
    ],
)
def test_vertex_default_urls_by_location(location: str, expected_url: str) -> None:
    """Vertex AI endpoint selection supports global, us, and eu regional hosts."""
    classifier = GeminiDecisionsClassifier(vertexai=True, project="proj-1", location=location)
    assert classifier.url == expected_url


@pytest.mark.parametrize(
    "kwargs",
    [
        {"vertexai": True, "project": "proj-1", "location": "us-central1"},
        {"vertexai": True, "location": "global"},
        {"vertexai": True, "project": "proj-1", "api_key": "test-token-placeholder"},
        {"vertexai": False, "project": "proj-1"},
        {"vertexai": False, "location": "global"},
        {"vertexai": False, "priority": True},
        {"model": "   ", "api_key": "test-token-placeholder"},
        {"api_key": "   "},
        {"api_key": "test-token-placeholder", "base_url": "   "},
    ],
)
def test_constructor_rejects_invalid_mode_and_location_combinations(
    monkeypatch: pytest.MonkeyPatch,
    kwargs: dict[str, Any],
) -> None:
    """Constructor validates Vertex project, allowed locations, Developer flags, and non-empty strings."""
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_LOCATION", raising=False)
    monkeypatch.delenv("GOOGLE_GENAI_USE_ENTERPRISE", raising=False)
    monkeypatch.delenv("GOOGLE_GENAI_USE_VERTEXAI", raising=False)
    with pytest.raises(ValueError):
        GeminiDecisionsClassifier(**kwargs)


def test_vertex_env_detection_mirrors_google_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    """Vertex mode and project/location resolve from standard Google Cloud environment variables."""
    monkeypatch.setenv("GOOGLE_GENAI_USE_VERTEXAI", "true")
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "env-proj")
    monkeypatch.setenv("GOOGLE_CLOUD_LOCATION", "eu")
    classifier = GeminiDecisionsClassifier()
    assert classifier.vertexai is True
    assert classifier.project == "env-proj"
    assert classifier.location == "eu"
    assert classifier.url == "https://aiplatform.eu.rep.googleapis.com/v1beta1/projects/env-proj/locations/eu/decisions"


@pytest.mark.anyio
async def test_developer_auth_header_and_custom_base_url_key_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Developer mode sends x-goog-api-key and refuses ambient keys for custom non-googleapis hosts."""
    monkeypatch.setenv("GOOGLE_API_KEY", "test-token-placeholder")
    observed_headers: list[tuple[str, str | None]] = []

    def handle(request: WireRequest) -> WireResponse:
        observed_headers.append((request.target, request.header("x-goog-api-key")))
        body = encode_json_bytes({"answers": {"ok": {"type": "noul", "probability": 0.9}}})
        return WireResponse(status=200, chunks=(body,))

    async with WireServer(handle) as server:
        ambient_custom = GeminiDecisionsClassifier(
            vertexai=False,
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        with pytest.raises(ClassifierError, match="explicit api_key"):
            await ambient_custom.classify(input="ping", questions={"ok": Binary(instructions="Is it ok?")})
        assert len(server.requests) == 0

        explicit = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        response = await explicit.classify(input="ping", questions={"ok": Binary(instructions="Is it ok?")})

    assert observed_headers == [("/v1beta/decisions", "test-token-placeholder")]
    answer = response.answers["ok"]
    assert isinstance(answer, BinaryAnswer)
    assert answer.probability == 0.9


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("quota_project_id", "priority", "expected_quota_project"),
    [
        (None, False, "vertex-proj"),
        ("quota-proj", True, "quota-proj"),
    ],
)
async def test_vertex_auth_headers_quota_project_and_priority(
    quota_project_id: str | None,
    priority: bool,
    expected_quota_project: str,
) -> None:
    """Vertex requests include Bearer token, x-goog-user-project, and optional priority header."""
    cache = _FixtureTokenCache(quota_project_id=quota_project_id)

    def handle(request: WireRequest) -> WireResponse:
        assert request.target == "/v1beta1/projects/vertex-proj/locations/us/decisions"
        assert request.header("authorization") == "Bearer test-token-placeholder-1"
        assert request.header("x-goog-user-project") == expected_quota_project
        expected_priority = "priority" if priority else None
        assert request.header("x-vertex-ai-llm-shared-request-type") == expected_priority
        return WireResponse(status=200, chunks=(encode_json_bytes({"answers": {"q": {"probability": 0.75}}}),))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=True,
            project="vertex-proj",
            location="us",
            priority=priority,
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
            token_cache=cast("Any", cache),
        )
        response = await classifier.classify(input="check", questions={"q": Binary(instructions="Check?")})

    answer = response.answers["q"]
    assert isinstance(answer, BinaryAnswer)
    assert answer.probability == 0.75


@pytest.mark.anyio
async def test_ambient_adc_rejects_non_googleapis_base_url_without_request() -> None:
    """Ambient ADC without token_cache raises ClassifierError before sending any request outside googleapis.com."""

    def handle(_request: WireRequest) -> WireResponse:
        return WireResponse(status=200, chunks=(b"{}",))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=True,
            project="vertex-proj",
            location="global",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        with pytest.raises(ClassifierError, match="googleapis.com"):
            await classifier.classify(input="hello", questions={"q": Binary(instructions="Check?")})

    assert len(server.requests) == 0


@pytest.mark.anyio
async def test_vertex_401_invalidates_token_and_retries_once() -> None:
    """HTTP 401 in Vertex mode invalidates the token generation once and retries with fresh headers."""
    cache = _FixtureTokenCache()
    seen_auth: list[str | None] = []

    def handle(request: WireRequest) -> WireResponse:
        seen_auth.append(request.header("authorization"))
        if len(seen_auth) == 1:
            return WireResponse(status=401, chunks=(b'{"error":{"message":"expired"}}',))
        return WireResponse(status=200, chunks=(encode_json_bytes({"answers": {"q": {"probability": 0.6}}}),))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=True,
            project="vertex-proj",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
            token_cache=cast("Any", cache),
        )
        response = await classifier.classify(input="hello", questions={"q": Binary(instructions="Check?")})

    assert cache.invalidated == [1]
    assert seen_auth == ["Bearer test-token-placeholder-1", "Bearer test-token-placeholder-2"]
    assert isinstance(response.answers["q"], BinaryAnswer)


@pytest.mark.anyio
async def test_redirect_302_is_not_followed() -> None:
    """Classifier does not follow HTTP 302 redirects and surfaces ClassifierError with status_code 302."""

    def handle(_request: WireRequest) -> WireResponse:
        return WireResponse(status=302, headers=(("Location", "https://example.invalid/redirected"),))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        with pytest.raises(ClassifierError) as exc_info:
            await classifier.classify(input="hello", questions={"q": Binary(instructions="Check?")})

    assert exc_info.value.status_code == 302
    assert exc_info.value.provider == "gemini"
    assert len(server.requests) == 1


@pytest.mark.anyio
async def test_wire_encoding_multimodal_inputs_and_decoded_answers() -> None:
    """Verify Binary/Choice/Score wire encoding, multimodal input parts, answer decoding, and GenAiUsage."""
    recorded_bodies: list[dict[str, Any]] = []

    def handle(request: WireRequest) -> WireResponse:
        recorded_bodies.append(decode_json(request.body))
        payload = {
            "modelVersion": "gemini-decision-2-001",
            "usageMetadata": {
                "promptTokenCount": 40,
                "toolUsePromptTokenCount": 5,
                "candidatesTokenCount": 0,
                "thoughtsTokenCount": 2,
                "cachedContentTokenCount": 10,
            },
            "answers": {
                "is_urgent": {"type": "noul", "probability": 0.92, "confidence": 0.88},
                "route": {
                    "type": "choice",
                    "choice": "billing",
                    "probabilities": {"billing": 0.9, "support": 0.1},
                    "confidence": 0.85,
                },
                "severity": {
                    "type": "score",
                    "score": 1.0,
                    "probabilities": {"low": 0.1, "high": 0.9},
                    "confidence": 0.8,
                },
            },
        }
        return WireResponse(status=200, chunks=(encode_json_bytes(payload),))

    questions: dict[str, Question] = {
        "is_urgent": Binary(
            instructions="Urgent?",
            true_description="Outage or billing failure",
            false_description="General question",
        ),
        "route": Choice(
            instructions="Which queue?",
            choices={"billing": "Payment issues", "support": "Technical help"},
        ),
        "severity": Score(instructions="Severity", levels=("low", "high")),
    }
    raw_bytes = b"\x89PNG"
    multimodal_input: list[str | ClassifierInputPart | dict[str, Any]] = [
        "Initial context",
        ClassifierInputPart(kind="text", text="Attached screenshot"),
        ClassifierInputPart(kind="bytes", data=raw_bytes, mime_type="image/png"),
        ClassifierInputPart(kind="uri", uri="gs://example-bucket/invoice.pdf", mime_type="application/pdf"),
        {"custom_block": "preserved"},
    ]

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        response = await classifier.classify(input=multimodal_input, questions=questions)

    assert len(recorded_bodies) == 1
    sent = recorded_bodies[0]
    assert sent["model"] == "gemini-decision-2"
    assert sent["input"] == [
        {"text": "Initial context"},
        {"text": "Attached screenshot"},
        {"inline_data": {"mime_type": "image/png", "data": base64.b64encode(raw_bytes).decode("ascii")}},
        {"file_data": {"mime_type": "application/pdf", "file_uri": "gs://example-bucket/invoice.pdf"}},
        {"custom_block": "preserved"},
    ]
    assert sent["questions"] == {
        "is_urgent": {
            "type": "noul",
            "instructions": "Urgent?",
            "criteria": {
                "true_description": "Outage or billing failure",
                "false_description": "General question",
            },
        },
        "route": {
            "type": "choice",
            "instructions": "Which queue?",
            "choices": [
                {"value": "billing", "description": "Payment issues"},
                {"value": "support", "description": "Technical help"},
            ],
        },
        "severity": {
            "type": "score",
            "instructions": "Severity",
            "criteria": ["low", "high"],
        },
    }
    assert response.model == "gemini-decision-2-001"
    assert response.usage == GenAiUsage(input_tokens=45, output_tokens=0, thought_tokens=2, cached_input_tokens=10)
    assert response.answers["is_urgent"] == BinaryAnswer(probability=0.92, confidence=0.88)
    assert response.answers["route"] == ChoiceAnswer(
        choice="billing",
        probabilities={"billing": 0.9, "support": 0.1},
        confidence=0.85,
    )
    assert response.answers["severity"] == ScoreAnswer(
        score=1.0,
        probabilities={"low": 0.1, "high": 0.9},
        confidence=0.8,
        legend=("low", "high"),
    )


@pytest.mark.anyio
async def test_mapping_input_encodes_via_json_and_validates_question_limit() -> None:
    """Mapping inputs encode via encode_json and question count > 1000 fails before network I/O."""
    recorded_inputs: list[Any] = []

    def handle(request: WireRequest) -> WireResponse:
        recorded_inputs.append(decode_json(request.body)["input"])
        return WireResponse(status=200, chunks=(encode_json_bytes({"answers": {"q": {"probability": 0.5}}}),))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        await classifier.classify(input={"tool": "bash", "safe": False}, questions={"q": Binary(instructions="Safe?")})
        too_many = {f"q{idx}": Binary(instructions="Check?") for idx in range(1001)}
        with pytest.raises(ValueError, match="1000"):
            await classifier.classify(input="check", questions=too_many)

    assert len(recorded_inputs) == 1
    assert decode_json(recorded_inputs[0]) == {"tool": "bash", "safe": False}


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("error_shape", "expected_code"),
    [
        ({"code": "SAFETY", "message": "Blocked for safety"}, "safety"),
        ({"status": "PROHIBITED_CONTENT", "message": "Prohibited"}, "prohibited_content"),
        ({"code": 400, "details": [{"reason": "blocklist"}], "message": "Blocklist hit"}, "blocklist"),
        ({"code": "image_safety"}, "image_safety"),
        ({"status": "JAILBREAK", "message": "Prompt injection detected"}, "jailbreak"),
        ({"details": [{"reason": "MODEL_ARMOR"}], "message": "Model Armor block"}, "model_armor"),
        ({"code": "content_blocked", "message": "Blocked"}, "content_blocked"),
    ],
)
async def test_developer_http_400_refusal_codes_map_to_refusal_answer(
    error_shape: dict[str, Any],
    expected_code: str,
) -> None:
    """All seven Developer HTTP 400 refusal codes map every question to RefusalAnswer."""

    def handle(_request: WireRequest) -> WireResponse:
        return WireResponse(status=400, chunks=(encode_json_bytes({"error": error_shape}),))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        response = await classifier.classify(
            input="unsafe",
            questions={
                "q1": Binary(instructions="Check 1?"),
                "q2": Choice(instructions="Check 2?", choices=("a", "b")),
            },
        )

    for key in ("q1", "q2"):
        answer = response.answers[key]
        assert isinstance(answer, RefusalAnswer)
        assert answer.code == expected_code


@pytest.mark.anyio
@pytest.mark.parametrize(
    "feedback_payload",
    [
        {"prompt_feedback": {"block_reason": "SAFETY", "block_reason_message": "Safety block"}},
        {"promptFeedback": {"blockReason": "PROHIBITED_CONTENT"}},
    ],
)
async def test_prompt_feedback_block_reason_maps_to_refusal_answer(feedback_payload: dict[str, Any]) -> None:
    """HTTP 200 prompt_feedback and promptFeedback block reasons map all questions to RefusalAnswer."""

    def handle(_request: WireRequest) -> WireResponse:
        return WireResponse(status=200, chunks=(encode_json_bytes(feedback_payload),))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=True,
            project="vertex-proj",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
            token_cache=cast("Any", _FixtureTokenCache()),
        )
        response = await classifier.classify(input="blocked", questions={"q1": Binary(instructions="Check?")})

    answer = response.answers["q1"]
    assert isinstance(answer, RefusalAnswer)
    assert answer.code in {"safety", "prohibited_content"}


@pytest.mark.anyio
async def test_per_question_refusal_in_answers_preserves_other_answers() -> None:
    """Per-question type=='refusal' yields RefusalAnswer without discarding valid sibling answers."""

    def handle(_request: WireRequest) -> WireResponse:
        payload = {
            "answers": {
                "safe": {"type": "noul", "probability": 0.95},
                "flagged": {"type": "refusal", "reason": "Policy trigger", "code": "safety"},
            }
        }
        return WireResponse(status=200, chunks=(encode_json_bytes(payload),))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        response = await classifier.classify(
            input="mixed",
            questions={"safe": Binary(instructions="Safe?"), "flagged": Binary(instructions="Flagged?")},
        )

    assert response.answers["safe"] == BinaryAnswer(probability=0.95)
    assert response.answers["flagged"] == RefusalAnswer(reason="Policy trigger", code="safety")


@pytest.mark.anyio
@pytest.mark.parametrize("status_code", sorted(RETRYABLE_STATUS_CODES))
async def test_retries_transient_statuses_and_recovers(status_code: int) -> None:
    """GeminiDecisionsClassifier retries HTTP 429, 500, 502, 503, 504, and 529 responses."""
    attempts = 0
    sleeps: list[float] = []

    def handle(_request: WireRequest) -> WireResponse:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return WireResponse(status=status_code, chunks=(b'{"error":{"message":"busy"}}',))
        return WireResponse(status=200, chunks=(encode_json_bytes({"answers": {"q": {"probability": 0.8}}}),))

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    policy = RetryPolicy(max_attempts=2, base_delay_seconds=0.05, jitter_ratio=0.0)
    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
            retry_policy=policy,
            sleep=fake_sleep,
        )
        response = await classifier.classify(input="retry", questions={"q": Binary(instructions="Ok?")})

    assert attempts == 2
    assert sleeps == [0.05]
    assert response.answers["q"] == BinaryAnswer(probability=0.8)


@pytest.mark.anyio
async def test_non_refusal_http_400_raises_classifier_error() -> None:
    """Non-refusal HTTP 400 responses raise ClassifierError with status_code and provider='gemini'."""

    def handle(_request: WireRequest) -> WireResponse:
        body = encode_json_bytes({"error": {"code": 400, "status": "INVALID_ARGUMENT", "message": "Bad input"}})
        return WireResponse(status=400, chunks=(body,))

    async with WireServer(handle) as server:
        classifier = GeminiDecisionsClassifier(
            vertexai=False,
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
        )
        with pytest.raises(ClassifierError, match="Bad input") as exc_info:
            await classifier.classify(input="bad", questions={"q": Binary(instructions="Ok?")})

    assert exc_info.value.status_code == 400
    assert exc_info.value.code == "INVALID_ARGUMENT"
    assert exc_info.value.provider == "gemini"


@pytest.mark.anyio
async def test_aclose_and_context_manager_respect_client_ownership() -> None:
    """aclose closes internally created clients and leaves caller-supplied clients open."""
    caller_client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    borrowed = GeminiDecisionsClassifier(api_key="test-token-placeholder", client=caller_client)
    async with borrowed:
        pass
    assert caller_client.closed is False
    caller_client.close()

    owned = GeminiDecisionsClassifier(api_key="test-token-placeholder")
    owned_client = owned._transport._ensure_client()
    assert isinstance(owned_client, AsyncHttpClient)
    assert owned_client.closed is False
    await owned.aclose()
    assert owned_client.closed is True
