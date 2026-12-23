"""Unit tests for core classifier types, validation, HTTP transport, and LLMClassifier."""

from typing import Any, Literal, cast

import pytest

from tests._support.http import DummyMockModel
from tests.unit._wire import StubRequester, WireRequest, WireResponse, WireServer
from vertebra._vertebra import (
    AsyncHttpClient,
    HttpAddressDeniedError,
    HttpConnectError,
    HttpPoolTimeoutError,
    HttpResponse,
)
from vertebra.agent.classifiers._transport import RETRYABLE_STATUS_CODES, ClassifierHttpTransport
from vertebra.agent.classifiers.llm import LLMClassifier
from vertebra.agent.classifiers.types import (
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    Classifier,
    ClassifierError,
    ClassifierInputPart,
    ClassifierTruncationError,
    Question,
    RefusalAnswer,
    Score,
    ScoreAnswer,
    validate_questions,
)
from vertebra.agent.core.validation import is_googleapis_https_url
from vertebra.agent.runtime import ModelDelta, RetryPolicy
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import encode_json_bytes


@pytest.mark.parametrize(
    ("instructions", "choices"),
    [
        ("", ("a", "b")),
        ("   ", ("a", "b")),
        ("Pick one", ()),
        ("Pick one", ("only",)),
        ("Pick one", tuple(f"c{idx}" for idx in range(256))),
        ("Pick one", ("dup", "dup")),
        ("Pick one", ("valid", "   ")),
        ("Pick one", {"only": "one"}),
        ("Pick one", {f"c{idx}": "desc" for idx in range(256)}),
        ("Pick one", {"valid": "ok", " ": "blank"}),
    ],
)
def test_choice_rejects_invalid_definitions(instructions: str, choices: tuple[str, ...] | dict[str, str]) -> None:
    """Choice validates non-empty instructions, 2..255 choices, uniqueness, and non-blank labels."""
    with pytest.raises(ValueError):
        Choice(instructions=instructions, choices=choices)


def test_choice_helpers_expose_labels_and_descriptions() -> None:
    """Choice.labels and Choice.label_descriptions support tuple and dict forms."""
    tuple_choice = Choice(instructions="Pick", choices=("allow", "block"))
    dict_choice = Choice(instructions="Pick", choices={"allow": "Safe", "block": "Unsafe"})

    assert tuple_choice.labels() == ("allow", "block")
    assert tuple_choice.label_descriptions() == (("allow", None), ("block", None))
    assert dict_choice.labels() == ("allow", "block")
    assert dict_choice.label_descriptions() == (("allow", "Safe"), ("block", "Unsafe"))


@pytest.mark.parametrize("instructions", ["", "   ", "\t\n"])
def test_binary_rejects_blank_instructions(instructions: str) -> None:
    """Binary rejects empty or whitespace-only instructions."""
    with pytest.raises(ValueError):
        Binary(instructions=instructions)


@pytest.mark.parametrize(
    ("instructions", "levels"),
    [
        ("", ("low", "high")),
        ("   ", ("low", "high")),
        ("Rate", ()),
        ("Rate", ("only",)),
        ("Rate", tuple(f"l{idx}" for idx in range(256))),
        ("Rate", ("low", "   ")),
    ],
)
def test_score_rejects_invalid_definitions(instructions: str, levels: tuple[str, ...]) -> None:
    """Score validates non-empty instructions, 2..255 levels, and non-blank level descriptions."""
    with pytest.raises(ValueError):
        Score(instructions=instructions, levels=levels)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"kind": "text"},
        {"kind": "text", "text": "hello", "data": b"raw"},
        {"kind": "text", "text": "hello", "uri": "https://example.invalid/doc"},
        {"kind": "text", "text": "hello", "mime_type": "text/plain"},
        {"kind": "bytes", "mime_type": "image/png"},
        {"kind": "bytes", "data": b"png", "mime_type": None},
        {"kind": "bytes", "data": b"png", "mime_type": "   "},
        {"kind": "bytes", "data": b"png", "mime_type": "image/png", "text": "extra"},
        {"kind": "bytes", "data": b"png", "mime_type": "image/png", "uri": "gs://b/k"},
        {"kind": "uri", "mime_type": "application/pdf"},
        {"kind": "uri", "uri": "   ", "mime_type": "application/pdf"},
        {"kind": "uri", "uri": "gs://bucket/file.pdf", "mime_type": None},
        {"kind": "uri", "uri": "gs://bucket/file.pdf", "mime_type": "   "},
        {"kind": "uri", "uri": "gs://bucket/file.pdf", "mime_type": "application/pdf", "text": "extra"},
        {"kind": "uri", "uri": "gs://bucket/file.pdf", "mime_type": "application/pdf", "data": b"raw"},
        {"kind": "other", "text": "hello"},
    ],
)
def test_classifier_input_part_rejects_invalid_states(kwargs: dict[str, Any]) -> None:
    """ClassifierInputPart enforces required fields and mutual exclusivity per kind."""
    with pytest.raises(ValueError):
        ClassifierInputPart(**kwargs)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"kind": "text", "text": "hello"},
        {"kind": "bytes", "data": b"\x89PNG", "mime_type": "image/png"},
        {"kind": "uri", "uri": "gs://bucket/doc.pdf", "mime_type": "application/pdf"},
    ],
)
def test_classifier_input_part_accepts_valid_states(kwargs: dict[str, Any]) -> None:
    """ClassifierInputPart constructs cleanly for valid text, bytes, and uri inputs."""
    part = ClassifierInputPart(**kwargs)
    assert part.kind == kwargs["kind"]


@pytest.mark.parametrize(
    ("questions", "kwargs", "exc_type"),
    [
        ({}, {}, ValueError),
        ({"   ": Binary(instructions="ok")}, {}, ValueError),
        ({"q1": "not-a-question"}, {}, TypeError),
        (
            {
                "q1": Binary(instructions="first"),
                "q2": Binary(instructions="second"),
            },
            {"max_questions": 1},
            ValueError,
        ),
        (
            {"s1": Score(instructions="rate", levels=("low", "med", "high"))},
            {"max_score_levels": 2},
            ValueError,
        ),
    ],
)
def test_validate_questions_rejects_invalid_mappings(
    questions: dict[str, Any],
    kwargs: dict[str, int],
    exc_type: type[Exception],
) -> None:
    """validate_questions enforces non-empty mappings, valid questions, and provider limits."""
    with pytest.raises(exc_type):
        validate_questions(questions, **kwargs)


@pytest.mark.parametrize(
    ("probability", "expected"),
    [
        (0.0, False),
        (0.49, False),
        (0.5, True),
        (1.0, True),
    ],
)
def test_binary_answer_value_threshold(probability: float, expected: bool) -> None:
    """BinaryAnswer.value returns True at or above 0.5 and False below."""
    answer = BinaryAnswer(probability=probability)
    assert answer.value is expected


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://aiplatform.googleapis.com", True),
        ("https://aiplatform.us.rep.googleapis.com:443", True),
        ("https://googleapis.com/v1beta/decisions", True),
        ("http://aiplatform.googleapis.com", False),
        ("https://evilgoogleapis.com", False),
        ("https://aiplatform.googleapis.com.evil.test", False),
        ("https://user@aiplatform.googleapis.com", False),
        ("https://user:pass@aiplatform.googleapis.com", False),
        ("https://aiplatform.googleapis.com:8443", False),
        ("", False),
    ],
)
def test_is_googleapis_https_url(url: str, expected: bool) -> None:
    """is_googleapis_https_url permits only HTTPS googleapis.com hosts without userinfo or custom ports."""
    assert is_googleapis_https_url(url) is expected


def test_transport_rejects_redirect_following_client_and_bad_timeout() -> None:
    """ClassifierHttpTransport rejects follow_redirects=True clients and non-positive timeouts."""
    with pytest.raises(ValueError, match="follow_redirects=False"):
        ClassifierHttpTransport(AsyncHttpClient(follow_redirects=True))
    with pytest.raises(ValueError, match="timeout_s"):
        ClassifierHttpTransport(timeout_s=0.0)


async def test_transport_does_not_follow_302_redirects() -> None:
    """ClassifierHttpTransport returns HTTP 302 directly without following Location."""

    def handle(_request: WireRequest) -> WireResponse:
        return WireResponse(status=302, headers=(("Location", "https://example.invalid/steal"),))

    async with WireServer(handle) as server:
        transport = ClassifierHttpTransport(AsyncHttpClient(follow_redirects=False, trust_env=False))
        response = await transport.post_json(
            f"{server.url}/decisions",
            headers={"Authorization": "Bearer test-token-placeholder"},
            payload={"ping": True},
            provider="test",
        )
        await transport.aclose()

    assert response.status == 302
    assert len(server.requests) == 1


@pytest.mark.parametrize("status_code", sorted(RETRYABLE_STATUS_CODES))
async def test_transport_retries_transient_statuses(status_code: int) -> None:
    """ClassifierHttpTransport retries HTTP 429, 5xx, and 529 responses via RetryPolicy."""
    calls = 0
    sleeps: list[float] = []

    def handle(_request: WireRequest) -> WireResponse:
        nonlocal calls
        calls += 1
        if calls == 1:
            return WireResponse(
                status=status_code,
                headers=(("Retry-After", "999"),),
                chunks=(b'{"error":"busy"}',),
            )
        return WireResponse(status=200, chunks=(b'{"ok":true}',))

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    policy = RetryPolicy(max_attempts=2, base_delay_seconds=0.1, max_delay_seconds=0.5, jitter_ratio=0.0)
    async with WireServer(handle) as server:
        transport = ClassifierHttpTransport(
            AsyncHttpClient(follow_redirects=False, trust_env=False),
            retry_policy=policy,
            sleep=fake_sleep,
        )
        response = await transport.post_json(
            f"{server.url}/decisions",
            headers={},
            payload={"ok": True},
            provider="test",
        )

    assert response.status == 200
    assert calls == 2
    assert sleeps == [0.5]


async def test_transport_refreshes_once_on_unauthorized() -> None:
    """ClassifierHttpTransport calls on_unauthorized at most once on HTTP 401 and retries with new headers."""
    observed_auth: list[str | None] = []
    refresh_calls = 0

    def handle(request: WireRequest) -> WireResponse:
        observed_auth.append(request.header("authorization"))
        if len(observed_auth) == 1:
            return WireResponse(status=401, chunks=(b'{"error":"expired"}',))
        return WireResponse(status=200, chunks=(b'{"ok":true}',))

    async def refresh() -> dict[str, str]:
        nonlocal refresh_calls
        refresh_calls += 1
        return {"Authorization": "Bearer test-token-placeholder-refreshed"}

    async with WireServer(handle) as server:
        transport = ClassifierHttpTransport(AsyncHttpClient(follow_redirects=False, trust_env=False))
        response = await transport.post_json(
            f"{server.url}/decisions",
            headers={"Authorization": "Bearer test-token-placeholder-stale"},
            payload={"q": 1},
            provider="gemini",
            on_unauthorized=refresh,
        )

    assert response.status == 200
    assert refresh_calls == 1
    assert observed_auth == [
        "Bearer test-token-placeholder-stale",
        "Bearer test-token-placeholder-refreshed",
    ]


async def test_transport_aclose_respects_client_ownership() -> None:
    """Aclose closes internally created clients and leaves caller-supplied clients open."""
    caller_client = AsyncHttpClient(follow_redirects=False)
    borrowed = ClassifierHttpTransport(caller_client)
    await borrowed.aclose()
    assert caller_client.closed is False
    caller_client.close()

    owned = ClassifierHttpTransport()
    owned_client = owned._ensure_client()
    assert isinstance(owned_client, AsyncHttpClient)
    assert owned_client.closed is False
    await owned.aclose()
    assert owned_client.closed is True


@pytest.mark.parametrize(
    "error_factory",
    [
        lambda: HttpPoolTimeoutError("pool full"),
        lambda: HttpAddressDeniedError("private address"),
    ],
)
async def test_transport_fails_immediately_on_pool_or_address_errors(error_factory: Any) -> None:
    """ClassifierHttpTransport raises ClassifierError without sleeping on pool or address denial."""
    sleeps: list[float] = []

    async def request(
        _method: str,
        _url: str,
        _headers: list[tuple[str, str]],
        _body: bytes,
    ) -> HttpResponse:
        raise error_factory()

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    transport = ClassifierHttpTransport(
        StubRequester(request),
        retry_policy=RetryPolicy(max_attempts=3),
        sleep=fake_sleep,
    )
    with pytest.raises(ClassifierError):
        await transport.post_json("https://example.invalid/decisions", headers={}, payload={}, provider="test")

    assert sleeps == []


async def test_transport_retries_connect_errors_before_raising_classifier_error() -> None:
    """ClassifierHttpTransport retries transient HttpConnectError up to max_attempts then raises ClassifierError."""
    attempts = 0
    sleeps: list[float] = []

    async def request(
        _method: str,
        _url: str,
        _headers: list[tuple[str, str]],
        _body: bytes,
    ) -> HttpResponse:
        nonlocal attempts
        attempts += 1
        raise HttpConnectError("reset")

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    transport = ClassifierHttpTransport(
        StubRequester(request),
        retry_policy=RetryPolicy(max_attempts=3, base_delay_seconds=0.05, jitter_ratio=0.0),
        sleep=fake_sleep,
    )
    with pytest.raises(ClassifierError):
        await transport.post_json("https://example.invalid/decisions", headers={}, payload={}, provider="test")

    assert attempts == 3
    assert sleeps == [0.05, 0.1]


@pytest.mark.parametrize("wrap_fence", [False, True])
async def test_llm_classifier_parses_all_question_types_and_usage(wrap_fence: bool) -> None:
    """LLMClassifier parses Choice, Binary, and Score answers (including fenced JSON) and captures usage."""
    payload = encode_json_bytes(
        {
            "answers": {
                "route": {
                    "type": "choice",
                    "choice": "billing",
                    "probabilities": {"billing": 0.9, "support": 0.1},
                    "confidence": 0.9,
                },
                "urgent": {
                    "type": "binary",
                    "probability": 0.85,
                    "confidence": 0.8,
                },
                "severity": {
                    "type": "score",
                    "score": 2.0,
                    "probabilities": {"low": 0.1, "medium": 0.7, "high": 0.2},
                    "confidence": 0.75,
                },
            }
        }
    ).decode("utf-8")
    text = f"```json\n{payload}\n```" if wrap_fence else payload
    usage = GenAiUsage(input_tokens=12, output_tokens=8)
    model = DummyMockModel(
        [
            [
                ModelDelta(event_type="thought", text="ignoring reasoning"),
                ModelDelta(event_type="delta", text=text),
                ModelDelta(event_type="usage", usage=usage, response_model="mock-llm-1"),
            ]
        ]
    )
    classifier = LLMClassifier(model, system_instruction="Be strict.")
    assert isinstance(classifier, Classifier)

    questions: dict[str, Question] = {
        "route": Choice(instructions="Pick department", choices=("billing", "support")),
        "urgent": Binary(instructions="Is this urgent?", true_description="Needs immediate action"),
        "severity": Score(instructions="Rate severity", levels=("low", "medium", "high")),
    }
    inputs: list[str | ClassifierInputPart | dict[str, Any]] = [
        "Customer invoice failed",
        ClassifierInputPart(kind="text", text="Account suspended"),
        ClassifierInputPart(kind="bytes", data=b"raw", mime_type="text/plain"),
        ClassifierInputPart(kind="uri", uri="gs://bucket/trace.txt", mime_type="text/plain"),
        {"ticket_id": 42},
    ]
    async with classifier:
        response = await classifier.classify(input=inputs, questions=questions)

    assert response.model == "mock-llm-1"
    assert response.usage == usage
    assert response.answers["route"] == ChoiceAnswer(
        choice="billing",
        probabilities={"billing": 0.9, "support": 0.1},
        confidence=0.9,
    )
    binary_answer = response.answers["urgent"]
    assert isinstance(binary_answer, BinaryAnswer)
    assert binary_answer.probability == 0.85
    assert binary_answer.value is True
    assert response.answers["severity"] == ScoreAnswer(
        score=2.0,
        probabilities={"low": 0.1, "medium": 0.7, "high": 0.2},
        confidence=0.75,
        legend=("low", "medium", "high"),
    )


@pytest.mark.parametrize(
    ("raw_output", "expected_code"),
    [
        ("", "empty_response"),
        ("not-json-at-all", "invalid_json"),
        ('["not", "an", "object"]', "invalid_response"),
        ('{"result": {}}', "missing_answers"),
        ('{"answers": {"c": {"type": "refusal", "reason": "policy", "code": "safety"}}}', "safety"),
        ('{"answers": {"c": {"type": "choice", "choice": "unknown"}}}', "invalid_choice"),
        (
            '{"answers": {"c": {"type": "choice", "choice": "allow", "probabilities": {"allow": 1.5}}}}',
            "invalid_probabilities",
        ),
        ('{"answers": {"b": {"type": "binary", "probability": 1.2}}}', "invalid_probability"),
        ('{"answers": {"s": {"type": "score", "score": "bad"}}}', "invalid_score"),
        ('{"answers": {}}', "missing_answer"),
    ],
)
async def test_llm_classifier_maps_failures_and_refusals_to_refusal_answer(
    raw_output: str,
    expected_code: str,
) -> None:
    """LLMClassifier maps empty responses, bad JSON, refusals, and invalid fields to RefusalAnswer."""
    model = DummyMockModel([ModelDelta(event_type="delta", text=raw_output)])
    classifier = LLMClassifier(model)
    target_key: Literal["c", "b", "s"]
    if '"b"' in raw_output:
        target_key = "b"
    elif '"s"' in raw_output:
        target_key = "s"
    else:
        target_key = "c"
    questions: dict[str, Question] = {
        "c": Choice(instructions="Pick", choices=("allow", "block")),
        "b": Binary(instructions="Check"),
        "s": Score(instructions="Score", levels=("low", "high")),
    }

    response = await classifier.classify(input="check", questions=questions)
    answer = response.answers[target_key]
    assert isinstance(answer, RefusalAnswer)
    assert answer.code == expected_code
    _ = cast("ClassifierError | None", None)


@pytest.mark.parametrize("finish_reason", ["MAX_TOKENS", "max_tokens", "length"])
@pytest.mark.parametrize("raw_output", ['{"label": "bu', ""])
async def test_llm_classifier_raises_truncation_error_on_token_limit(
    finish_reason: str,
    raw_output: str,
) -> None:
    """LLMClassifier raises ClassifierTruncationError when truncated output is empty or invalid JSON."""
    usage = GenAiUsage(input_tokens=50, output_tokens=100, thought_tokens=100)
    deltas = [
        ModelDelta(event_type="delta", text=raw_output),
        ModelDelta(
            event_type="usage",
            usage=usage,
            response_model="mock-llm-trunc",
            finish_reason=finish_reason,
        ),
    ]
    classifier = LLMClassifier(DummyMockModel([deltas]))
    questions: dict[str, Question] = {
        "c": Choice(instructions="Pick", choices=("billing", "support")),
    }

    with pytest.raises(ClassifierTruncationError) as exc_info:
        await classifier.classify(input="check", questions=questions)

    exc = exc_info.value
    assert isinstance(exc, ClassifierError)
    assert exc.code == "max_tokens"
    assert exc.finish_reason == finish_reason
    assert exc.thought_tokens == 100
    assert exc.usage == usage
    assert exc.raw_text == raw_output
    assert exc.model == "mock-llm-trunc"


@pytest.mark.parametrize(
    ("raw_output", "expected_code"),
    [
        ("not-json-at-all", "invalid_json"),
        ("", "empty_response"),
    ],
)
async def test_llm_classifier_preserves_refusal_with_stop_finish_reason(
    raw_output: str,
    expected_code: str,
) -> None:
    """LLMClassifier keeps RefusalAnswer for non-truncated failures and records thought_tokens and finish_reason."""
    usage = GenAiUsage(input_tokens=20, output_tokens=5, thought_tokens=12)
    deltas = [
        ModelDelta(event_type="delta", text=raw_output),
        ModelDelta(event_type="usage", usage=usage, response_model="mock-llm-stop", finish_reason="STOP"),
    ]
    classifier = LLMClassifier(DummyMockModel([deltas]))
    questions: dict[str, Question] = {
        "c": Choice(instructions="Pick", choices=("allow", "block")),
    }

    response = await classifier.classify(input="check", questions=questions)
    answer = response.answers["c"]
    assert isinstance(answer, RefusalAnswer)
    assert answer.code == expected_code
    assert response.thought_tokens == 12
    assert response.finish_reason == "STOP"


async def test_llm_classifier_returns_valid_json_even_with_max_tokens_finish_reason() -> None:
    """LLMClassifier returns a valid ClassifierResponse when JSON parses cleanly despite MAX_TOKENS."""
    payload = encode_json_bytes(
        {
            "answers": {
                "route": {
                    "type": "choice",
                    "choice": "billing",
                    "probabilities": {"billing": 0.95, "support": 0.05},
                    "confidence": 0.95,
                }
            }
        }
    ).decode("utf-8")
    usage = GenAiUsage(input_tokens=30, output_tokens=40, thought_tokens=15)
    deltas = [
        ModelDelta(event_type="delta", text=payload),
        ModelDelta(event_type="usage", usage=usage, response_model="mock-llm-valid", finish_reason="MAX_TOKENS"),
    ]
    classifier = LLMClassifier(DummyMockModel([deltas]))
    questions: dict[str, Question] = {
        "route": Choice(instructions="Pick department", choices=("billing", "support")),
    }

    response = await classifier.classify(input="invoice failed", questions=questions)
    assert response.thought_tokens == 15
    assert response.finish_reason == "MAX_TOKENS"
    assert response.answers["route"] == ChoiceAnswer(
        choice="billing",
        probabilities={"billing": 0.95, "support": 0.05},
        confidence=0.95,
    )
