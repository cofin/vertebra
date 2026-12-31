"""Unit tests for vertebra.agent.gcp auth, Model Armor, Grounding, and BigQuery analytics."""

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Literal, cast

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import GcpIdTokenSnapshot, GcpTokenSnapshot
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.guards import PermissionDeniedError
from vertebra.agent.core.schema import ToolCall, ToolResult
from vertebra.agent.gcp import (
    BigQueryAgentAnalytics,
    BigQueryAnalyticsRecord,
    GCPAgentIdentityAuthProvider,
    GCPHookError,
    GroundingCitation,
    GroundingHook,
    GroundingResult,
    ModelArmorHook,
    ModelArmorVerdict,
)
from vertebra.agent.gcp._transport import GcpJsonTransport
from vertebra.agent.hooks import HookContext, ModelCallResponse, RuntimeHook
from vertebra.agent.runtime import AgentStreamFrame, TurnRequest, TurnResponse
from vertebra.agent.telemetry import AgentAuditEvent
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _FakeOAuthTokenCache:
    """In-memory OAuth token cache test double tracking force_refresh and invalidations."""

    def __init__(self, *, quota_project_id: str | None = None) -> None:
        self.quota_project_id = quota_project_id
        self.generation = 1
        self.force_refreshes: list[bool] = []
        self.invalidated: list[int] = []

    async def get_token(self, *, force_refresh: bool = False) -> GcpTokenSnapshot:
        self.force_refreshes.append(force_refresh)
        if force_refresh:
            self.generation += 1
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


class _FakeIdTokenCache:
    """In-memory OIDC ID token cache test double tracking audience and invalidations."""

    def __init__(self) -> None:
        self.generation = 1
        self.calls: list[tuple[str, bool]] = []
        self.invalidated: list[tuple[str, int]] = []

    async def get_token(self, audience: str, *, force_refresh: bool = False) -> GcpIdTokenSnapshot:
        self.calls.append((audience, force_refresh))
        if force_refresh:
            self.generation += 1
        return GcpIdTokenSnapshot(
            id_token=f"test-token-placeholder-id-{self.generation}",
            audience=audience,
            expires_at_unix_ms=2**62,
            generation=self.generation,
        )

    def invalidate(self, audience: str, generation: int) -> None:
        self.invalidated.append((audience, generation))
        if generation == self.generation:
            self.generation += 1


def _make_ctx(turn_id: str = "turn-1", *, streaming: bool = False) -> HookContext:
    return HookContext(
        turn_id=turn_id,
        session_id="sess-gcp-1",
        agent_name="primary",
        streaming=streaming,
    )


@pytest.mark.parametrize(
    ("target_url", "expect_allowed"),
    [
        ("https://modelarmor.googleapis.com/v1/projects/p/locations/global/templates/t:sanitizeUserPrompt", True),
        (
            "https://us-central1-discoveryengine.googleapis.com/v1/projects/p/locations/us/groundingConfigs/c:check",
            True,
        ),
        ("http://127.0.0.1:8080/v1/test", False),
        ("https://evil.example.com/v1/test", False),
        ("https://user:pass@modelarmor.googleapis.com/v1/test", False),
        ("https://modelarmor.googleapis.com:8443/v1/test", False),
    ],
)
async def test_gcp_auth_provider_oauth_id_token_and_host_guard(
    target_url: str,
    expect_allowed: bool,
) -> None:
    """Verify OAuth bearer, x-goog-user-project, audience ID tokens, header factory, and ambient host guard."""
    oauth_cache = _FakeOAuthTokenCache(quota_project_id="snap-quota")
    id_cache = _FakeIdTokenCache()

    explicit_provider = GCPAgentIdentityAuthProvider(
        token_cache=oauth_cache,
        id_token_cache=id_cache,
        quota_project_id="explicit-quota",
    )
    assert explicit_provider.uses_ambient_adc is False

    oauth_headers = await explicit_provider.get_headers(target_url=target_url)
    assert oauth_headers == {
        "Authorization": "Bearer test-token-placeholder-1",
        "x-goog-user-project": "explicit-quota",
    }

    fallback_quota_provider = GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache(quota_project_id="snap-qp"))
    assert await fallback_quota_provider.get_headers() == {
        "Authorization": "Bearer test-token-placeholder-1",
        "x-goog-user-project": "snap-qp",
    }

    id_headers = await explicit_provider.get_headers(
        audience="https://agent-svc.example.com",
        target_url="https://agent-svc.example.com/a2a",
    )
    assert id_headers == {
        "Authorization": "Bearer test-token-placeholder-id-1",
        "x-goog-user-project": "explicit-quota",
    }
    assert id_cache.calls == [("https://agent-svc.example.com", False)]

    with pytest.raises(ValueError, match="audience"):
        await explicit_provider.get_headers(
            audience="https://agent-svc.example.com",
            target_url="https://other-svc.example.com/a2a",
        )
    with pytest.raises(ValueError, match="audience"):
        await explicit_provider.get_headers(audience="   ")

    header_factory = explicit_provider.auth_header_provider(audience="https://agent-svc.example.com")
    assert await header_factory() == {
        "Authorization": "Bearer test-token-placeholder-id-1",
        "x-goog-user-project": "explicit-quota",
    }

    explicit_provider.invalidate(1)
    explicit_provider.invalidate(1, audience="https://agent-svc.example.com")
    assert oauth_cache.invalidated == [1]
    assert id_cache.invalidated == [("https://agent-svc.example.com", 1)]

    ambient_provider = GCPAgentIdentityAuthProvider()
    assert ambient_provider.uses_ambient_adc is True
    if not expect_allowed:
        with pytest.raises(ValueError, match="googleapis.com"):
            await ambient_provider.get_headers(target_url=target_url)
    else:
        ambient_injected_check = GCPAgentIdentityAuthProvider(
            token_cache=None,
            id_token_cache=id_cache,
        )
        assert ambient_injected_check.uses_ambient_adc is True
        with pytest.raises(ValueError, match="googleapis.com"):
            await ambient_injected_check.get_headers(target_url=None)


async def test_gcp_transport_rejects_redirects_and_refreshes_on_401() -> None:
    """Verify AsyncHttpClient(follow_redirects=True) raises ValueError and HTTP 401 retries once with refresh."""
    redirect_client = AsyncHttpClient(follow_redirects=True, trust_env=False)
    try:
        with pytest.raises(ValueError, match="follow_redirects=False"):
            ModelArmorHook(
                project="proj-1",
                location="global",
                template_id="tpl-1",
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
                http_client=redirect_client,
            )
    finally:
        redirect_client.close()

    with pytest.raises(ValueError, match="resource segment"):
        ModelArmorHook(project="proj/bad", location="global", template_id="tpl-1")

    token_cache = _FakeOAuthTokenCache()
    auth_provider = GCPAgentIdentityAuthProvider(token_cache=token_cache)
    seen_auth: list[str | None] = []

    def handle(request: WireRequest) -> WireResponse:
        seen_auth.append(request.header("authorization"))
        if len(seen_auth) == 1:
            return WireResponse(status=401, chunks=(b'{"error":{"message":"expired token"}}',))
        body = encode_json_bytes(
            {
                "sanitizationResult": {
                    "filterMatchState": "NO_MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                }
            }
        )
        return WireResponse(status=200, chunks=(body,))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            hook = ModelArmorHook(
                project="proj-1",
                location="us-central1",
                template_id="tpl-1",
                auth_provider=auth_provider,
                http_client=client,
                endpoint_base=server.url,
            )
            verdict = await hook.sanitize_user_prompt("hello")
            assert verdict == ModelArmorVerdict(
                allowed=True,
                filter_match_state="NO_MATCH_FOUND",
                matched_filters=(),
                invocation_state="SUCCESS",
            )

            ambient_hook = ModelArmorHook(
                project="proj-1",
                location="global",
                template_id="tpl-1",
                http_client=client,
                endpoint_base=server.url,
            )
            with pytest.raises(GCPHookError, match="googleapis.com"):
                await ambient_hook.sanitize_user_prompt("blocked ambient")
            await hook.aclose()
            assert not client.closed
    finally:
        client.close()

    assert seen_auth == ["Bearer test-token-placeholder-1", "Bearer test-token-placeholder-2"]
    assert token_cache.force_refreshes == [False, True]

    def handle_second_401(_request: WireRequest) -> WireResponse:
        return WireResponse(status=401, chunks=(b'{"error":{"message":"still unauthorized"}}',))

    client_err = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle_second_401) as server:
            hook_err = ModelArmorHook(
                project="proj-1",
                location="global",
                template_id="tpl-1",
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
                http_client=client_err,
                endpoint_base=server.url,
            )
            with pytest.raises(GCPHookError) as exc_info:
                await hook_err.sanitize_user_prompt("test")
            assert exc_info.value.status_code == 401
            assert exc_info.value.service == "modelarmor"
            assert "test-token-placeholder" not in str(exc_info.value)
            assert len(server.requests) == 2
    finally:
        client_err.close()


@pytest.mark.parametrize(
    ("request_field", "scenario", "fail_closed", "max_buffer_bytes", "expect_allowed"),
    [
        ("prompt", "clean", True, 1024, True),
        ("message", "clean", True, 1024, True),
        ("prompt", "prompt_block", True, 1024, False),
        ("message", "prompt_block", True, 1024, False),
        ("prompt", "output_block", True, 1024, False),
        ("prompt", "standalone_on_event", True, 1024, False),
        ("prompt", "buffer_overflow", True, 5, False),
        ("prompt", "transport_error_closed", True, 1024, False),
        ("prompt", "transport_error_open", False, 1024, True),
    ],
)
async def test_model_armor_hook_input_and_sse_output_buffering(
    request_field: Literal["prompt", "message"],
    scenario: str,
    fail_closed: bool,
    max_buffer_bytes: int,
    expect_allowed: bool,
) -> None:
    """Verify Model Armor prompt screening, single-pass output screening, overflow, and fail-closed errors."""
    api_calls: list[str] = []

    def handle(request: WireRequest) -> WireResponse:
        api_calls.append(request.target)
        if scenario.startswith("transport_error"):
            return WireResponse(status=503, chunks=(b'{"error":{"message":"backend down"}}',))
        if request.target.endswith(":sanitizeUserPrompt"):
            if scenario == "prompt_block":
                body = encode_json_bytes(
                    {
                        "sanitizationResult": {
                            "filterMatchState": "MATCH_FOUND",
                            "filterResults": {
                                "piAndJailbreak": {"piAndJailbreakFilterResult": {"matchState": "MATCH_FOUND"}},
                                "rai": {"raiFilterResult": {"matchState": "NO_MATCH_FOUND"}},
                            },
                            "invocationResult": "SUCCESS",
                        }
                    }
                )
                return WireResponse(status=200, chunks=(body,))
            body = encode_json_bytes(
                {
                    "sanitizationResult": {
                        "filterMatchState": "NO_MATCH_FOUND",
                        "filterResults": {"rai": {"matchState": "NO_MATCH_FOUND"}},
                        "invocationResult": "SUCCESS",
                    }
                }
            )
            return WireResponse(status=200, chunks=(body,))

        if scenario in ("output_block", "standalone_on_event"):
            body = encode_json_bytes(
                {
                    "sanitizationResult": {
                        "filterMatchState": "MATCH_FOUND",
                        "filterResults": {"sdp": {"sdpFilterResult": {"inspectResult": {"matchState": "MATCH_FOUND"}}}},
                        "invocationResult": "SUCCESS",
                    }
                }
            )
            return WireResponse(status=200, chunks=(body,))

        body = encode_json_bytes(
            {
                "sanitizationResult": {
                    "filterMatchState": "NO_MATCH_FOUND",
                    "invocationResult": "SUCCESS",
                }
            }
        )
        return WireResponse(status=200, chunks=(body,))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            hook = ModelArmorHook(
                project="proj-1",
                location="global",
                template_id="tpl-1",
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
                http_client=client,
                endpoint_base=server.url,
                fail_closed=fail_closed,
                refusal_text="Blocked by Model Armor",
                max_buffer_bytes=max_buffer_bytes,
            )
            assert isinstance(hook, RuntimeHook)

            turn_req = (
                TurnRequest(prompt="hello prompt")
                if request_field == "prompt"
                else TurnRequest(message="hello message")
            )
            ctx = _make_ctx(turn_id="turn-ma", streaming=True)

            if scenario == "prompt_block":
                with pytest.raises(PermissionDeniedError, match="Blocked by Model Armor"):
                    await hook.before_run(turn_req, ctx)
                assert ctx.state["model_armor_input_verdict"].matched_filters == ("piAndJailbreak",)
                return

            if scenario == "transport_error_closed":
                with pytest.raises(PermissionDeniedError, match="Blocked by Model Armor"):
                    await hook.before_run(turn_req, ctx)
                assert ctx.state["model_armor_input_verdict"].allowed is False
            else:
                assert await hook.before_run(turn_req, ctx) is None

            d1 = AgentStreamFrame(turn_id="turn-ma", event_type="delta", agent_name="primary", text="hello ")
            d2 = AgentStreamFrame(turn_id="turn-ma", event_type="delta", agent_name="primary", text="world")
            done = AgentStreamFrame(turn_id="turn-ma", event_type="done", agent_name="primary")

            assert await hook.on_event(d1, ctx) == ()
            assert await hook.on_event(d2, ctx) == ()

            if scenario == "standalone_on_event":
                emitted = await hook.on_event(done, ctx)
                assert isinstance(emitted, tuple)
                assert tuple(f.event_type for f in emitted) == ("screening_replaced", "done")
                assert emitted[0].text == "Blocked by Model Armor"
                assert len(api_calls) == 2
                return

            response = TurnResponse(
                turn_id="turn-ma",
                session_id="sess-gcp-1",
                agent_name="primary",
                text="hello world",
                messages=(
                    AgentMessage(role="user", content="hello"),
                    AgentMessage(role="assistant", content="hello world"),
                ),
            )
            screened = await hook.after_run(response, ctx)
            emitted = await hook.on_event(done, ctx)
            assert isinstance(emitted, tuple)

            if scenario == "buffer_overflow":
                assert len(api_calls) == 1
            else:
                assert len(api_calls) == 2

            if expect_allowed:
                assert screened is None
                assert tuple(f.event_type for f in emitted) == ("delta", "delta", "screening_flush", "done")
                assert emitted[0].text == "hello "
                assert emitted[1].text == "world"
            else:
                assert screened is not None
                assert screened.text == "Blocked by Model Armor"
                assert screened.messages[-1].text_content == "Blocked by Model Armor"
                assert tuple(f.event_type for f in emitted) == ("screening_replaced", "done")
                assert emitted[0].text == "Blocked by Model Armor"
    finally:
        client.close()


@pytest.mark.parametrize(
    ("support_score", "block_unsupported", "use_provider", "expected_text"),
    [
        (0.85, False, True, "Vertebra uses Rust."),
        (0.25, False, False, "Vertebra uses Rust."),
        (0.25, True, True, "Not enough grounding evidence."),
    ],
)
async def test_grounding_hook_attaches_citations_and_optional_block(
    support_score: float,
    block_unsupported: bool,
    use_provider: bool,
    expected_text: str,
) -> None:
    """Verify Discovery Engine CheckGrounding attaches GroundingResult metadata and blocks only when configured."""
    seen_targets: list[str] = []

    def handle(request: WireRequest) -> WireResponse:
        seen_targets.append(request.target)
        payload = decode_json(request.body)
        assert payload["answerCandidate"] == "Vertebra uses Rust."
        assert payload["facts"] == [{"factText": "Vertebra runs on a Rust runtime."}]
        assert payload["groundingSpec"] == {"citationThreshold": 0.5}
        body = encode_json_bytes(
            {
                "supportScore": support_score,
                "claims": [
                    {
                        "claimText": "Vertebra uses Rust.",
                        "startPos": 0,
                        "endPos": 19,
                        "citationIndices": [0],
                        "score": support_score,
                    }
                ],
            }
        )
        return WireResponse(status=200, chunks=(body,))

    async def provide_facts(_ctx: HookContext) -> Sequence[str]:
        return ("Vertebra runs on a Rust runtime.",)

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            hook = GroundingHook(
                project="proj-1",
                location="us",
                grounding_config="custom_cfg",
                facts_provider=provide_facts if use_provider else None,
                min_support_score=0.5,
                block_unsupported=block_unsupported,
                unsupported_text="Not enough grounding evidence.",
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
                http_client=client,
                endpoint_base=server.url,
            )
            assert isinstance(hook, RuntimeHook)

            empty_ctx = _make_ctx()
            model_resp = ModelCallResponse(
                text="Vertebra uses Rust.",
                provider_metadata={"trace": "keep-me"},
            )
            if not use_provider:
                assert await hook.after_model(model_resp, empty_ctx) is None

            ctx = _make_ctx()
            if not use_provider:
                ctx.state["grounding_facts"] = ["Vertebra runs on a Rust runtime."]
            updated = await hook.after_model(model_resp, ctx)
            assert updated is not None
            assert updated.text == expected_text
            assert updated.provider_metadata is not None
            assert updated.provider_metadata["trace"] == "keep-me"

            result = ctx.state["grounding_result"]
            assert isinstance(result, GroundingResult)
            assert result.support_score == support_score
            assert result.supported is (support_score >= 0.5)
            assert result.citations == (
                GroundingCitation(
                    claim_text="Vertebra uses Rust.",
                    start_pos=0,
                    end_pos=19,
                    fact_indices=(0,),
                    score=support_score,
                ),
            )
            assert updated.provider_metadata["grounding"]["support_score"] == support_score
            assert seen_targets[-1] == "/v1/projects/proj-1/locations/us/groundingConfigs/custom_cfg:check"
    finally:
        client.close()


@pytest.mark.parametrize("mode", ["http_insert_all", "insert_errors_preserve", "custom_writer"])
async def test_bigquery_analytics_batches_flushes_and_handles_insert_errors(mode: str) -> None:
    """Verify buffering, auto-flush at batch_size, insertAll payload, insertErrors rollback, writer, and aclose."""
    received_payloads: list[dict[str, Any]] = []
    writer_batches: list[tuple[BigQueryAnalyticsRecord, ...]] = []

    def handle(request: WireRequest) -> WireResponse:
        assert request.target == "/bigquery/v2/projects/proj-1/datasets/ds_1/tables/events/insertAll"
        payload = cast("dict[str, Any]", decode_json(request.body))
        received_payloads.append(payload)
        if mode == "insert_errors_preserve" and len(received_payloads) == 1:
            return WireResponse(
                status=200,
                chunks=(encode_json_bytes({"insertErrors": [{"index": 0, "errors": [{"reason": "invalid"}]}]}),),
            )
        return WireResponse(status=200, chunks=(encode_json_bytes({}),))

    async def custom_writer(rows: Sequence[BigQueryAnalyticsRecord]) -> None:
        writer_batches.append(tuple(rows))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle) as server:
            analytics = BigQueryAgentAnalytics(
                project="proj-1",
                dataset="ds_1",
                table="events",
                batch_size=2,
                max_buffer_size=10,
                writer=custom_writer if mode == "custom_writer" else None,
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
                http_client=client,
                endpoint_base=server.url,
            )
            assert isinstance(analytics, RuntimeHook)

            ctx = _make_ctx(turn_id="turn-bq-1")
            analytics.record(
                AgentAuditEvent(
                    event_type="gen_ai.agent.turn",
                    trace_id="trace-1",
                    span_id="span-1",
                    duration_ns=2_500_000,
                    status="ok",
                    attributes={"agent.turn_id": "turn-bq-1", "agent.session_id": "sess-gcp-1"},
                )
            )
            assert analytics.pending_count == 1

            tool_call = ToolCall(id="call-1", name="search_docs", arguments={"q": "vertebra"})
            tool_result = ToolResult(call_id="call-1", name="search_docs", output={"hits": 2})

            if mode == "insert_errors_preserve":
                await analytics.after_tool(tool_call, tool_result, ctx)
                assert analytics.pending_count == 1
                flushed = await analytics.flush()
                assert flushed == 1
                assert analytics.pending_count == 0
                await analytics.aclose()
                return

            await analytics.after_tool(tool_call, tool_result, ctx)
            assert analytics.pending_count == 0

            await analytics.after_run(
                TurnResponse(
                    turn_id="turn-bq-2",
                    session_id="sess-gcp-1",
                    agent_name="primary",
                    text="done",
                    usage=GenAiUsage(input_tokens=12, output_tokens=8),
                ),
                ctx,
            )
            await analytics.on_tool_error(tool_call, RuntimeError("tool boom"), ctx)
            assert analytics.pending_count == 0
            await analytics.on_run_error(RuntimeError("run boom"), ctx)
            assert analytics.pending_count == 1
            await analytics.aclose()
            assert analytics.pending_count == 0

            if mode == "custom_writer":
                assert len(writer_batches) == 3
                assert len(writer_batches[0]) == 2
                assert writer_batches[0][0].event_type == "gen_ai.agent.turn"
                assert writer_batches[0][0].duration_ms == 2.5
                assert writer_batches[0][1].tool_name == "search_docs"
                assert writer_batches[1][0].input_tokens == 12
                assert writer_batches[1][0].output_tokens == 8
                assert writer_batches[1][1].event_type == "agent.tool.error"
                assert writer_batches[2][0].event_type == "agent.run.error"
                assert len(received_payloads) == 0
            else:
                assert len(received_payloads) == 3
                first_batch = received_payloads[0]
                assert first_batch["kind"] == "bigquery#tableDataInsertAllRequest"
                assert len(first_batch["rows"]) == 2
                assert first_batch["rows"][0]["json"]["turn_id"] == "turn-bq-1"
                assert first_batch["rows"][1]["json"]["tool_name"] == "search_docs"
                assert received_payloads[1]["rows"][0]["json"]["input_tokens"] == 12
                assert received_payloads[1]["rows"][1]["json"]["event_type"] == "agent.tool.error"
                assert received_payloads[2]["rows"][0]["json"]["event_type"] == "agent.run.error"
    finally:
        client.close()


@pytest.mark.parametrize(
    ("sanitization_result", "fail_closed", "expect_blocked"),
    [
        ({"filterMatchState": "NO_MATCH_FOUND", "invocationResult": "FAILURE"}, True, True),
        ({"filterMatchState": "NO_MATCH_FOUND", "invocationResult": "PARTIAL"}, True, True),
        ({"filterMatchState": "FILTER_MATCH_STATE_UNSPECIFIED", "invocationResult": "SUCCESS"}, True, True),
        ({"filterMatchState": "NO_MATCH_FOUND", "invocationResult": "FAILURE"}, False, False),
        ({"filterMatchState": "NO_MATCH_FOUND", "invocationResult": "SUCCESS"}, True, False),
    ],
)
async def test_model_armor_hook_invocation_result_fail_closed(
    sanitization_result: dict[str, Any],
    fail_closed: bool,
    expect_blocked: bool,
) -> None:
    """ModelArmorHook treats FAILURE, PARTIAL, or UNSPECIFIED states as non-allowed and respects fail_closed."""

    def handler(_req: WireRequest) -> WireResponse:
        return WireResponse(status=200, chunks=(encode_json_bytes({"sanitizationResult": sanitization_result}),))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handler) as server:
            hook = ModelArmorHook(
                project="proj-1",
                location="us-central1",
                template_id="tpl-1",
                fail_closed=fail_closed,
                endpoint_base=server.url,
                http_client=client,
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
            )
            req = TurnRequest(prompt="hello")
            ctx = _make_ctx()
            if expect_blocked:
                with pytest.raises((PermissionDeniedError, GCPHookError)):
                    await hook.before_run(req, ctx)
            else:
                result = await hook.before_run(req, ctx)
                assert result is None or result.prompt == "hello"
    finally:
        client.close()


async def test_grounding_hook_buffers_stream_and_clears_tool_calls_when_blocking() -> None:
    """GroundingHook(block_unsupported=True) buffers streaming deltas and clears tool_calls on block."""

    def handler(_req: WireRequest) -> WireResponse:
        return WireResponse(status=200, chunks=(encode_json_bytes({"supportScore": 0.1, "claims": []}),))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handler) as server:
            hook = GroundingHook(
                project="proj-1",
                block_unsupported=True,
                min_support_score=0.7,
                endpoint_base=server.url,
                http_client=client,
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
            )
            ctx = _make_ctx(turn_id="turn-ground-block")
            ctx.state["grounding_facts"] = ["Known ground truth."]
            frame = AgentStreamFrame(event_type="delta", turn_id="turn-ground-block", text="unsupported claim")
            assert await hook.on_event(frame, ctx) == ()

            response = ModelCallResponse(
                text="unsupported claim",
                tool_calls=(ToolCall(id="c1", name="dangerous", arguments={}),),
            )
            updated = await hook.after_model(response, ctx)
            assert updated is not None
            assert updated.text == hook.unsupported_text
            assert updated.tool_calls == ()
    finally:
        client.close()


async def test_bigquery_analytics_stable_insert_id_chunking_and_partial_retry() -> None:
    """BigQueryAgentAnalytics keeps stable insertIds on retry, chunks by batch_size, and restores only failed rows."""
    received_batches: list[list[dict[str, Any]]] = []
    call_count = 0

    def handler(req: WireRequest) -> WireResponse:
        nonlocal call_count
        call_count += 1
        payload = decode_json(req.body)
        received_batches.append(payload["rows"])
        if call_count == 1:
            return WireResponse(
                status=200,
                chunks=(encode_json_bytes({"insertErrors": [{"index": 1, "errors": [{"reason": "backendError"}]}]}),),
            )
        return WireResponse(status=200, chunks=(encode_json_bytes({}),))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handler) as server:
            analytics = BigQueryAgentAnalytics(
                project="proj-1",
                dataset="ds_1",
                table="events",
                batch_size=2,
                endpoint_base=server.url,
                http_client=client,
                auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()),
            )
            for idx in range(3):
                analytics.record(
                    AgentAuditEvent(
                        event_type=f"evt.{idx}",
                        trace_id=f"tr-{idx}",
                        span_id=f"sp-{idx}",
                        duration_ns=1_000_000,
                        status="ok",
                    )
                )

            with pytest.raises(GCPHookError):
                await analytics.flush()

            assert len(received_batches) == 1
            assert len(received_batches[0]) == 2
            failed_insert_id = received_batches[0][1]["insertId"]
            assert analytics.pending_count == 2

            flushed = await analytics.flush()
            assert flushed == 2
            assert analytics.pending_count == 0
            assert len(received_batches) == 2
            assert received_batches[1][0]["insertId"] == failed_insert_id
            assert received_batches[1][0]["json"]["event_type"] == "evt.1"
            assert received_batches[1][1]["json"]["event_type"] == "evt.2"
    finally:
        client.close()


async def test_gcp_json_transport_initializes_and_closes_client_thread_safely() -> None:
    """Concurrent _ensure_client calls return one shared AsyncHttpClient and aclose shuts it down once."""
    transport = GcpJsonTransport(auth_provider=GCPAgentIdentityAuthProvider(token_cache=_FakeOAuthTokenCache()))
    with ThreadPoolExecutor(max_workers=4) as executor:
        clients = list(executor.map(lambda _idx: transport._ensure_client(), range(16)))
    assert len({id(client) for client in clients}) == 1
    await transport.aclose()
    await transport.aclose()
    assert transport._client is None
