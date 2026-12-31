"""Unit tests for GoogleChatBotAdapter, Card v2 HITL builders, JWKS auth, and ADC replies."""

import asyncio
import time
from typing import Any, cast

import jwt as pyjwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from tests._support.http import DummyMockModel
from tests.unit._wire import StubRequester, WireRequest, WireResponse, WireServer
from vertebra.agent import Agent, AgentContext, AgentRuntime, ModelDelta, Tool
from vertebra.agent.bots import (
    BotActionButton,
    BotAdapter,
    BotError,
    BotResponse,
    BotRouter,
    build_request_input_response,
    encode_hitl_action_id,
    format_bot_owner_id,
    format_bot_session_id,
)
from vertebra.agent.bots.gchat import (
    GOOGLE_CHAT_ISSUER,
    GoogleChatBotAdapter,
    GoogleChatBotConfig,
    build_gchat_card_v2,
    build_gchat_message,
)
from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.sessions import MemorySessionStore
from vertebra.framework.security import JWKSConfig, JWKSVerifier
from vertebra.storage import GcpTokenSnapshot
from vertebra.utils.http_client import AsyncHttpClient, HttpResponse
from vertebra.utils.serializers import decode_json, encode_json_bytes

_AUDIENCE = "https://bot.example.test/agent/bots/gchat"
_KID = "gchat-test-kid-1"


def _make_rsa_pair() -> tuple[Any, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = decode_json(RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk.update(kid=_KID, alg="RS256", use="sig")
    return private_key, jwk


_PRIVATE_KEY, _PUBLIC_JWK = _make_rsa_pair()


def _sign_gchat_jwt(
    *,
    audience: str = _AUDIENCE,
    issuer: str = GOOGLE_CHAT_ISSUER,
    exp_delta: int = 300,
    include_sub: bool = False,
) -> str:
    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": issuer,
        "aud": audience,
        "iat": now - 10,
        "exp": now + exp_delta,
    }
    if include_sub:
        claims["sub"] = "chat@system.gserviceaccount.com"
    return pyjwt.encode(claims, _PRIVATE_KEY, algorithm="RS256", headers={"kid": _KID})


class _StubTokenCache:
    """Async GCP token cache double returning a fixed bearer token and optional quota project."""

    def __init__(self, *, access_token: str = "gchat-adc-token", quota_project_id: str | None = None) -> None:
        self._access_token = access_token
        self._quota_project_id = quota_project_id
        self.calls: int = 0

    async def get_token(self) -> GcpTokenSnapshot:
        self.calls += 1
        return GcpTokenSnapshot(
            access_token=self._access_token,
            expires_at_unix_ms=2**62,
            generation=1,
            quota_project_id=self._quota_project_id,
        )


class _StubWorkflowContext:
    """Minimal workflow context returned by ``_StubWorkflowEngine.resume``."""

    def __init__(self, workflow_name: str, output: Any) -> None:
        self.workflow_name = workflow_name
        self.status = "completed"
        self.last_output = output
        self.pending_interrupts: dict[str, Any] = {}
        self.completed_nodes: set[str] = {"request_approval"}
        self.node_errors: dict[str, str] = {}


class _StubWorkflowEngine:
    """Workflow engine double capturing ``resume`` arguments and caller identity."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, Any, AgentContext]] = []

    async def resume(
        self,
        run_id: str,
        interrupt_id: str,
        payload: Any,
        *,
        context: AgentContext,
    ) -> _StubWorkflowContext:
        self.calls.append((run_id, interrupt_id, payload, context))
        return _StubWorkflowContext("deploy_pipeline", f"Resumed {run_id}:{interrupt_id}")


def _jwks_handler(_request: WireRequest) -> WireResponse:
    return WireResponse(
        status=200,
        headers=(("content-type", "application/json"),),
        chunks=(encode_json_bytes({"keys": [_PUBLIC_JWK]}),),
    )


@pytest.mark.parametrize(
    ("kwargs", "error_match"),
    [
        pytest.param({"audience": "   "}, "audience", id="blank-audience"),
        pytest.param({"audience": _AUDIENCE, "webhook_path": "agent/bots/gchat"}, "webhook_path", id="bad-path"),
        pytest.param({"audience": _AUDIENCE, "request_timeout_s": 0.0}, "request_timeout_s", id="zero-timeout"),
        pytest.param({"audience": _AUDIENCE, "request_timeout_s": float("nan")}, "request_timeout_s", id="nan-timeout"),
        pytest.param({"audience": _AUDIENCE, "max_body_bytes": 0}, "max_body_bytes", id="zero-max-body"),
        pytest.param({"audience": _AUDIENCE, "max_body_bytes": True}, "max_body_bytes", id="bool-max-body"),
    ],
)
def test_google_chat_bot_config_rejects_invalid_fields(kwargs: dict[str, Any], error_match: str) -> None:
    """GoogleChatBotConfig validates audience, webhook path prefix, timeout, and payload limit."""
    with pytest.raises(ValueError, match=error_match):
        GoogleChatBotConfig(**kwargs)


@pytest.mark.parametrize(
    ("case", "header_name", "token_factory", "expected_ok", "expected_status"),
    [
        pytest.param(
            "valid-no-sub",
            "Authorization",
            lambda: f"Bearer {_sign_gchat_jwt(include_sub=False)}",
            True,
            200,
            id="valid-rs256-no-sub",
        ),
        pytest.param(
            "valid-lowercase-header",
            "authorization",
            lambda: f"Bearer {_sign_gchat_jwt(include_sub=False)}",
            True,
            200,
            id="valid-lowercase-auth-header",
        ),
        pytest.param(
            "wrong-audience",
            "Authorization",
            lambda: f"Bearer {_sign_gchat_jwt(audience='https://other.example.test')}",
            False,
            401,
            id="wrong-audience",
        ),
        pytest.param(
            "wrong-issuer",
            "Authorization",
            lambda: f"Bearer {_sign_gchat_jwt(issuer='evil@example.com')}",
            False,
            401,
            id="wrong-issuer",
        ),
        pytest.param(
            "expired-token",
            "Authorization",
            lambda: f"Bearer {_sign_gchat_jwt(exp_delta=-120)}",
            False,
            401,
            id="expired-token",
        ),
        pytest.param(
            "missing-header",
            None,
            lambda: None,
            False,
            401,
            id="missing-header",
        ),
        pytest.param(
            "non-bearer-header",
            "Authorization",
            lambda: "Basic dXNlcjpwYXNz",
            False,
            401,
            id="non-bearer-header",
        ),
    ],
)
async def test_google_chat_bearer_jwt_verification_via_wire_jwks(
    case: str,
    header_name: str | None,
    token_factory: Any,
    expected_ok: bool,
    expected_status: int,
) -> None:
    """Bearer JWT verification via loopback WireServer JWKS accepts valid tokens without sub and fails closed."""
    async with WireServer(_jwks_handler) as server:
        config = GoogleChatBotConfig(
            audience=_AUDIENCE,
            jwks_url=f"{server.url}/jwks",
            allow_loopback_http=True,
        )
        adapter = GoogleChatBotAdapter(config)
        runtime = AgentRuntime(model_provider=DummyMockModel([]), default_agent=Agent(name="Helper"))
        router = BotRouter(runtime)
        body = encode_json_bytes({"type": "ADDED_TO_SPACE"})
        header_value = token_factory()
        headers = {header_name: header_value} if header_name is not None and header_value is not None else {}

        try:
            verified = await adapter.verify_request(headers, body)
            response = await adapter.handle_webhook(headers, body, router)
        finally:
            await adapter.aclose()

        assert verified is expected_ok, case
        assert response.status_code == expected_status, case
        if expected_ok:
            assert decode_json(response.body) == {"text": config.welcome_message}


async def test_google_chat_inbound_added_message_app_command_and_ignored_events() -> None:
    """Inbound ADDED_TO_SPACE, MESSAGE, APP_COMMAND, and REMOVED_FROM_SPACE enforce owner and thread isolation."""
    async with WireServer(_jwks_handler) as server:
        config = GoogleChatBotConfig(
            audience=_AUDIENCE,
            jwks_url=f"{server.url}/jwks",
            allow_loopback_http=True,
            welcome_message="Welcome to Vertebra Chat!",
        )
        adapter = GoogleChatBotAdapter(config)
        session_store = MemorySessionStore()
        model = DummyMockModel(
            [
                ModelDelta(event_type="delta", text="Space reply"),
                ModelDelta(event_type="delta", text="Command reply"),
            ]
        )
        runtime = AgentRuntime(model_provider=model, default_agent=Agent(name="Helper"))
        router = BotRouter(runtime, session_store=session_store)
        headers = {"Authorization": f"Bearer {_sign_gchat_jwt()}"}

        try:
            added_resp = await adapter.handle_webhook(
                headers,
                encode_json_bytes({"type": "ADDED_TO_SPACE", "space": {"name": "spaces/AAA"}}),
                router,
            )
            assert added_resp.status_code == 200
            assert decode_json(added_resp.body) == {"text": "Welcome to Vertebra Chat!"}

            message_payload = {
                "type": "MESSAGE",
                "space": {"name": "spaces/AAA"},
                "user": {"name": "users/alice"},
                "message": {
                    "name": "spaces/AAA/messages/msg-1",
                    "text": "@Bot   summarize status  ",
                    "argumentText": "  summarize status  ",
                    "thread": {"name": "spaces/AAA/threads/thr-1"},
                },
            }
            msg_resp = await adapter.handle_webhook(headers, encode_json_bytes(message_payload), router)
            assert msg_resp.status_code == 200
            msg_json = decode_json(msg_resp.body)
            assert msg_json == {
                "text": "Space reply",
                "thread": {"name": "spaces/AAA/threads/thr-1"},
            }

            expected_owner = format_bot_owner_id("gchat", "spaces/AAA", "users/alice")
            expected_session = format_bot_session_id("spaces/AAA", "spaces/AAA/threads/thr-1")
            assert expected_session == "spaces/AAA:spaces/AAA/threads/thr-1"
            stored_history = await session_store.load(expected_owner, expected_session)
            assert stored_history is not None
            assert stored_history[0].content == "summarize status"

            cmd_payload = {
                "type": "APP_COMMAND",
                "space": {"name": "spaces/AAA"},
                "user": {"name": "users/alice"},
                "appCommandMetadata": {"appCommandId": 42},
                "message": {
                    "name": "spaces/AAA/messages/msg-2",
                    "text": "run audit",
                    "thread": {"name": "spaces/AAA/threads/thr-2"},
                },
            }
            cmd_resp = await adapter.handle_webhook(headers, encode_json_bytes(cmd_payload), router)
            assert cmd_resp.status_code == 200
            assert decode_json(cmd_resp.body) == {
                "text": "Command reply",
                "thread": {"name": "spaces/AAA/threads/thr-2"},
            }
            cmd_session = format_bot_session_id("spaces/AAA", "spaces/AAA/threads/thr-2")
            assert await session_store.load(expected_owner, cmd_session) is not None

            removed_resp = await adapter.handle_webhook(
                headers,
                encode_json_bytes({"type": "REMOVED_FROM_SPACE"}),
                router,
            )
            assert removed_resp.status_code == 200
            assert removed_resp.body == b"{}"

            bad_json_resp = await adapter.handle_webhook(headers, b"{invalid", router)
            assert bad_json_resp.status_code == 400
        finally:
            await adapter.aclose()


async def test_google_chat_webhook_enforces_max_body_bytes() -> None:
    """Webhook rejects payloads larger than max_body_bytes with HTTP 413."""
    config = GoogleChatBotConfig(audience=_AUDIENCE, max_body_bytes=32, allow_loopback_http=True)
    adapter = GoogleChatBotAdapter(
        config,
        verifier=JWKSVerifier(
            JWKSConfig(jwks_url="http://127.0.0.1:9999/jwks", allow_loopback_http=True, subject_required=False)
        ),
    )
    runtime = AgentRuntime(model_provider=DummyMockModel([]), default_agent=Agent(name="Helper"))
    router = BotRouter(runtime)

    try:
        resp = await adapter.handle_webhook({}, b"x" * 64, router)
        assert resp.status_code == 413
    finally:
        await adapter.aclose()


async def test_google_chat_card_clicked_confirmation_owner_isolation_and_reject() -> None:
    """CARD_CLICKED enforces canonical owner isolation on Approve/Reject confirmation tickets."""
    async with WireServer(_jwks_handler) as server:
        config = GoogleChatBotConfig(
            audience=_AUDIENCE,
            jwks_url=f"{server.url}/jwks",
            allow_loopback_http=True,
        )
        adapter = GoogleChatBotAdapter(config)
        gate = AsyncConfirmationGate()
        executed: list[str] = []

        async def deploy_prod() -> str:
            executed.append("deployed")
            return "Deployed v2"

        deploy_tool = Tool(
            name="deploy_prod",
            description="Deploy production service",
            fn=deploy_prod,
            requires_confirmation=True,
        )
        agent = Agent(name="OpsAgent", tools=(deploy_tool,))
        model = DummyMockModel(
            [
                [ModelDelta(event_type="tool_call", tool_name="deploy_prod", call_id="c1", arguments={})],
                [
                    ModelDelta(event_type="tool_call", tool_name="deploy_prod", call_id="c1", arguments={}),
                    ModelDelta(event_type="delta", text="Production deployed."),
                ],
                [ModelDelta(event_type="tool_call", tool_name="deploy_prod", call_id="c2", arguments={})],
            ]
        )
        session_store = MemorySessionStore()
        runtime = AgentRuntime(model_provider=model, default_agent=agent, confirmation_gate=gate)
        router = BotRouter(runtime, session_store=session_store)
        headers = {"Authorization": f"Bearer {_sign_gchat_jwt()}"}

        try:
            prompt_resp = await adapter.handle_webhook(
                headers,
                encode_json_bytes(
                    {
                        "type": "MESSAGE",
                        "space": {"name": "spaces/OPS"},
                        "user": {"name": "users/alice"},
                        "message": {
                            "name": "spaces/OPS/messages/m1",
                            "text": "deploy",
                            "thread": {"name": "spaces/OPS/threads/t1"},
                        },
                    }
                ),
                router,
            )
            assert prompt_resp.status_code == 200
            prompt_json = decode_json(prompt_resp.body)
            buttons = prompt_json["cardsV2"][0]["card"]["sections"][0]["widgets"][1]["buttonList"]["buttons"]
            approve_action = buttons[0]["onClick"]["action"]
            approve_fn = approve_action["function"]
            approve_val = approve_action["parameters"][0]["value"]

            spoofed_resp = await adapter.handle_webhook(
                headers,
                encode_json_bytes(
                    {
                        "type": "CARD_CLICKED",
                        "space": {"name": "spaces/OPS"},
                        "user": {"name": "users/mallory"},
                        "message": {"name": "spaces/OPS/messages/m1", "thread": {"name": "spaces/OPS/threads/t1"}},
                        "action": {
                            "actionMethodName": approve_fn,
                            "parameters": [{"key": "value", "value": approve_val}],
                        },
                    }
                ),
                router,
            )
            assert spoofed_resp.status_code == 200
            spoofed_json = decode_json(spoofed_resp.body)
            assert "Approval denied:" in spoofed_json["text"]
            assert spoofed_json["actionResponse"] == {"type": "NEW_MESSAGE"}
            assert executed == []

            approved_resp = await adapter.handle_webhook(
                headers,
                encode_json_bytes(
                    {
                        "type": "CARD_CLICKED",
                        "space": {"name": "spaces/OPS"},
                        "user": {"name": "users/alice"},
                        "message": {"name": "spaces/OPS/messages/m1", "thread": {"name": "spaces/OPS/threads/t1"}},
                        "action": {
                            "actionMethodName": approve_fn,
                            "parameters": [{"key": "value", "value": approve_val}],
                        },
                    }
                ),
                router,
            )
            assert approved_resp.status_code == 200
            approved_json = decode_json(approved_resp.body)
            assert approved_json["text"] == "Production deployed."
            assert approved_json["actionResponse"] == {"type": "UPDATE_MESSAGE"}
            assert executed == ["deployed"]

            second_prompt = await adapter.handle_webhook(
                headers,
                encode_json_bytes(
                    {
                        "type": "MESSAGE",
                        "space": {"name": "spaces/OPS"},
                        "user": {"name": "users/alice"},
                        "message": {
                            "name": "spaces/OPS/messages/m2",
                            "text": "deploy again",
                            "thread": {"name": "spaces/OPS/threads/t2"},
                        },
                    }
                ),
                router,
            )
            second_buttons = decode_json(second_prompt.body)["cardsV2"][0]["card"]["sections"][0]["widgets"][1][
                "buttonList"
            ]["buttons"]
            reject_action = second_buttons[1]["onClick"]["action"]
            reject_resp = await adapter.handle_webhook(
                headers,
                encode_json_bytes(
                    {
                        "type": "CARD_CLICKED",
                        "space": {"name": "spaces/OPS"},
                        "user": {"name": "users/alice"},
                        "message": {"name": "spaces/OPS/messages/m2", "thread": {"name": "spaces/OPS/threads/t2"}},
                        "action": {
                            "actionMethodName": reject_action["function"],
                            "parameters": [
                                {"key": "value", "value": reject_action["parameters"][0]["value"]},
                                {"key": "reason", "value": "Not during freeze"},
                            ],
                        },
                    }
                ),
                router,
            )
            assert reject_resp.status_code == 200
            reject_json = decode_json(reject_resp.body)
            assert reject_json["text"] == "Action rejected: Not during freeze"
            assert reject_json["actionResponse"] == {"type": "UPDATE_MESSAGE"}
        finally:
            await adapter.aclose()


async def test_google_chat_card_clicked_resumes_workflow_with_form_inputs() -> None:
    """CARD_CLICKED extracts scalar and list common.formInputs and resumes workflows via BotRouter."""
    async with WireServer(_jwks_handler) as server:
        config = GoogleChatBotConfig(
            audience=_AUDIENCE,
            jwks_url=f"{server.url}/jwks",
            allow_loopback_http=True,
        )
        adapter = GoogleChatBotAdapter(config)
        wf_engine = _StubWorkflowEngine()
        runtime = AgentRuntime(model_provider=DummyMockModel([]), default_agent=Agent(name="Helper"))
        router = BotRouter(runtime, workflow_engine=wf_engine)
        headers = {"Authorization": f"Bearer {_sign_gchat_jwt()}"}
        resume_action_id = encode_hitl_action_id("workflow_resume", "run-99", "int-1")

        event_payload = {
            "type": "CARD_CLICKED",
            "space": {"name": "spaces/WF"},
            "user": {"name": "users/bob"},
            "message": {"name": "spaces/WF/messages/m9", "thread": {"name": "spaces/WF/threads/t9"}},
            "action": {
                "actionMethodName": resume_action_id,
                "parameters": [{"key": "value", "value": "submit"}],
            },
            "common": {
                "formInputs": {
                    "environment": {"stringInputs": {"value": ["prod"]}},
                    "regions": {"stringInputs": {"value": ["us-central1", "europe-west1"]}},
                }
            },
        }
        try:
            resp = await adapter.handle_webhook(headers, encode_json_bytes(event_payload), router)
        finally:
            await adapter.aclose()

        assert resp.status_code == 200
        body = decode_json(resp.body)
        assert body["text"] == "Resumed run-99:int-1"
        assert body["actionResponse"] == {"type": "UPDATE_MESSAGE"}
        assert len(wf_engine.calls) == 1
        run_id, interrupt_id, payload, context = wf_engine.calls[0]
        assert (run_id, interrupt_id) == ("run-99", "int-1")
        assert payload == {"environment": "prod", "regions": ["us-central1", "europe-west1"]}
        assert context.identity.owner_key() == format_bot_owner_id("gchat", "spaces/WF", "users/bob")


@pytest.mark.parametrize(
    ("response_factory", "expected_input_names", "expected_functions"),
    [
        pytest.param(
            lambda: BotResponse(
                text="Approve database migration?",
                confirmation_token="tok-1",
                actions=(
                    BotActionButton(
                        action_id=encode_hitl_action_id("confirmation_approve", "tok-1"),
                        label="Approve",
                        value="tok-1",
                        style="primary",
                        kind="confirmation_approve",
                    ),
                    BotActionButton(
                        action_id=encode_hitl_action_id("confirmation_reject", "tok-1"),
                        label="Reject",
                        value="tok-1",
                        style="danger",
                        kind="confirmation_reject",
                    ),
                ),
            ),
            [],
            ["vtb:confirm:approve:tok-1", "vtb:confirm:reject:tok-1"],
            id="confirmation-buttons",
        ),
        pytest.param(
            lambda: build_request_input_response(
                "run-7",
                {
                    "interrupt_id": "ask-1",
                    "message": "Provide deployment parameters",
                    "response_schema": {
                        "type": "object",
                        "properties": {
                            "target_env": {"type": "string", "title": "Target Environment"},
                            "replicas": {"type": "integer", "default": 2},
                            "nested": {"type": "object", "properties": {"a": {"type": "string"}}},
                        },
                    },
                },
                thread_id="spaces/A/threads/1",
            ),
            ["target_env", "replicas"],
            ["vtb:workflow:resume:run-7:ask-1"],
            id="request-input-schema",
        ),
    ],
)
def test_build_gchat_card_v2_and_message_widgets(
    response_factory: Any,
    expected_input_names: list[str],
    expected_functions: list[str],
) -> None:
    """Card v2 renders textParagraph, scalar textInput fields before buttonList, and action functions."""
    bot_response = response_factory()
    card = build_gchat_card_v2(bot_response)
    widgets = card["card"]["sections"][0]["widgets"]

    assert widgets[0] == {"textParagraph": {"text": bot_response.text}}
    input_widgets = [w for w in widgets if "textInput" in w]
    assert [w["textInput"]["name"] for w in input_widgets] == expected_input_names
    assert "buttonList" in widgets[-1]
    buttons = widgets[-1]["buttonList"]["buttons"]
    assert [b["onClick"]["action"]["function"] for b in buttons] == expected_functions

    msg = build_gchat_message(bot_response)
    assert msg["text"] == bot_response.text
    assert msg["cardsV2"] == [card]
    if bot_response.thread_id:
        assert msg["thread"] == {"name": bot_response.thread_id}


async def test_google_chat_send_response_ambient_adc_host_guard_and_wire_delivery() -> None:
    """Ambient ADC refuses non-googleapis URLs before HTTP calls, while injected cache sends Bearer and quota headers."""
    stub_requester = StubRequester(lambda *_args: HttpResponse(200, content=b"{}"))
    evil_adapter = GoogleChatBotAdapter(
        GoogleChatBotConfig(audience=_AUDIENCE, api_base_url="https://evil.example/v1"),
        client=stub_requester,
    )
    with pytest.raises(BotError, match="non-googleapis"):
        await evil_adapter.send_response("spaces/AAA", BotResponse(text="secret"))
    assert stub_requester.calls == []
    await evil_adapter.aclose()

    captured: list[WireRequest] = []

    def handle_post(request: WireRequest) -> WireResponse:
        captured.append(request)
        if request.target.startswith("/v1/spaces/ERR"):
            return WireResponse(status=403, chunks=(b'{"error":"forbidden"}',))
        return WireResponse(
            status=200,
            headers=(("content-type", "application/json"),),
            chunks=(encode_json_bytes({"name": "spaces/AAA/messages/sent-1"}),),
        )

    async with WireServer(handle_post) as server:
        http_client = AsyncHttpClient(follow_redirects=False, trust_env=False)
        token_cache = _StubTokenCache(access_token="injected-token-xyz", quota_project_id="billing-proj-9")
        adapter = GoogleChatBotAdapter(
            GoogleChatBotConfig(audience=_AUDIENCE, api_base_url=f"{server.url}/v1"),
            client=http_client,
            token_cache=token_cache,
        )
        try:
            result = await adapter.send_response(
                "AAA",
                BotResponse(text="Hello space"),
                thread_id="spaces/AAA/threads/t1",
            )
            assert result == {"name": "spaces/AAA/messages/sent-1"}
            assert len(captured) == 1
            req = captured[0]
            assert req.method == "POST"
            assert req.target == "/v1/spaces/AAA/messages?messageReplyOption=REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD"
            assert req.header("authorization") == "Bearer injected-token-xyz"
            assert req.header("x-goog-user-project") == "billing-proj-9"
            assert decode_json(req.body) == {
                "text": "Hello space",
                "thread": {"name": "spaces/AAA/threads/t1"},
            }

            with pytest.raises(BotError) as err_info:
                await adapter.send_response("spaces/ERR", BotResponse(text="fail"))
            assert err_info.value.status_code == 403
            assert err_info.value.platform == "gchat"
        finally:
            await adapter.aclose()
            assert not http_client.closed
            http_client.close()


async def test_google_chat_dev_loop_redirect_guard_and_owned_aclose() -> None:
    """Adapter enforces BotAdapter protocol, rejects redirect clients and run_dev_loop, and closes only owned resources."""
    with pytest.raises(ValueError, match="follow_redirects=False"):
        GoogleChatBotAdapter(
            GoogleChatBotConfig(audience=_AUDIENCE),
            client=AsyncHttpClient(follow_redirects=True),
        )

    owned_adapter = GoogleChatBotAdapter(GoogleChatBotConfig(audience=_AUDIENCE))
    assert isinstance(owned_adapter, BotAdapter)
    assert owned_adapter.platform == "gchat"
    assert owned_adapter.webhook_path == "/agent/bots/gchat"
    assert owned_adapter.auth_mode == "jwks-bearer"
    assert owned_adapter.dev_loop_supported is False

    runtime = AgentRuntime(model_provider=DummyMockModel([]), default_agent=Agent(name="Helper"))
    router = BotRouter(runtime)
    with pytest.raises(NotImplementedError):
        await owned_adapter.run_dev_loop(router, stop_event=asyncio.Event())

    verifier_instance = owned_adapter._get_verifier()
    client_instance = owned_adapter._get_client()
    assert isinstance(client_instance, AsyncHttpClient)
    was_closed = client_instance.closed
    assert not was_closed
    await owned_adapter.aclose()
    is_closed = client_instance.closed
    assert is_closed
    assert owned_adapter._verifier is None
    assert owned_adapter._client is None
    assert verifier_instance is not None

    injected_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="http://127.0.0.1:9999/jwks", allow_loopback_http=True, subject_required=False)
    )
    injected_client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    borrowed_adapter = GoogleChatBotAdapter(
        GoogleChatBotConfig(audience=_AUDIENCE),
        verifier=injected_verifier,
        client=injected_client,
        token_cache=_StubTokenCache(),
    )
    await borrowed_adapter.aclose()
    assert not injected_client.closed
    injected_client.close()
    await injected_verifier.aclose()


@pytest.mark.parametrize(
    "bad_space",
    [
        "spaces/foo/../bar",
        "spaces/foo?alt=json",
        "spaces/foo#frag",
        "spaces/foo%2fbar",
        "spaces/foo/extra",
        "notspaces/abc",
        "spaces/",
    ],
)
async def test_gchat_send_response_rejects_traversal_and_invalid_space_ids(bad_space: str) -> None:
    """GoogleChatBotAdapter.send_response strictly validates space paths against URL traversal."""
    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    adapter = GoogleChatBotAdapter(
        GoogleChatBotConfig(audience=_AUDIENCE),
        client=client,
        token_cache=_StubTokenCache(),
    )
    try:
        with pytest.raises(ValueError, match="space"):
            await adapter.send_response(bad_space, BotResponse(text="hi"))
    finally:
        await adapter.aclose()
        client.close()


async def test_gchat_aclose_closes_owned_client_when_verifier_aclose_raises() -> None:
    """GoogleChatBotAdapter.aclose still closes its owned HTTP client if verifier.aclose() fails."""
    adapter = GoogleChatBotAdapter(
        GoogleChatBotConfig(audience=_AUDIENCE),
        token_cache=_StubTokenCache(),
    )

    class _FailingVerifier:
        async def aclose(self) -> None:
            raise RuntimeError("verifier close failed")

    class _TrackingClient:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    owned_client = _TrackingClient()
    adapter._verifier = cast("Any", _FailingVerifier())
    adapter._owns_verifier = True
    adapter._client = cast("Any", owned_client)
    adapter._owns_client = True

    with pytest.raises(RuntimeError, match="verifier close failed"):
        await adapter.aclose()
    assert owned_client.closed is True


@pytest.mark.parametrize("dedup_mode", ["jti", "event_id", "message_name"])
async def test_gchat_webhook_deduplicates_replayed_jti_event_and_message(dedup_mode: str) -> None:
    """GoogleChatBotAdapter deduplicates replayed JWT jti, eventId, and MESSAGE names."""
    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": GOOGLE_CHAT_ISSUER,
        "aud": _AUDIENCE,
        "iat": now - 10,
        "exp": now + 300,
    }
    if dedup_mode == "jti":
        claims["jti"] = "gchat-jti-replay-1"
    token = pyjwt.encode(claims, _PRIVATE_KEY, algorithm="RS256", headers={"kid": _KID})
    headers = {"Authorization": f"Bearer {token}"}

    payload: dict[str, Any] = {
        "type": "MESSAGE",
        "space": {"name": "spaces/DEDUP"},
        "user": {"name": "users/alice"},
        "message": {"text": "hello", "thread": {"name": "spaces/DEDUP/threads/t1"}},
    }
    if dedup_mode == "event_id":
        payload["eventId"] = "evt-replay-1"
    elif dedup_mode == "message_name":
        payload["message"]["name"] = "spaces/DEDUP/messages/m-replay-1"

    calls = 0

    class _CountingRouter:
        async def handle_message(self, *_args: Any, **_kwargs: Any) -> BotResponse:
            nonlocal calls
            calls += 1
            return BotResponse(text="handled")

    async with WireServer(_jwks_handler) as server:
        adapter = GoogleChatBotAdapter(
            GoogleChatBotConfig(audience=_AUDIENCE, jwks_url=f"{server.url}/jwks", allow_loopback_http=True)
        )
        body = encode_json_bytes(payload)
        router: Any = _CountingRouter()
        try:
            first = await adapter.handle_webhook(headers, body, router)
            second = await adapter.handle_webhook(headers, body, router)
        finally:
            await adapter.aclose()

    assert first.status_code == 200
    assert decode_json(first.body)["text"] == "handled"
    assert second.status_code == 200
    assert decode_json(second.body) == {"ok": True, "duplicate": True}
    assert calls == 1


async def test_gchat_replay_dedup_preserves_insertion_timestamp_order_on_duplicate() -> None:
    """Duplicate replay hits keep _seen_events sorted by insertion time so expired entries prune before live ones."""
    now_box = [1000.0]
    adapter = GoogleChatBotAdapter(
        GoogleChatBotConfig(audience=_AUDIENCE, allow_loopback_http=True),
        clock=lambda: now_box[0],
        token_cache=_StubTokenCache(),
    )
    try:
        assert adapter._record_event_ids(("jti:old",)) is False
        now_box[0] = 2000.0
        assert adapter._record_event_ids(("jti:fresh",)) is False
        now_box[0] = 2500.0
        assert adapter._record_event_ids(("jti:old",)) is True
        assert list(adapter._seen_events.keys()) == ["jti:old", "jti:fresh"]

        now_box[0] = 4700.0
        assert adapter._record_event_ids(("jti:new",)) is False
        assert "jti:old" not in adapter._seen_events
        assert adapter._record_event_ids(("jti:fresh",)) is True
    finally:
        await adapter.aclose()


@pytest.mark.parametrize(
    ("lifetime_seconds", "expected_status"),
    [
        pytest.param(3600, 200, id="standard-1h-oidc-token"),
        pytest.param(3601, 401, id="exceeds-replay-dedup-ttl"),
        pytest.param(7200, 401, id="long-lived-token-rejected"),
    ],
)
async def test_gchat_verifier_enforces_jwt_max_lifetime_matching_replay_ttl(
    lifetime_seconds: int,
    expected_status: int,
) -> None:
    """GoogleChatBotAdapter verifier accepts standard 3600s OIDC tokens and rejects lifetimes exceeding dedup TTL."""
    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": GOOGLE_CHAT_ISSUER,
        "aud": _AUDIENCE,
        "iat": now - 10,
        "exp": (now - 10) + lifetime_seconds,
    }
    token = pyjwt.encode(claims, _PRIVATE_KEY, algorithm="RS256", headers={"kid": _KID})
    headers = {"Authorization": f"Bearer {token}"}
    body = encode_json_bytes({"type": "ADDED_TO_SPACE"})
    runtime = AgentRuntime(model_provider=DummyMockModel([]), default_agent=Agent(name="Helper"))
    router = BotRouter(runtime)

    async with WireServer(_jwks_handler) as server:
        adapter = GoogleChatBotAdapter(
            GoogleChatBotConfig(audience=_AUDIENCE, jwks_url=f"{server.url}/jwks", allow_loopback_http=True)
        )
        try:
            assert adapter._get_verifier()._config.max_lifetime_seconds == 3600
            resp = await adapter.handle_webhook(headers, body, router)
        finally:
            await adapter.aclose()

    assert resp.status_code == expected_status
