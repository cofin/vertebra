"""Unit tests for native SlackBotAdapter, SlackBotConfig, Block Kit, and Socket Mode."""

import asyncio
import gc
import hashlib
import hmac
import threading
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urlencode

import msgspec
import pytest

from tests._support.http import DummyMockModel
from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra.agent.agents import Agent
from vertebra.agent.bots._http import check_replay_timestamp
from vertebra.agent.bots.router import BotRouter, build_request_input_response
from vertebra.agent.bots.slack import SlackBotAdapter, SlackBotConfig, build_slack_blocks
from vertebra.agent.bots.types import (
    BotActionButton,
    BotAdapter,
    BotError,
    BotInteraction,
    BotResponse,
    encode_hitl_action_id,
)
from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.core import AgentContext, Tool
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.sessions import MemorySessionStore
from vertebra.agent.workflow import Edge, RequestInput, Workflow, WorkflowContext, WorkflowEngine, node
from vertebra.agent.workflow_store import MemoryWorkflowCheckpointStore
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

_TEST_SIGNING_SECRET = "test-signing-secret-placeholder"
_TEST_BOT_TOKEN = "test-token-placeholder"
_TEST_APP_TOKEN = "test-app-token-placeholder"


class _ModalApprovalForm(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    decision: str
    note: str = ""


class _FakeWebSocket:
    def __init__(self, frames: Sequence[str | bytes]) -> None:
        self._frames = list(frames)
        self.sent: list[str] = []
        self.closed = False

    async def __aenter__(self) -> "_FakeWebSocket":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        _ = exc_type, exc, tb
        self.closed = True

    def __aiter__(self) -> "_FakeWebSocket":
        return self

    async def __anext__(self) -> str | bytes:
        if not self._frames:
            raise StopAsyncIteration
        return self._frames.pop(0)

    async def send(self, data: str) -> None:
        self.sent.append(data)

    async def close(self) -> None:
        self.closed = True


def _client_is_closed(client: AsyncHttpClient) -> bool:
    return client.closed


def _sign_slack_request(
    body: bytes,
    *,
    timestamp: str,
    secret: str = _TEST_SIGNING_SECRET,
) -> str:
    basestring = b"v0:" + timestamp.encode("utf-8") + b":" + body
    digest = hmac.new(secret.encode("utf-8"), basestring, hashlib.sha256).hexdigest()
    return f"v0={digest}"


def _make_signed_headers(
    body: bytes,
    *,
    timestamp: str = "1700000000",
    content_type: str = "application/json",
    secret: str = _TEST_SIGNING_SECRET,
) -> dict[str, str]:
    return {
        "content-type": content_type,
        "x-slack-request-timestamp": timestamp,
        "x-slack-signature": _sign_slack_request(body, timestamp=timestamp, secret=secret),
    }


def _make_config(
    *,
    api_base_url: str = "https://slack.com/api",
    app_token: str | None = None,
    max_body_bytes: int = 1_048_576,
) -> SlackBotConfig:
    return SlackBotConfig(
        signing_secret=_TEST_SIGNING_SECRET,
        bot_token=_TEST_BOT_TOKEN,
        app_token=app_token,
        api_base_url=api_base_url,
        max_body_bytes=max_body_bytes,
    )


def _make_router(
    responses: Sequence[ModelDelta | list[ModelDelta]] = (),
    *,
    tools: tuple[Tool, ...] = (),
    confirmation_gate: AsyncConfirmationGate | None = None,
    workflow_engine: Any = None,
    interaction_handler: Any = None,
) -> BotRouter:
    runtime = AgentRuntime(
        agent=Agent(name="SlackHelper", tools=tools),
        model_provider=DummyMockModel(responses),
        confirmation_gate=confirmation_gate,
    )
    return BotRouter(
        runtime,
        session_store=MemorySessionStore(),
        workflow_engine=workflow_engine,
        interaction_handler=interaction_handler,
    )


@pytest.mark.parametrize(
    ("case_name", "expected_valid"),
    [
        ("valid", True),
        ("valid_boundary_300s", True),
        ("case_insensitive_headers", True),
        ("tampered_body", False),
        ("wrong_secret", False),
        ("missing_signature", False),
        ("missing_timestamp", False),
        ("non_integer_timestamp", False),
        ("non_ascii_signature", False),
        ("stale_past_301s", False),
        ("stale_future_301s", False),
    ],
)
async def test_slack_signature_verification_and_replay_window(
    case_name: str,
    expected_valid: bool,
) -> None:
    """SlackBotAdapter verifies HMAC-SHA256 signatures and fails closed on replay or tampering."""
    now = 1700000300.0
    adapter = SlackBotAdapter(_make_config(), clock=lambda: now)
    router = _make_router()
    body = encode_json_bytes({"type": "url_verification", "challenge": "abc123"})

    timestamp = "1700000300"
    if case_name == "valid_boundary_300s":
        timestamp = "1700000000"
    elif case_name == "stale_past_301s":
        timestamp = "1699999999"
    elif case_name == "stale_future_301s":
        timestamp = "1700000601"
    elif case_name == "non_integer_timestamp":
        timestamp = "1700000300.5"

    secret = "wrong-secret" if case_name == "wrong_secret" else _TEST_SIGNING_SECRET
    signature = _sign_slack_request(body, timestamp=timestamp, secret=secret)

    if case_name == "case_insensitive_headers":
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "X-Slack-Signature": signature,
            "X-Slack-Request-Timestamp": timestamp,
        }
    else:
        headers = {
            "content-type": "application/json",
            "x-slack-signature": signature,
            "x-slack-request-timestamp": timestamp,
        }

    if case_name == "missing_signature":
        headers.pop("x-slack-signature")
    elif case_name == "missing_timestamp":
        headers.pop("x-slack-request-timestamp")
    elif case_name == "non_ascii_signature":
        headers["x-slack-signature"] = "v0=café"

    verify_body = b'{"type":"url_verification","challenge":"tampered"}' if case_name == "tampered_body" else body

    verified = await adapter.verify_request(headers, verify_body)
    assert verified is expected_valid

    webhook_resp = await adapter.handle_webhook(headers, verify_body, router)
    if expected_valid:
        assert webhook_resp.status_code == 200
        assert decode_json(webhook_resp.body) == {"challenge": "abc123"}
    else:
        assert webhook_resp.status_code == 401
        assert decode_json(webhook_resp.body)["ok"] is False


async def test_slack_webhook_rejects_oversized_body() -> None:
    """Payloads exceeding max_body_bytes fail with HTTP 413 before signature verification."""
    adapter = SlackBotAdapter(_make_config(max_body_bytes=32))
    router = _make_router()
    body = b'{"type":"url_verification","challenge":"too-large-payload"}'
    resp = await adapter.handle_webhook({}, body, router)
    assert resp.status_code == 413
    assert decode_json(resp.body)["error"] == "payload_too_large"


@pytest.mark.parametrize(
    "case_name",
    [
        "url_verification",
        "app_mention",
        "dm_message",
        "dm_thread_reply",
        "bot_id_ignored",
        "bot_subtype_ignored",
    ],
)
async def test_slack_events_api_url_verification_mention_dm_and_bot_filter(case_name: str) -> None:
    """Events API handles challenges, mentions, DMs, thread isolation, and bot self-message filtering."""

    def handle_slack(req: WireRequest) -> WireResponse:
        assert req.target == "/chat.postMessage"
        return WireResponse(status=200, chunks=(encode_json_bytes({"ok": True, "ts": "1700000001.000200"}),))

    model = DummyMockModel([ModelDelta(event_type="delta", text="Acked from Slack")])
    runtime = AgentRuntime(agent=Agent(name="SlackHelper"), model_provider=model)
    router = BotRouter(runtime, session_store=MemorySessionStore())

    if case_name == "url_verification":
        payload: dict[str, Any] = {"type": "url_verification", "challenge": "slack-chal-42"}
    elif case_name == "app_mention":
        payload = {
            "type": "event_callback",
            "team_id": "T100",
            "event_id": "Ev1",
            "event": {
                "type": "app_mention",
                "user": "U_ALICE",
                "channel": "C_OPS",
                "ts": "1700000000.000100",
                "text": "<@U0BOT999>   check cluster status",
            },
        }
    elif case_name == "dm_message":
        payload = {
            "type": "event_callback",
            "team_id": "T100",
            "event_id": "Ev2",
            "event": {
                "type": "message",
                "channel_type": "im",
                "user": "U_ALICE",
                "channel": "D_DM1",
                "ts": "1700000002.000100",
                "text": "hello dm",
            },
        }
    elif case_name == "dm_thread_reply":
        payload = {
            "type": "event_callback",
            "team_id": "T100",
            "event_id": "Ev3",
            "event": {
                "type": "message",
                "channel_type": "im",
                "user": "U_ALICE",
                "channel": "D_DM1",
                "ts": "1700000003.000200",
                "thread_ts": "1700000002.000100",
                "text": "follow up",
            },
        }
    elif case_name == "bot_id_ignored":
        payload = {
            "type": "event_callback",
            "team_id": "T100",
            "event": {
                "type": "message",
                "bot_id": "B0SELF",
                "channel": "C_OPS",
                "ts": "1700000004.000100",
                "text": "own message",
            },
        }
    else:
        payload = {
            "type": "event_callback",
            "team_id": "T100",
            "event": {
                "type": "message",
                "subtype": "bot_message",
                "user": "U0BOT999",
                "channel": "C_OPS",
                "ts": "1700000005.000100",
                "text": "bot subtype message",
            },
        }

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle_slack) as server:
            adapter = SlackBotAdapter(
                _make_config(api_base_url=server.url),
                client=client,
                clock=lambda: 1700000000.0,
            )
            body = encode_json_bytes(payload)
            headers = _make_signed_headers(body)
            resp = await adapter.handle_webhook(headers, body, router)
            assert resp.status_code == 200
            decoded_resp = decode_json(resp.body)

            if case_name == "url_verification":
                assert decoded_resp == {"challenge": "slack-chal-42"}
                assert model.call_count == 0
                assert server.requests == []
            elif case_name in ("bot_id_ignored", "bot_subtype_ignored"):
                assert decoded_resp == {"ok": True, "ignored": True}
                assert model.call_count == 0
                assert server.requests == []
            else:
                assert decoded_resp == {"ok": True}
                assert model.call_count == 1
                assert len(server.requests) == 1
                posted = decode_json(server.requests[0].body)
                assert server.requests[0].header("authorization") == f"Bearer {_TEST_BOT_TOKEN}"
                assert posted["text"] == "Acked from Slack"
                assert posted["blocks"][0]["type"] == "section"
                if case_name == "app_mention":
                    assert posted["channel"] == "C_OPS"
                    assert posted["thread_ts"] == "1700000000.000100"
                    stored = await router.session_store.load("slack%3AT100:U_ALICE", "C_OPS:1700000000.000100")
                    assert stored is not None
                    assert str(stored[0].content) == "check cluster status"
                elif case_name == "dm_message":
                    assert posted["channel"] == "D_DM1"
                    assert posted["thread_ts"] == "1700000002.000100"
                else:
                    assert posted["channel"] == "D_DM1"
                    assert posted["thread_ts"] == "1700000002.000100"
    finally:
        client.close()


@pytest.mark.parametrize(
    ("content_type", "body"),
    [
        ("application/json", b"{not-valid-json"),
        ("application/json", b'{"type":"unknown_envelope"}'),
        ("text/plain", b"hello"),
    ],
)
async def test_slack_events_api_invalid_and_unsupported_payloads(content_type: str, body: bytes) -> None:
    """Invalid JSON, unsupported envelopes, and unknown content types return HTTP 400."""
    adapter = SlackBotAdapter(_make_config(), clock=lambda: 1700000000.0)
    router = _make_router()
    headers = _make_signed_headers(body, content_type=content_type)
    resp = await adapter.handle_webhook(headers, body, router)
    assert resp.status_code == 400
    assert decode_json(resp.body)["ok"] is False


@pytest.mark.parametrize(
    ("is_ephemeral", "expected_response_type"),
    [
        (False, "in_channel"),
        (True, "ephemeral"),
    ],
)
async def test_slack_slash_command_returns_block_kit_json(
    is_ephemeral: bool,
    expected_response_type: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Form-encoded slash commands dispatch through BotRouter and return Slack Block Kit JSON."""

    async def custom_handler(interaction: BotInteraction, context: AgentContext) -> BotResponse:
        _ = interaction, context
        return BotResponse(text="unused")

    router = _make_router(
        [ModelDelta(event_type="delta", text="Cluster healthy")],
        interaction_handler=custom_handler,
    )
    if is_ephemeral:
        paused_gate = AsyncConfirmationGate()
        router = BotRouter(
            AgentRuntime(
                agent=Agent(name="SlackHelper"), model_provider=DummyMockModel([]), confirmation_gate=paused_gate
            ),
            session_store=MemorySessionStore(),
        )
        form_body = urlencode(
            {
                "team_id": "T100",
                "channel_id": "C_OPS",
                "user_id": "U_ALICE",
                "command": "/approve",
                "text": "status",
            }
        ).encode("utf-8")

        async def handle_ephemeral(message: Any) -> BotResponse:
            _ = message
            return BotResponse(text="Only you can see this", ephemeral=True)

        monkeypatch.setattr(router, "handle_message", handle_ephemeral)
    else:
        form_body = urlencode(
            {
                "team_id": "T100",
                "channel_id": "C_OPS",
                "user_id": "U_ALICE",
                "command": "/ask",
                "text": "check cluster",
            }
        ).encode("utf-8")

    adapter = SlackBotAdapter(_make_config(), clock=lambda: 1700000000.0)
    headers = _make_signed_headers(form_body, content_type="application/x-www-form-urlencoded; charset=utf-8")
    resp = await adapter.handle_webhook(headers, form_body, router)
    assert resp.status_code == 200
    body_json = decode_json(resp.body)
    assert body_json["response_type"] == expected_response_type
    assert body_json["blocks"][0]["type"] == "section"
    if is_ephemeral:
        assert body_json["text"] == "Only you can see this"
    else:
        assert body_json["text"] == "Cluster healthy"


@pytest.mark.parametrize("decision", ["approve", "reject"])
async def test_slack_block_actions_confirmation_approve_reject_and_wrong_user(decision: str) -> None:
    """Wrong-user block_actions are denied ephemally; matching-user approve/reject updates via chat.update."""
    executed: list[str] = []

    async def deploy(target: str) -> str:
        executed.append(target)
        return f"deployed:{target}"

    def handle_slack(req: WireRequest) -> WireResponse:
        return WireResponse(status=200, chunks=(encode_json_bytes({"ok": True, "ts": "1700000010.000100"}),))

    gate = AsyncConfirmationGate()
    router = _make_router(
        [
            ModelDelta(event_type="tool_call", tool_name="deploy", call_id="c1", arguments={"target": "prod"}),
            ModelDelta(event_type="delta", text="Deploy completed."),
        ],
        tools=(Tool(deploy, name="deploy", description="Deploy target", requires_confirmation=True),),
        confirmation_gate=gate,
    )

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle_slack) as server:
            adapter = SlackBotAdapter(
                _make_config(api_base_url=server.url),
                client=client,
                clock=lambda: 1700000000.0,
            )

            mention_body = encode_json_bytes(
                {
                    "type": "event_callback",
                    "team_id": "T100",
                    "event": {
                        "type": "app_mention",
                        "user": "U_ALICE",
                        "channel": "C_OPS",
                        "ts": "1700000000.000100",
                        "text": "<@U0BOT> deploy prod",
                    },
                }
            )
            mention_resp = await adapter.handle_webhook(_make_signed_headers(mention_body), mention_body, router)
            assert mention_resp.status_code == 200
            assert len(server.requests) == 1
            assert server.requests[0].target == "/chat.postMessage"
            prompt_payload = decode_json(server.requests[0].body)
            action_buttons = prompt_payload["blocks"][1]["elements"]
            chosen_button = action_buttons[0] if decision == "approve" else action_buttons[1]
            token = chosen_button["value"]
            assert executed == []

            wrong_payload = {
                "type": "block_actions",
                "team": {"id": "T100"},
                "user": {"id": "U_BOB"},
                "channel": {"id": "C_OPS"},
                "message": {"ts": "1700000010.000100", "thread_ts": "1700000000.000100"},
                "actions": [{"action_id": chosen_button["action_id"], "value": token, "action_ts": "1700000011.1"}],
            }
            wrong_body = urlencode({"payload": encode_json(wrong_payload)}).encode("utf-8")
            wrong_resp = await adapter.handle_webhook(
                _make_signed_headers(wrong_body, content_type="application/x-www-form-urlencoded"),
                wrong_body,
                router,
            )
            assert wrong_resp.status_code == 200
            assert executed == []
            assert len(server.requests) == 2
            assert server.requests[1].target == "/chat.postMessage"
            assert "denied" in decode_json(server.requests[1].body)["text"].lower()
            pending_ticket = await gate.get_ticket(token)
            assert pending_ticket is not None and pending_ticket.status == "pending"

            owner_payload = {
                "type": "block_actions",
                "team": {"id": "T100"},
                "user": {"id": "U_ALICE"},
                "channel": {"id": "C_OPS"},
                "message": {"ts": "1700000010.000100", "thread_ts": "1700000000.000100"},
                "actions": [{"action_id": chosen_button["action_id"], "value": token, "action_ts": "1700000012.1"}],
            }
            owner_body = urlencode({"payload": encode_json(owner_payload)}).encode("utf-8")
            owner_resp = await adapter.handle_webhook(
                _make_signed_headers(owner_body, content_type="application/x-www-form-urlencoded"),
                owner_body,
                router,
            )
            assert owner_resp.status_code == 200
            assert decode_json(owner_resp.body) == {"ok": True}
            assert len(server.requests) == 3
            assert server.requests[2].target == "/chat.update"
            update_body = decode_json(server.requests[2].body)
            assert update_body["channel"] == "C_OPS"
            assert update_body["ts"] == "1700000010.000100"
            if decision == "approve":
                assert executed == ["prod"]
                assert update_body["text"] == "Deploy completed."
            else:
                assert executed == []
                assert "rejected" in update_body["text"].lower()
    finally:
        client.close()


@pytest.mark.parametrize("with_channel_metadata", [True, False])
async def test_slack_view_submission_resumes_request_input(with_channel_metadata: bool) -> None:
    """Slack view_submission extracts callback_id, state.values, and private_metadata without actions/channel."""
    finalize_runs: list[str] = []

    @node
    async def ask(ctx: WorkflowContext) -> RequestInput:
        _ = ctx
        return RequestInput(interrupt_id="ask", message="Review change", response_schema=_ModalApprovalForm)

    @node
    async def finalize(ctx: WorkflowContext, reply: Mapping[str, Any]) -> str:
        _ = ctx
        result = f"{reply['decision']}:{reply['note']}"
        finalize_runs.append(result)
        return result

    wf = Workflow("modal_wf", (Edge(source=ask, target=finalize),))
    engine = WorkflowEngine(store=MemoryWorkflowCheckpointStore(), workflows=(wf,))
    router = _make_router(workflow_engine=engine)
    ctx = router.build_context(
        platform="slack",
        workspace_id="T100",
        user_id="U_ALICE",
        channel_id="C_OPS",
        thread_id="1700000000.000100",
    )
    paused = await engine.run(wf, run_id="run-modal-1", context=ctx)
    assert paused.status == "paused"

    callback_id = encode_hitl_action_id("workflow_resume", "run-modal-1", "ask")
    private_meta = (
        encode_json({"channel_id": "C_OPS", "thread_ts": "1700000000.000100"}) if with_channel_metadata else "{}"
    )
    view_payload = {
        "type": "view_submission",
        "team": {"id": "T100"},
        "user": {"id": "U_ALICE"},
        "view": {
            "id": "V123",
            "callback_id": callback_id,
            "private_metadata": private_meta,
            "state": {
                "values": {
                    "b_decision": {
                        "decision": {
                            "type": "static_select",
                            "selected_option": {"value": "approve"},
                        }
                    },
                    "b_note": {
                        "note": {
                            "type": "plain_text_input",
                            "value": "ship-it",
                        }
                    },
                }
            },
        },
    }
    form_body = urlencode({"payload": encode_json(view_payload)}).encode("utf-8")

    def handle_slack(req: WireRequest) -> WireResponse:
        assert req.target == "/chat.postMessage"
        return WireResponse(status=200, chunks=(encode_json_bytes({"ok": True, "ts": "1700000020.000100"}),))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle_slack) as server:
            adapter = SlackBotAdapter(
                _make_config(api_base_url=server.url),
                client=client,
                clock=lambda: 1700000000.0,
            )
            resp = await adapter.handle_webhook(
                _make_signed_headers(form_body, content_type="application/x-www-form-urlencoded"),
                form_body,
                router,
            )
            assert resp.status_code == 200
            assert decode_json(resp.body) == {"response_action": "clear"}
            assert finalize_runs == ["approve:ship-it"]
            if with_channel_metadata:
                assert len(server.requests) == 1
                posted = decode_json(server.requests[0].body)
                assert posted["channel"] == "C_OPS"
                assert posted["thread_ts"] == "1700000000.000100"
                assert posted["text"] == "approve:ship-it"
            else:
                assert server.requests == []
    finally:
        client.close()


@pytest.mark.parametrize("case_name", ["plain_text", "confirmation_actions", "request_input_prompt"])
def test_build_slack_blocks_and_config_redaction(case_name: str) -> None:
    """build_slack_blocks formats sections, action styles, and workflow prompts; config repr redacts secrets."""
    config = _make_config(app_token=_TEST_APP_TOKEN)
    rendered_repr = repr(config)
    assert "<redacted>" in rendered_repr
    assert _TEST_SIGNING_SECRET not in rendered_repr
    assert _TEST_BOT_TOKEN not in rendered_repr
    assert _TEST_APP_TOKEN not in rendered_repr
    assert gc.is_tracked(config) is False

    adapter = SlackBotAdapter(config)
    assert isinstance(adapter, BotAdapter)
    assert adapter.platform == "slack"
    assert adapter.webhook_path == "/agent/bots/slack"
    assert adapter.auth_mode == "hmac-sha256"
    assert adapter.dev_loop_supported is True

    if case_name == "plain_text":
        blocks = build_slack_blocks(BotResponse(text="Hello Slack"))
        assert len(blocks) == 1
        assert blocks[0] == {"type": "section", "text": {"type": "mrkdwn", "text": "Hello Slack"}}
    elif case_name == "confirmation_actions":
        resp = BotResponse(
            text="Approve deploy?",
            actions=(
                BotActionButton(action_id="a1", label="Approve", value="tok1", style="primary"),
                BotActionButton(action_id="a2", label="Reject", value="tok1", style="danger"),
                BotActionButton(action_id="a3", label="Details", value="tok1", style="default"),
            ),
        )
        blocks = build_slack_blocks(resp)
        assert len(blocks) == 2
        assert blocks[1]["type"] == "actions"
        elements = blocks[1]["elements"]
        assert elements[0]["style"] == "primary"
        assert elements[1]["style"] == "danger"
        assert "style" not in elements[2]
    else:
        prompt = build_request_input_response(
            "run-99",
            {"interrupt_id": "step_2", "message": "Need input", "response_schema": _ModalApprovalForm},
        )
        assert prompt.actions == ()
        blocks = build_slack_blocks(prompt)
        assert len(blocks) == 3
        assert blocks[1]["type"] == "context"
        assert blocks[2]["type"] == "actions"
        assert blocks[2]["elements"][0]["action_id"] == encode_hitl_action_id("workflow_resume", "run-99", "step_2")
        assert blocks[2]["elements"][0]["style"] == "primary"


@pytest.mark.parametrize(
    ("kwargs", "err_match"),
    [
        ({"signing_secret": "   ", "bot_token": _TEST_BOT_TOKEN}, "signing_secret"),
        ({"signing_secret": _TEST_SIGNING_SECRET, "bot_token": ""}, "bot_token"),
        (
            {"signing_secret": _TEST_SIGNING_SECRET, "bot_token": _TEST_BOT_TOKEN, "webhook_path": "bots/slack"},
            "webhook_path",
        ),
        ({"signing_secret": _TEST_SIGNING_SECRET, "bot_token": _TEST_BOT_TOKEN, "api_base_url": " "}, "api_base_url"),
        (
            {"signing_secret": _TEST_SIGNING_SECRET, "bot_token": _TEST_BOT_TOKEN, "timestamp_tolerance_s": 0.0},
            "timestamp_tolerance_s",
        ),
        (
            {"signing_secret": _TEST_SIGNING_SECRET, "bot_token": _TEST_BOT_TOKEN, "request_timeout_s": float("nan")},
            "request_timeout_s",
        ),
        ({"signing_secret": _TEST_SIGNING_SECRET, "bot_token": _TEST_BOT_TOKEN, "max_body_bytes": 0}, "max_body_bytes"),
        (
            {"signing_secret": _TEST_SIGNING_SECRET, "bot_token": _TEST_BOT_TOKEN, "max_body_bytes": True},
            "max_body_bytes",
        ),
    ],
)
def test_slack_config_validation_rejects_invalid_fields(kwargs: dict[str, Any], err_match: str) -> None:
    """SlackBotConfig validates required credentials, path prefix, and positive finite numeric bounds."""
    with pytest.raises(ValueError, match=err_match):
        SlackBotConfig(**kwargs)


@pytest.mark.parametrize("envelope_type", ["events_api", "slash_commands", "interactive"])
async def test_slack_socket_mode_run_dev_loop(envelope_type: str) -> None:
    """Socket Mode run_dev_loop ACKs envelopes immediately, routes through BotRouter, and exits on disconnect."""
    if envelope_type == "events_api":
        frame = {
            "envelope_id": "env-evt-1",
            "type": "events_api",
            "payload": {
                "type": "event_callback",
                "team_id": "T100",
                "event": {
                    "type": "app_mention",
                    "user": "U_ALICE",
                    "channel": "C_OPS",
                    "ts": "1700000000.000100",
                    "text": "<@U0BOT> ping socket",
                },
            },
        }
    elif envelope_type == "slash_commands":
        frame = {
            "envelope_id": "env-cmd-1",
            "type": "slash_commands",
            "payload": {
                "team_id": "T100",
                "channel_id": "C_OPS",
                "user_id": "U_ALICE",
                "command": "/ask",
                "text": "ping slash",
            },
        }
    else:
        frame = {
            "envelope_id": "env-int-1",
            "type": "interactive",
            "payload": {
                "type": "block_actions",
                "team": {"id": "T100"},
                "user": {"id": "U_ALICE"},
                "channel": {"id": "C_OPS"},
                "message": {"ts": "1700000000.000100"},
                "actions": [{"action_id": "custom:btn", "value": "ping interactive"}],
            },
        }

    fake_ws = _FakeWebSocket(
        [
            encode_json({"type": "hello"}),
            encode_json(frame),
            encode_json({"type": "disconnect", "reason": "refresh_requested"}),
        ]
    )

    def handle_slack(req: WireRequest) -> WireResponse:
        if req.target == "/apps.connections.open":
            assert req.header("authorization") == f"Bearer {_TEST_APP_TOKEN}"
            return WireResponse(
                status=200, chunks=(encode_json_bytes({"ok": True, "url": "wss://example.invalid/ws"}),)
            )
        assert req.target == "/chat.postMessage"
        return WireResponse(status=200, chunks=(encode_json_bytes({"ok": True, "ts": "1700000001.000200"}),))

    router = _make_router([ModelDelta(event_type="delta", text="Socket reply")])
    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle_slack) as server:
            adapter = SlackBotAdapter(
                _make_config(api_base_url=server.url, app_token=_TEST_APP_TOKEN),
                client=client,
                ws_factory=lambda _url: fake_ws,
            )
            await adapter.run_dev_loop(router)
            assert fake_ws.closed is True
            assert len(fake_ws.sent) == 1
            assert decode_json(fake_ws.sent[0]) == {"envelope_id": frame["envelope_id"]}
            assert len(server.requests) == 2
            posted = decode_json(server.requests[1].body)
            assert posted["channel"] == "C_OPS"
            assert posted["text"] == "Socket reply"
    finally:
        client.close()


async def test_slack_run_dev_loop_requires_app_token_and_honors_stop_event() -> None:
    """run_dev_loop rejects missing app_token and exits immediately when stop_event is already set."""
    no_token_adapter = SlackBotAdapter(_make_config(app_token=None))
    assert no_token_adapter.dev_loop_supported is False
    with pytest.raises(ValueError, match="app_token"):
        await no_token_adapter.run_dev_loop(_make_router())

    def handle_open(req: WireRequest) -> WireResponse:
        assert req.target == "/apps.connections.open"
        return WireResponse(status=200, chunks=(encode_json_bytes({"ok": True, "url": "wss://example.invalid/ws"}),))

    fake_ws = _FakeWebSocket([encode_json({"type": "hello"})])
    stop_event = asyncio.Event()
    stop_event.set()
    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handle_open) as server:
            adapter = SlackBotAdapter(
                _make_config(api_base_url=server.url, app_token=_TEST_APP_TOKEN),
                client=client,
                ws_factory=lambda _url: fake_ws,
            )
            await adapter.run_dev_loop(_make_router(), stop_event=stop_event)
            assert fake_ws.sent == []
    finally:
        client.close()


@pytest.mark.parametrize(
    ("status_code", "response_body", "expected_status"),
    [
        (500, b"internal error", 500),
        (200, b'{"ok":false,"error":"channel_not_found"}', 200),
    ],
)
async def test_slack_api_errors_raise_bot_error(
    status_code: int,
    response_body: bytes,
    expected_status: int,
) -> None:
    """HTTP error statuses and Slack JSON ok=False responses raise BotError with platform='slack'."""
    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(lambda _req: WireResponse(status=status_code, chunks=(response_body,))) as server:
            adapter = SlackBotAdapter(_make_config(api_base_url=server.url), client=client)
            with pytest.raises(BotError) as exc_info:
                await adapter.send_response("C_OPS", BotResponse(text="hi"))
            assert exc_info.value.platform == "slack"
            assert exc_info.value.status_code == expected_status
    finally:
        client.close()


@pytest.mark.parametrize("mode", ["redirect_rejected", "injected_kept_open", "owned_closed"])
async def test_slack_adapter_redirect_client_rejection_and_aclose(mode: str) -> None:
    """Redirect-following clients are rejected; aclose closes only adapter-owned clients."""
    if mode == "redirect_rejected":
        redirect_client = AsyncHttpClient(follow_redirects=True)
        try:
            with pytest.raises(ValueError, match="follow_redirects=False"):
                SlackBotAdapter(_make_config(), client=redirect_client)
        finally:
            redirect_client.close()
        return

    if mode == "injected_kept_open":
        injected = AsyncHttpClient(follow_redirects=False, trust_env=False)
        try:
            adapter = SlackBotAdapter(_make_config(), client=injected)
            await adapter.aclose()
            assert injected.closed is False
        finally:
            injected.close()
        return

    adapter = SlackBotAdapter(_make_config())
    owned = adapter._ensure_client()
    assert isinstance(owned, AsyncHttpClient)
    assert not _client_is_closed(owned)
    await adapter.aclose()
    assert _client_is_closed(owned)
    assert adapter._client is None
    await adapter.aclose()


async def test_slack_event_id_dedup_retry_header_and_async_dispatch() -> None:
    """SlackBotAdapter deduplicates event_id, skips X-Slack-Retry-Num, and drains dispatch_async tasks."""
    posted: list[dict[str, Any]] = []

    def handler(req: WireRequest) -> WireResponse:
        posted.append(decode_json(req.body))
        return WireResponse(status=200, chunks=(encode_json_bytes({"ok": True}),))

    event_payload = {
        "type": "event_callback",
        "event_id": "Ev-DEDUP-1",
        "team_id": "T1",
        "event": {"type": "app_mention", "user": "U1", "channel": "C1", "text": "<@B1> hello", "ts": "1.1"},
    }
    body = encode_json_bytes(event_payload)
    headers = _make_signed_headers(body, timestamp="1700000000")

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handler) as server:
            adapter = SlackBotAdapter(
                SlackBotConfig(
                    signing_secret=_TEST_SIGNING_SECRET,
                    bot_token=_TEST_BOT_TOKEN,
                    api_base_url=server.url,
                    dispatch_async=True,
                ),
                client=client,
                clock=lambda: 1700000000.0,
            )
            router = _make_router([ModelDelta(event_type="delta", text="reply-1")])

            resp_first = await adapter.handle_webhook(headers, body, router)
            assert resp_first.status_code == 200
            await adapter.drain_pending()
            assert len(posted) == 1

            resp_dup = await adapter.handle_webhook(headers, body, router)
            assert resp_dup.status_code == 200
            await adapter.drain_pending()
            assert len(posted) == 1

            retry_payload = dict(event_payload)
            retry_payload["event_id"] = "Ev-RETRY-2"
            retry_body = encode_json_bytes(retry_payload)
            retry_headers = _make_signed_headers(retry_body, timestamp="1700000000")
            retry_headers["X-Slack-Retry-Num"] = "1"
            resp_retry = await adapter.handle_webhook(retry_headers, retry_body, router)
            assert resp_retry.status_code == 200
            await adapter.drain_pending()
            assert len(posted) == 1

            await adapter.aclose()
    finally:
        client.close()


async def test_slack_seen_events_and_lazy_client_thread_safe() -> None:
    """Concurrent threads deduplicating event IDs and lazily creating the HTTP client remain race-free."""
    adapter = SlackBotAdapter(_make_config(), clock=lambda: 1700000000.0)
    barrier = threading.Barrier(4)

    def _worker(worker_idx: int) -> Any:
        barrier.wait()
        client = adapter._ensure_client()
        for idx in range(50):
            adapter._record_event_id(f"ev-{worker_idx}-{idx}")
        return client

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            clients = [fut.result() for fut in [pool.submit(_worker, idx) for idx in range(4)]]
        assert len({id(c) for c in clients}) == 1
    finally:
        await adapter.aclose()


def test_check_replay_timestamp_rejects_oversized_digit_string() -> None:
    """check_replay_timestamp rejects a 400-digit timestamp without overflowing float conversion."""
    assert check_replay_timestamp("9" * 400, now=1_700_000_000.0, tolerance_s=300.0) is False
    assert check_replay_timestamp("1700000000", now=1_700_000_000.0, tolerance_s=300.0) is True
