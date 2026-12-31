"""Unit tests for native DiscordBotAdapter, Ed25519 verification, modals, and Gateway."""

import asyncio
import gc
import sys
import time
from collections.abc import AsyncIterator, Mapping
from typing import Any

import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from tests._support.http import DummyMockModel
from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra.agent.agents import Agent
from vertebra.agent.bots.discord import (
    DiscordBotAdapter,
    DiscordBotConfig,
    build_discord_components,
    build_discord_modal,
)
from vertebra.agent.bots.router import BotRouter, build_request_input_response
from vertebra.agent.bots.types import (
    BotActionButton,
    BotAdapter,
    BotResponse,
    encode_hitl_action_id,
)
from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.core import Tool
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.sessions import MemorySessionStore
from vertebra.agent.workflow import Edge, RequestInput, Workflow, WorkflowContext, WorkflowEngine, node
from vertebra.agent.workflow_store import MemoryWorkflowCheckpointStore
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.module_loader import MissingDependencyError, reset_dependency_cache
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes


class _ApprovalForm(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    decision: str
    note: str = ""


class _FakeGatewayWebSocket:
    """In-memory Gateway WebSocket double streaming scripted frames and recording sent payloads."""

    def __init__(self, frames: list[str], *, wait_for_close: bool = False) -> None:
        self._frames = list(frames)
        self._wait_for_close = wait_for_close
        self.sent: list[dict[str, Any]] = []
        self.closed = False
        self.close_event = asyncio.Event()
        self.heartbeat_sent = asyncio.Event()
        self.drained = asyncio.Event()

    async def send(self, payload: str) -> None:
        """Record a JSON frame sent by the Discord Gateway client."""
        decoded = decode_json(payload)
        assert isinstance(decoded, dict)
        self.sent.append(decoded)
        if decoded.get("op") == 1:
            self.heartbeat_sent.set()

    async def close(self) -> None:
        """Mark the fake WebSocket closed and unblock any pending wait."""
        self.closed = True
        self.close_event.set()

    def __aiter__(self) -> AsyncIterator[str]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[str]:
        for frame in self._frames:
            if self.closed:
                return
            yield frame
            await asyncio.sleep(0)
        self.drained.set()
        if self._wait_for_close and not self.closed:
            await self.close_event.wait()


def _make_ed25519_pair() -> tuple[Ed25519PrivateKey, str]:
    private_key = Ed25519PrivateKey.generate()
    public_hex = private_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
    return private_key, public_hex


def _sign_discord_payload(
    private_key: Ed25519PrivateKey,
    body: bytes,
    timestamp: str | None = None,
    *,
    lowercase_headers: bool = False,
) -> dict[str, str]:
    resolved_ts = timestamp if timestamp is not None else str(int(time.time()))
    signature = private_key.sign(resolved_ts.encode("utf-8") + body).hex()
    if lowercase_headers:
        return {
            "x-signature-ed25519": signature,
            "x-signature-timestamp": resolved_ts,
        }
    return {
        "X-Signature-Ed25519": signature,
        "X-Signature-Timestamp": resolved_ts,
    }


def _make_discord_config(
    public_key: str,
    *,
    api_base_url: str = "https://discord.com/api/v10",
    bot_token: str | None = "test-token-placeholder",
    defer_agent_turns: bool = True,
    max_body_bytes: int = 1_048_576,
) -> DiscordBotConfig:
    return DiscordBotConfig(
        application_id="app-12345",
        public_key=public_key,
        bot_token=bot_token,
        api_base_url=api_base_url,
        defer_agent_turns=defer_agent_turns,
        max_body_bytes=max_body_bytes,
    )


@pytest.mark.parametrize(
    ("case_name", "expected_result"),
    [
        ("valid_exact_headers", True),
        ("valid_lowercase_headers", True),
        ("wrong_key", False),
        ("tampered_body", False),
        ("missing_signature", False),
        ("missing_timestamp", False),
        ("malformed_hex", False),
        ("short_signature", False),
        ("missing_cryptography", "raises_missing_dep"),
    ],
)
async def test_discord_ed25519_verification_and_missing_dependency(
    case_name: str,
    expected_result: bool | str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ed25519 signature verification passes valid payloads, rejects forgeries, and checks cryptography."""
    priv_key, pub_hex = _make_ed25519_pair()
    other_key, _ = _make_ed25519_pair()
    config = _make_discord_config(pub_hex)
    adapter = DiscordBotAdapter(config)
    body = encode_json_bytes({"type": 1})

    try:
        if case_name == "missing_cryptography":
            monkeypatch.setitem(sys.modules, "cryptography.hazmat.primitives.asymmetric.ed25519", None)
            reset_dependency_cache("cryptography.hazmat.primitives.asymmetric.ed25519")
            headers = _sign_discord_payload(priv_key, body)
            with pytest.raises(MissingDependencyError, match="cryptography"):
                await adapter.verify_request(headers, body)
            return

        if case_name == "valid_exact_headers":
            headers = _sign_discord_payload(priv_key, body)
        elif case_name == "valid_lowercase_headers":
            headers = _sign_discord_payload(priv_key, body, lowercase_headers=True)
        elif case_name == "wrong_key":
            headers = _sign_discord_payload(other_key, body)
        elif case_name == "tampered_body":
            headers = _sign_discord_payload(priv_key, body)
            body = encode_json_bytes({"type": 1, "tampered": True})
        elif case_name == "missing_signature":
            headers = {"X-Signature-Timestamp": "1700000000"}
        elif case_name == "missing_timestamp":
            headers = {"X-Signature-Ed25519": "00" * 64}
        elif case_name == "malformed_hex":
            headers = {"X-Signature-Ed25519": "zz" * 64, "X-Signature-Timestamp": "1700000000"}
        else:
            headers = {"X-Signature-Ed25519": "00" * 32, "X-Signature-Timestamp": "1700000000"}

        verified = await adapter.verify_request(headers, body)
        assert verified is expected_result

        if expected_result is False:
            router = BotRouter(AgentRuntime(agent=Agent(name="Helper"), model_provider=DummyMockModel([])))
            webhook_resp = await adapter.handle_webhook(headers, body, router)
            assert webhook_resp.status_code == 401
            assert decode_json(webhook_resp.body)["error"] == "Invalid request signature"
    finally:
        reset_dependency_cache("cryptography.hazmat.primitives.asymmetric.ed25519")
        await adapter.aclose()


@pytest.mark.parametrize("defer_turns", [True, False])
async def test_discord_ping_and_slash_command_followup(defer_turns: bool) -> None:
    """PING returns type 1 and slash commands execute via deferred PATCH or inline type 4."""
    priv_key, pub_hex = _make_ed25519_pair()
    captured_requests: list[WireRequest] = []

    def handler(req: WireRequest) -> WireResponse:
        captured_requests.append(req)
        return WireResponse(status=200, chunks=(encode_json_bytes({"id": "msg-patch-1"}),))

    async def deploy(target: str) -> str:
        return f"deployed:{target}"

    model = DummyMockModel(
        [
            ModelDelta(event_type="tool_call", tool_name="deploy", call_id="c1", arguments={"target": "staging"}),
            ModelDelta(event_type="delta", text="Approved staging?"),
        ]
    )
    gate = AsyncConfirmationGate()
    runtime = AgentRuntime(
        agent=Agent(
            name="Ops",
            tools=(Tool(deploy, name="deploy", description="Deploy service", requires_confirmation=True),),
        ),
        model_provider=model,
        confirmation_gate=gate,
    )
    router = BotRouter(runtime, session_store=MemorySessionStore())

    async with WireServer(handler) as server:
        client = AsyncHttpClient(follow_redirects=False, trust_env=False)
        adapter = DiscordBotAdapter(
            _make_discord_config(pub_hex, api_base_url=server.url, defer_agent_turns=defer_turns),
            client=client,
        )
        try:
            assert isinstance(adapter, BotAdapter)
            assert adapter.platform == "discord"
            assert adapter.webhook_path == "/agent/bots/discord"
            assert adapter.auth_mode == "ed25519"
            assert adapter.dev_loop_supported is True

            ping_body = encode_json_bytes({"type": 1})
            ping_resp = await adapter.handle_webhook(_sign_discord_payload(priv_key, ping_body), ping_body, router)
            assert ping_resp.status_code == 200
            assert decode_json(ping_resp.body) == {"type": 1}

            slash_body = encode_json_bytes(
                {
                    "id": "int-1",
                    "type": 2,
                    "token": "tok-slash-1",
                    "guild_id": "G100",
                    "channel_id": "C200",
                    "channel": {"id": "C200", "type": 11},
                    "member": {"user": {"id": "U_ALICE"}},
                    "data": {
                        "name": "ops",
                        "options": [{"name": "prompt", "type": 3, "value": "deploy staging"}],
                    },
                }
            )
            slash_resp = await adapter.handle_webhook(_sign_discord_payload(priv_key, slash_body), slash_body, router)
            assert slash_resp.status_code == 200
            decoded_ack = decode_json(slash_resp.body)
            if defer_turns:
                assert decoded_ack == {"type": 5}
                await adapter.drain_pending()
                assert len(captured_requests) == 1
                patch_req = captured_requests[0]
                assert patch_req.method == "PATCH"
                assert patch_req.target == "/webhooks/app-12345/tok-slash-1/messages/@original"
                patch_payload = decode_json(patch_req.body)
                assert patch_payload["components"][0]["type"] == 1
                assert len(patch_payload["components"][0]["components"]) == 2
                assert patch_payload["components"][0]["components"][0]["label"] == "Approve"
                assert patch_payload["components"][0]["components"][0]["style"] == 3
                assert patch_payload["components"][0]["components"][1]["style"] == 4
            else:
                assert decoded_ack["type"] == 4
                assert decoded_ack["data"]["components"][0]["type"] == 1
                assert len(decoded_ack["data"]["components"][0]["components"]) == 2
                assert captured_requests == []
        finally:
            await adapter.aclose()
            client.close()


@pytest.mark.parametrize(
    ("decision", "actor_id", "expect_executed"),
    [
        ("approve", "U_ALICE", True),
        ("approve", "U_MALLORY", False),
        ("reject", "U_ALICE", False),
        ("reject", "U_MALLORY", False),
    ],
)
async def test_discord_confirmation_component_owner_isolation(
    decision: str,
    actor_id: str,
    expect_executed: bool,
) -> None:
    """Owner clicks resolve confirmation tickets via PATCH @original; other users get flags=64 denials."""
    priv_key, pub_hex = _make_ed25519_pair()
    executed: list[str] = []
    captured_requests: list[WireRequest] = []

    def handler(req: WireRequest) -> WireResponse:
        captured_requests.append(req)
        return WireResponse(status=200, chunks=(encode_json_bytes({"ok": True}),))

    async def restart(service: str) -> str:
        executed.append(service)
        return f"restarted:{service}"

    model = DummyMockModel(
        [
            ModelDelta(event_type="tool_call", tool_name="restart", call_id="r1", arguments={"service": "api"}),
            ModelDelta(event_type="delta", text="API restarted."),
        ]
    )
    gate = AsyncConfirmationGate()
    runtime = AgentRuntime(
        agent=Agent(
            name="Ops",
            tools=(Tool(restart, name="restart", description="Restart service", requires_confirmation=True),),
        ),
        model_provider=model,
        confirmation_gate=gate,
    )
    router = BotRouter(runtime, session_store=MemorySessionStore())

    async with WireServer(handler) as server:
        client = AsyncHttpClient(follow_redirects=False, trust_env=False)
        adapter = DiscordBotAdapter(
            _make_discord_config(pub_hex, api_base_url=server.url, defer_agent_turns=True),
            client=client,
        )
        try:
            slash_body = encode_json_bytes(
                {
                    "id": "int-start",
                    "type": 2,
                    "token": "tok-start",
                    "guild_id": "G1",
                    "channel_id": "C1",
                    "member": {"user": {"id": "U_ALICE"}},
                    "data": {"name": "restart", "options": [{"name": "query", "type": 3, "value": "restart api"}]},
                }
            )
            await adapter.handle_webhook(_sign_discord_payload(priv_key, slash_body), slash_body, router)
            await adapter.drain_pending()
            first_patch = decode_json(captured_requests[0].body)
            buttons = first_patch["components"][0]["components"]
            button_id = buttons[0]["custom_id"] if decision == "approve" else buttons[1]["custom_id"]

            click_body = encode_json_bytes(
                {
                    "id": "int-click",
                    "type": 3,
                    "token": "tok-click",
                    "guild_id": "G1",
                    "channel_id": "C1",
                    "message": {"id": "msg-1"},
                    "member": {"user": {"id": actor_id}},
                    "data": {"component_type": 2, "custom_id": button_id},
                }
            )
            click_resp = await adapter.handle_webhook(_sign_discord_payload(priv_key, click_body), click_body, router)
            assert click_resp.status_code == 200
            assert decode_json(click_resp.body) == {"type": 6}
            await adapter.drain_pending()

            assert len(captured_requests) == 2
            followup = captured_requests[1]
            assert followup.method == "PATCH"
            assert followup.target == "/webhooks/app-12345/tok-click/messages/@original"
            payload = decode_json(followup.body)
            if actor_id == "U_MALLORY":
                assert payload["flags"] == 64
                assert "denied" in payload["content"].lower()
                assert executed == []
            elif expect_executed:
                assert payload["content"] == "API restarted."
                assert payload.get("flags") is None
                assert executed == ["api"]
            else:
                assert "rejected" in payload["content"].lower()
                assert executed == []
        finally:
            await adapter.aclose()
            client.close()


@pytest.mark.parametrize("preload_cache", [True, False])
async def test_discord_request_input_modal_end_to_end_flow(preload_cache: bool) -> None:
    """RequestInput emits trigger button, type 3 opens type 9 modal, and type 5 resumes workflow."""
    priv_key, pub_hex = _make_ed25519_pair()
    captured_requests: list[WireRequest] = []
    finalized: list[dict[str, Any]] = []

    def handler(req: WireRequest) -> WireResponse:
        captured_requests.append(req)
        return WireResponse(status=200, chunks=(encode_json_bytes({"id": "msg-1"}),))

    @node
    async def ask(ctx: WorkflowContext) -> RequestInput:
        _ = ctx
        return RequestInput(interrupt_id="ask", message="Approve deployment?", response_schema=_ApprovalForm)

    @node
    async def finalize(ctx: WorkflowContext, reply: Mapping[str, Any]) -> str:
        _ = ctx
        finalized.append(dict(reply))
        return f"resumed:{reply.get('decision', reply.get('value', ''))}"

    wf = Workflow("discord_approval_wf", (Edge(source=ask, target=finalize),))
    engine = WorkflowEngine(store=MemoryWorkflowCheckpointStore(), workflows=(wf,))
    runtime = AgentRuntime(agent=Agent(name="Ops"), model_provider=DummyMockModel([]))
    router = BotRouter(runtime, workflow_engine=engine)

    ctx = router.build_context(
        platform="discord",
        workspace_id="G1",
        user_id="U_ALICE",
        channel_id="C1",
    )
    paused = await engine.run(wf, run_id="run-1", context=ctx)
    assert paused.status == "paused"
    prompt_resp = build_request_input_response("run-1", paused.pending_interrupts["ask"])

    components = build_discord_components(prompt_resp)
    assert len(components) == 1
    trigger_btn = components[0]["components"][0]
    assert trigger_btn["type"] == 2
    assert trigger_btn["style"] == 1
    assert trigger_btn["label"] == "Provide Input"
    assert trigger_btn["custom_id"] == "vtb:workflow:modal:run-1:ask"

    async with WireServer(handler) as server:
        client = AsyncHttpClient(follow_redirects=False, trust_env=False)
        adapter = DiscordBotAdapter(
            _make_discord_config(pub_hex, api_base_url=server.url, defer_agent_turns=True),
            client=client,
        )
        try:
            if preload_cache:
                await adapter.send_response("C1", prompt_resp)

            click_body = encode_json_bytes(
                {
                    "id": "int-modal-open",
                    "type": 3,
                    "token": "tok-open",
                    "guild_id": "G1",
                    "channel_id": "C1",
                    "member": {"user": {"id": "U_ALICE"}},
                    "data": {"component_type": 2, "custom_id": trigger_btn["custom_id"]},
                }
            )
            modal_resp = await adapter.handle_webhook(_sign_discord_payload(priv_key, click_body), click_body, router)
            assert modal_resp.status_code == 200
            modal_payload = decode_json(modal_resp.body)
            assert modal_payload["type"] == 9
            modal_data = modal_payload["data"]
            assert modal_data["custom_id"] == encode_hitl_action_id("workflow_resume", "run-1", "ask")

            if preload_cache:
                assert len(modal_data["components"]) == 2
                assert modal_data["components"][0]["components"][0]["custom_id"] == "decision"
                assert modal_data["components"][0]["components"][0]["required"] is True
                assert modal_data["components"][1]["components"][0]["custom_id"] == "note"
                assert modal_data["components"][1]["components"][0]["required"] is False

                submit_rows = [
                    {
                        "type": 1,
                        "components": [
                            {"type": 4, "custom_id": "decision", "value": "approve"},
                            {"type": 4, "custom_id": "note", "value": "ship it"},
                        ],
                    }
                ]
                submit_body = encode_json_bytes(
                    {
                        "id": "int-modal-submit",
                        "type": 5,
                        "token": "tok-submit",
                        "guild_id": "G1",
                        "channel_id": "C1",
                        "member": {"user": {"id": "U_ALICE"}},
                        "data": {"custom_id": modal_data["custom_id"], "components": submit_rows},
                    }
                )
                submit_resp = await adapter.handle_webhook(
                    _sign_discord_payload(priv_key, submit_body), submit_body, router
                )
                assert submit_resp.status_code == 200
                assert decode_json(submit_resp.body) == {"type": 5}
                await adapter.drain_pending()

                assert finalized == [{"decision": "approve", "note": "ship it"}]
                patch_req = captured_requests[-1]
                assert patch_req.method == "PATCH"
                assert patch_req.target == "/webhooks/app-12345/tok-submit/messages/@original"
                assert decode_json(patch_req.body)["content"] == "resumed:approve"
            else:
                assert len(modal_data["components"]) == 1
                assert modal_data["components"][0]["components"][0]["custom_id"] == "value"
                assert modal_data["components"][0]["components"][0]["required"] is True
        finally:
            await adapter.aclose()
            client.close()


@pytest.mark.parametrize(
    ("scenario", "expected_style"),
    [
        ("primary_button", 3),
        ("danger_button", 4),
        ("default_button", 2),
        ("long_id_truncation", 3),
    ],
)
def test_discord_component_builders_and_config_redaction(scenario: str, expected_style: int) -> None:
    """Component and modal builders map button styles, cap field lengths, and redact secrets."""
    _, pub_hex = _make_ed25519_pair()
    config = _make_discord_config(pub_hex, bot_token="test-token-placeholder")
    assert gc.is_tracked(config) is False
    rendered = repr(config)
    assert "<redacted>" in rendered
    assert "test-token-placeholder" not in rendered

    style_map: dict[str, Any] = {
        "primary_button": "primary",
        "danger_button": "danger",
        "default_button": "default",
        "long_id_truncation": "primary",
    }
    action_id = "x" * 130 if scenario == "long_id_truncation" else "act:1"
    label = "L" * 100 if scenario == "long_id_truncation" else "Confirm"
    resp = BotResponse(
        text="Proceed?",
        actions=(BotActionButton(action_id=action_id, label=label, value="ok", style=style_map[scenario]),),
    )
    if scenario == "long_id_truncation":
        with pytest.raises(ValueError, match="exceeds 100 characters"):
            build_discord_components(resp)
        with pytest.raises(ValueError, match="exceeds 100 characters"):
            build_discord_modal("r" * 60, "i" * 60, title="T" * 70, prompt="Enter input")
        return

    rows = build_discord_components(resp)
    assert len(rows) == 1
    btn = rows[0]["components"][0]
    assert btn["type"] == 2
    assert btn["style"] == expected_style
    assert len(btn["custom_id"]) <= 100
    assert len(btn["label"]) <= 80

    modal = build_discord_modal(
        "r" * 20,
        "i" * 20,
        title="T" * 70,
        prompt="Enter input",
    )
    assert len(modal["custom_id"]) <= 100
    assert len(modal["title"]) == 45
    assert modal["components"][0]["components"][0]["type"] == 4
    assert modal["components"][0]["components"][0]["style"] == 1
    assert modal["components"][0]["components"][0]["required"] is True


@pytest.mark.parametrize("use_stop_event", [False, True])
async def test_discord_gateway_run_dev_loop_and_self_message_filter(use_stop_event: bool) -> None:
    """Gateway dev loop sends IDENTIFY and heartbeats, ignores bot self-messages, and replies via REST."""
    _, pub_hex = _make_ed25519_pair()
    posted_messages: list[WireRequest] = []
    reply_posted = asyncio.Event()

    def handler(req: WireRequest) -> WireResponse:
        if req.method == "GET" and req.target == "/gateway/bot":
            assert req.header("authorization") == "Bot test-token-placeholder"
            return WireResponse(status=200, chunks=(encode_json_bytes({"url": "wss://gateway.example.invalid"}),))
        posted_messages.append(req)
        reply_posted.set()
        return WireResponse(status=200, chunks=(encode_json_bytes({"id": "reply-1"}),))

    frames = [
        encode_json({"op": 10, "d": {"heartbeat_interval": 25}}),
        encode_json(
            {
                "op": 0,
                "s": 1,
                "t": "MESSAGE_CREATE",
                "d": {
                    "id": "m-bot",
                    "channel_id": "C900",
                    "guild_id": "G1",
                    "content": "<@app-12345> ignore myself",
                    "author": {"id": "app-12345", "bot": True},
                },
            }
        ),
        encode_json(
            {
                "op": 0,
                "s": 2,
                "t": "MESSAGE_CREATE",
                "d": {
                    "id": "m-user",
                    "channel_id": "C900",
                    "guild_id": "G1",
                    "content": "<@app-12345> status check",
                    "author": {"id": "U_BOB", "bot": False},
                },
            }
        ),
        encode_json({"op": 11}),
    ]
    fake_ws = _FakeGatewayWebSocket(frames, wait_for_close=use_stop_event)

    runtime = AgentRuntime(
        agent=Agent(name="Helper"),
        model_provider=DummyMockModel([ModelDelta(event_type="delta", text="All green.")]),
    )
    router = BotRouter(runtime, session_store=MemorySessionStore())

    async with WireServer(handler) as server:
        client = AsyncHttpClient(follow_redirects=False, trust_env=False)
        adapter = DiscordBotAdapter(
            _make_discord_config(pub_hex, api_base_url=server.url, bot_token="test-token-placeholder"),
            client=client,
            ws_factory=lambda _url: fake_ws,
        )
        try:
            stop_event = asyncio.Event() if use_stop_event else None
            if stop_event is not None:

                async def _trigger_stop() -> None:
                    try:
                        async with asyncio.timeout(5.0):
                            await fake_ws.heartbeat_sent.wait()
                            await fake_ws.drained.wait()
                            await reply_posted.wait()
                    finally:
                        stop_event.set()

                async with TaskGroup() as tg:
                    tg.start_soon(_trigger_stop)
                    await adapter.run_dev_loop(router, stop_event=stop_event)
            else:
                await adapter.run_dev_loop(router)

            assert fake_ws.closed is True
            assert fake_ws.sent[0]["op"] == 2
            assert fake_ws.sent[0]["d"]["token"] == "test-token-placeholder"
            assert any(item.get("op") == 1 for item in fake_ws.sent)
            assert len(posted_messages) == 1
            assert posted_messages[0].method == "POST"
            assert posted_messages[0].target == "/channels/C900/messages"
            assert posted_messages[0].header("authorization") == "Bot test-token-placeholder"
            assert decode_json(posted_messages[0].body)["content"] == "All green."
        finally:
            await adapter.aclose()
            client.close()


@pytest.mark.parametrize(
    ("bad_kwargs", "err_match"),
    [
        ({"application_id": "  ", "public_key": "00" * 32}, "application_id"),
        ({"application_id": "app-1", "public_key": "not-hex"}, "hexadecimal"),
        ({"application_id": "app-1", "public_key": "00" * 16}, "32 bytes"),
        ({"application_id": "app-1", "public_key": "00" * 32, "webhook_path": "bots/discord"}, "webhook_path"),
        ({"application_id": "app-1", "public_key": "00" * 32, "request_timeout_s": 0.0}, "request_timeout_s"),
        ({"application_id": "app-1", "public_key": "00" * 32, "max_body_bytes": 0}, "max_body_bytes"),
    ],
)
def test_discord_config_validation_rejects_invalid_fields(bad_kwargs: dict[str, Any], err_match: str) -> None:
    """DiscordBotConfig rejects blank IDs, malformed Ed25519 keys, invalid paths, and non-positive bounds."""
    with pytest.raises(ValueError, match=err_match):
        DiscordBotConfig(**bad_kwargs)


async def test_discord_adapter_rejects_redirect_client_and_aclose_cleans_up() -> None:
    """Injected redirect clients raise ValueError and aclose cancels pending tasks and closes owned client."""
    priv_key, pub_hex = _make_ed25519_pair()
    redirect_client = AsyncHttpClient(follow_redirects=True, trust_env=False)
    try:
        with pytest.raises(ValueError, match="follow_redirects=False"):
            DiscordBotAdapter(_make_discord_config(pub_hex), client=redirect_client)
    finally:
        redirect_client.close()

    adapter = DiscordBotAdapter(_make_discord_config(pub_hex, bot_token=None))
    assert adapter.dev_loop_supported is False
    with pytest.raises(ValueError, match="bot_token"):
        await adapter.run_dev_loop(
            BotRouter(AgentRuntime(agent=Agent(name="Helper"), model_provider=DummyMockModel([])))
        )

    hold_event = asyncio.Event()

    class _BlockingModel:
        async def stream_chat(self, *args: Any, **kwargs: Any) -> AsyncIterator[ModelDelta]:
            _ = args, kwargs
            await hold_event.wait()
            yield ModelDelta(event_type="delta", text="never")

    router = BotRouter(AgentRuntime(agent=Agent(name="Slow"), model_provider=_BlockingModel()))
    slash_body = encode_json_bytes(
        {
            "id": "int-slow",
            "type": 2,
            "token": "tok-slow",
            "guild_id": "G1",
            "channel_id": "C1",
            "member": {"user": {"id": "U1"}},
            "data": {"name": "slow"},
        }
    )
    resp = await adapter.handle_webhook(_sign_discord_payload(priv_key, slash_body), slash_body, router)
    assert resp.status_code == 200
    assert len(adapter._background_tasks) == 1

    owned_client = adapter._owned_client
    await adapter.aclose()
    await adapter.aclose()
    assert adapter._background_tasks == set()
    assert owned_client is not None and owned_client.closed is True
    assert adapter._owned_client is None
    oversized = await adapter.handle_webhook(
        {},
        b"x" * (adapter.config.max_body_bytes + 1),
        router,
    )
    assert oversized.status_code == 413


@pytest.mark.parametrize(
    ("event_kind", "expected_posted", "expected_target"),
    [
        ("dm_message", True, "/channels/DM-1/messages"),
        ("thread_message", True, "/channels/TH-1/messages"),
        ("unmentioned_guild", False, None),
    ],
)
async def test_discord_gateway_dm_thread_and_unmentioned_filtering(
    event_kind: str,
    expected_posted: bool,
    expected_target: str | None,
) -> None:
    """Gateway handles DMs and thread messages while ignoring unmentioned guild channel chatter."""
    _, pub_hex = _make_ed25519_pair()
    posted_messages: list[WireRequest] = []

    def handler(req: WireRequest) -> WireResponse:
        if req.method == "GET" and req.target == "/gateway/bot":
            return WireResponse(status=200, chunks=(encode_json_bytes({"url": "wss://gateway.example.invalid"}),))
        posted_messages.append(req)
        return WireResponse(status=200, chunks=(encode_json_bytes({"id": "msg-out"}),))

    if event_kind == "dm_message":
        event_data: dict[str, Any] = {
            "id": "m-dm",
            "channel_id": "DM-1",
            "content": "hello in dm",
            "author": {"id": "U_DM", "bot": False},
        }
    elif event_kind == "thread_message":
        event_data = {
            "id": "m-th",
            "channel_id": "TH-1",
            "channel_type": 11,
            "guild_id": "G1",
            "content": "thread question",
            "author": {"id": "U_TH", "bot": False},
        }
    else:
        event_data = {
            "id": "m-ch",
            "channel_id": "C-PUB",
            "guild_id": "G1",
            "content": "random guild message",
            "author": {"id": "U_CH", "bot": False},
        }

    frames = [
        encode_json({"op": 10, "d": {"heartbeat_interval": 50}}),
        encode_json({"op": 0, "s": 1, "t": "MESSAGE_CREATE", "d": event_data}),
    ]
    fake_ws = _FakeGatewayWebSocket(frames)
    runtime = AgentRuntime(
        agent=Agent(name="Helper"),
        model_provider=DummyMockModel([ModelDelta(event_type="delta", text="Gateway reply")]),
    )
    router = BotRouter(runtime, session_store=MemorySessionStore())

    async with WireServer(handler) as server:
        client = AsyncHttpClient(follow_redirects=False, trust_env=False)
        adapter = DiscordBotAdapter(
            _make_discord_config(pub_hex, api_base_url=server.url, bot_token="test-token-placeholder"),
            client=client,
            ws_factory=lambda _url: fake_ws,
        )
        try:
            await adapter.run_dev_loop(router)
            if expected_posted:
                assert len(posted_messages) == 1
                assert posted_messages[0].target == expected_target
                assert decode_json(posted_messages[0].body)["content"] == "Gateway reply"
            else:
                assert posted_messages == []

            await adapter.send_followup("tok-fu", BotResponse(text="Extra follow-up", ephemeral=True))
            followup_req = posted_messages[-1]
            assert followup_req.method == "POST"
            assert followup_req.target == "/webhooks/app-12345/tok-fu"
            assert decode_json(followup_req.body) == {"content": "Extra follow-up", "flags": 64}
        finally:
            await adapter.aclose()
            client.close()


@pytest.mark.parametrize(
    ("timestamp", "expected_valid"),
    [
        ("1700000000", True),
        ("1700000299", True),
        ("1699999699", False),
        ("1700000301", False),
        ("not-an-int", False),
        ("1700000000.5", False),
        ("", False),
    ],
)
async def test_discord_verify_request_replay_timestamp_window(timestamp: str, expected_valid: bool) -> None:
    """Discord verify_request strictly parses integer timestamps and enforces the replay tolerance window."""
    priv_key, pub_hex = _make_ed25519_pair()
    adapter = DiscordBotAdapter(_make_discord_config(pub_hex), clock=lambda: 1700000000.0)
    body = encode_json_bytes({"type": 1})
    headers = _sign_discord_payload(priv_key, body, timestamp=timestamp)
    assert await adapter.verify_request(headers, body) is expected_valid


async def test_discord_deferred_error_sends_generic_message_without_leaking_exception() -> None:
    """Deferred Discord command failures reply with a generic user-safe error string."""
    priv_key, pub_hex = _make_ed25519_pair()
    sent_bodies: list[dict[str, Any]] = []

    class _ExplodingRouter:
        async def handle_message(self, *_args: Any, **_kwargs: Any) -> BotResponse:
            raise RuntimeError("secret-db-password-leak")

    def handler(req: WireRequest) -> WireResponse:
        sent_bodies.append(decode_json(req.body))
        return WireResponse(status=200, chunks=(b"{}",))

    client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        async with WireServer(handler) as server:
            adapter = DiscordBotAdapter(
                _make_discord_config(pub_hex, api_base_url=server.url, defer_agent_turns=True),
                client=client,
                clock=lambda: 1700000000.0,
            )
            payload = {
                "type": 2,
                "token": "tok-err",
                "guild_id": "G1",
                "channel_id": "C1",
                "member": {"user": {"id": "U1"}},
                "data": {"name": "ask", "options": [{"name": "prompt", "value": "hi"}]},
            }
            body = encode_json_bytes(payload)
            headers = _sign_discord_payload(priv_key, body, timestamp="1700000000")
            router: Any = _ExplodingRouter()
            resp = await adapter.handle_webhook(headers, body, router)
            assert resp.status_code == 200
            await adapter.drain_pending()
            assert len(sent_bodies) == 1
            assert sent_bodies[0]["content"] == "Request failed. Please try again."
            assert "secret-db-password-leak" not in sent_bodies[0]["content"]
    finally:
        await adapter.aclose()
        client.close()


async def test_discord_webhook_deduplicates_replayed_interaction_id() -> None:
    """DiscordBotAdapter deduplicates replayed non-PING interaction IDs without re-invoking router."""
    priv_key, pub_hex = _make_ed25519_pair()
    calls = 0

    class _CountingRouter:
        async def handle_message(self, *_args: Any, **_kwargs: Any) -> BotResponse:
            nonlocal calls
            calls += 1
            return BotResponse(text="first-run")

    adapter = DiscordBotAdapter(
        _make_discord_config(pub_hex, defer_agent_turns=False),
        clock=lambda: 1700000000.0,
    )
    payload = {
        "id": "int-replay-1",
        "type": 2,
        "token": "tok-replay",
        "guild_id": "G1",
        "channel_id": "C1",
        "member": {"user": {"id": "U1"}},
        "data": {"name": "ask", "options": [{"name": "prompt", "value": "hi"}]},
    }
    body = encode_json_bytes(payload)
    headers = _sign_discord_payload(priv_key, body, timestamp="1700000000")
    router: Any = _CountingRouter()
    try:
        first = await adapter.handle_webhook(headers, body, router)
        second = await adapter.handle_webhook(headers, body, router)
    finally:
        await adapter.aclose()

    assert first.status_code == 200
    assert decode_json(first.body)["type"] == 4
    assert second.status_code == 200
    assert decode_json(second.body) == {"ok": True, "duplicate": True}
    assert calls == 1


async def test_discord_replay_dedup_preserves_insertion_timestamp_order_on_duplicate() -> None:
    """Duplicate replay hits do not reorder _seen_events so expired heads prune cleanly before fresher entries."""
    _, pub_hex = _make_ed25519_pair()
    now_box = [1000.0]
    adapter = DiscordBotAdapter(_make_discord_config(pub_hex), clock=lambda: now_box[0])
    try:
        assert adapter._record_event_id("evt-old") is False
        now_box[0] = 1200.0
        assert adapter._record_event_id("evt-fresh") is False
        now_box[0] = 1250.0
        assert adapter._record_event_id("evt-old") is True
        assert list(adapter._seen_events.keys()) == ["evt-old", "evt-fresh"]

        now_box[0] = 1350.0
        assert adapter._record_event_id("evt-new") is False
        assert "evt-old" not in adapter._seen_events
        assert adapter._record_event_id("evt-fresh") is True
    finally:
        await adapter.aclose()
