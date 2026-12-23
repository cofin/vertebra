"""Unit tests for the circular-import-safe A2A 0.3 compatibility dispatcher."""

import asyncio
import subprocess
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

import pytest
from a2a.types import a2a_pb2 as proto

from vertebra.agent.a2a._v03_compat import V03_REST_OPERATIONS, V03_RPC_METHODS, V03CompatDispatcher, _PrimedV03Stream
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import (
    AgentCapabilities,
    AgentCard,
    Artifact,
    Message,
    TaskStatus,
    TextPart,
)
from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ARequestHandler
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.utils.serializers import decode_json, encode_json_bytes


def _dual_version_interfaces(_headers: Mapping[str, str]) -> Sequence[proto.AgentInterface]:
    return (
        proto.AgentInterface(
            url="https://agents.example.test/a2a",
            protocol_binding="JSONRPC",
            protocol_version="1.0",
        ),
        proto.AgentInterface(
            url="https://agents.example.test/a2a/v03",
            protocol_binding="JSONRPC",
            protocol_version="0.3.0",
        ),
    )


def _agent_card(name: str, *, streaming: bool = True, push: bool = True) -> AgentCard:
    return AgentCard(
        name=name,
        description=f"{name} description",
        version="1.0.0",
        capabilities=AgentCapabilities(
            streaming=streaming,
            push_notifications=push,
            extended_card=True,
        ),
    )


def _caller() -> AgentContext:
    return AgentContext(CallerIdentity(user_id="alice", tenant_id="tenant-a"))


def _rpc_body(request_id: str | int, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
    if params is not None:
        body["params"] = params
    return body


def _v03_rpc_message(message_id: str, text: str = "hello") -> dict[str, Any]:
    return {
        "messageId": message_id,
        "role": "user",
        "parts": [{"kind": "text", "text": text}],
    }


def _v03_rest_message(message_id: str, text: str = "hello") -> dict[str, Any]:
    return {
        "message": {
            "messageId": message_id,
            "role": "ROLE_USER",
            "content": [{"text": text}],
        }
    }


def _parse_sse_data_frames(chunks: list[bytes]) -> list[dict[str, Any]]:
    payloads: list[dict[str, Any]] = []
    for raw in b"".join(chunks).split(b"\n\n"):
        if not raw.strip():
            continue
        data_lines = [line[5:].lstrip() for line in raw.decode("utf-8").splitlines() if line.startswith("data:")]
        if data_lines:
            payloads.append(decode_json("\n".join(data_lines).encode("utf-8")))
    return payloads


def _make_service(
    *,
    enable_streaming: bool = True,
    enable_push: bool = True,
    gate: asyncio.Event | None = None,
) -> tuple[A2AService, A2ARequestHandler, V03CompatDispatcher]:
    async def execute(
        message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        if gate is not None:
            await gate.wait()
        reply = Message(
            message_id=f"reply-{message.message_id}",
            role="agent",
            parts=(TextPart(text="done"),),
        )
        return TaskStatus(state="completed", message=reply), ()

    config = A2AConfig(
        agent_card=_agent_card("public-agent", streaming=enable_streaming, push=enable_push),
        extended_card=_agent_card("extended-agent", streaming=enable_streaming, push=enable_push),
        enable_streaming=enable_streaming,
        enable_push_notifications=enable_push,
        allow_insecure_webhooks=True,
    )
    service = A2AService(config=config, executor=execute)
    handler = A2ARequestHandler(service, resolve_interfaces=_dual_version_interfaces)
    return service, handler, V03CompatDispatcher(handler)


def test_v03_compat_imports_cleanly_in_fresh_subprocess() -> None:
    """Import ``_v03_compat`` without loading Starlette adapters or ``a2a.server.routes``."""
    script = (
        "import sys; "
        "import vertebra.agent.a2a._v03_compat; "
        "forbidden = ('a2a.compat.v0_3.rest_adapter', 'a2a.compat.v0_3.jsonrpc_adapter', 'a2a.server.routes'); "
        "loaded = [name for name in forbidden if name in sys.modules]; "
        "assert not loaded, f'unexpected modules imported: {loaded}'"
    )
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def test_v03_compat_exports_expected_method_and_operation_sets() -> None:
    """Expose all 11 JSON-RPC methods and 10 HTTP+JSON REST operations for A2A 0.3."""
    assert len(V03_RPC_METHODS) == 11
    assert len(V03_REST_OPERATIONS) == 10
    assert "agent/getAuthenticatedExtendedCard" in V03_RPC_METHODS
    assert "agent/authenticatedExtendedCard" in V03_RPC_METHODS
    assert "GetExtendedAgentCard" in V03_REST_OPERATIONS


async def test_v03_rpc_round_trip_unary_and_push_crud() -> None:
    """Dispatch JSON-RPC 0.3 send, get, push config CRUD, and delete null result semantics."""
    service, _handler, dispatcher = _make_service()
    try:
        caller = _caller()
        headers = {"A2A-Version": "0.3"}
        extra = {"X-Trace-Id": "trace-1"}

        send_req = _rpc_body(1, "message/send", {"message": _v03_rpc_message("rpc-m1"), "tenant": "tenant-a"})
        status, resp_headers, body = await dispatcher.handle_rpc(
            1, False, "message/send", send_req, headers, caller, "", frozenset(), extra
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert resp_headers["Content-Type"] == "application/json"
        assert resp_headers["X-Trace-Id"] == "trace-1"
        assert isinstance(body, bytes)
        send_payload = decode_json(body)
        assert send_payload["jsonrpc"] == "2.0"
        assert send_payload["id"] == 1
        task_id = send_payload["result"]["id"]

        get_req = _rpc_body(2, "tasks/get", {"id": task_id, "historyLength": 1})
        status, resp_headers, body = await dispatcher.handle_rpc(
            2, False, "tasks/get", get_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(body, bytes)
        get_payload = decode_json(body)
        assert get_payload["result"]["id"] == task_id

        set_req = _rpc_body(
            3,
            "tasks/pushNotificationConfig/set",
            {
                "taskId": task_id,
                "pushNotificationConfig": {
                    "id": "cfg-1",
                    "url": "https://127.0.0.1/webhook",
                    "token": "test-token-placeholder",
                },
            },
        )
        status, resp_headers, body = await dispatcher.handle_rpc(
            3, False, "tasks/pushNotificationConfig/set", set_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(body, bytes)
        assert decode_json(body)["result"]["pushNotificationConfig"]["id"] == "cfg-1"

        get_cfg_req = _rpc_body(
            4, "tasks/pushNotificationConfig/get", {"id": task_id, "pushNotificationConfigId": "cfg-1"}
        )
        status, _hdrs, body = await dispatcher.handle_rpc(
            4, False, "tasks/pushNotificationConfig/get", get_cfg_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert isinstance(body, bytes)
        assert decode_json(body)["result"]["pushNotificationConfig"]["url"] == "https://127.0.0.1/webhook"

        list_cfg_req = _rpc_body(5, "tasks/pushNotificationConfig/list", {"id": task_id})
        status, _hdrs, body = await dispatcher.handle_rpc(
            5, False, "tasks/pushNotificationConfig/list", list_cfg_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert isinstance(body, bytes)
        listed = decode_json(body)["result"]
        assert isinstance(listed, list)
        assert len(listed) == 1

        del_cfg_req = _rpc_body(
            6, "tasks/pushNotificationConfig/delete", {"id": task_id, "pushNotificationConfigId": "cfg-1"}
        )
        status, resp_headers, body = await dispatcher.handle_rpc(
            6, False, "tasks/pushNotificationConfig/delete", del_cfg_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(body, bytes)
        assert b'"result":null' in body
        del_payload = decode_json(body)
        assert "result" in del_payload
        assert del_payload["result"] is None
    finally:
        await service.aclose()


@pytest.mark.parametrize("method", ["agent/getAuthenticatedExtendedCard", "agent/authenticatedExtendedCard"])
async def test_v03_rpc_extended_card_aliases(method: str) -> None:
    """Resolve both v0.3 extended card method names through ``RequestHandler03``."""
    service, _handler, dispatcher = _make_service()
    try:
        raw_body = _rpc_body("card-1", method)
        status, resp_headers, body = await dispatcher.handle_rpc(
            "card-1", False, method, raw_body, {"A2A-Version": "0.3"}, _caller(), "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(body, bytes)
        payload = decode_json(body)
        assert payload["id"] == "card-1"
        assert payload["result"]["name"] == "extended-agent"
        assert payload["result"]["protocolVersion"] == "0.3.0"
    finally:
        await service.aclose()


async def test_v03_rpc_streaming_resubscribe_cancel_and_notifications() -> None:
    """Stream SSE JSON-RPC envelopes, resubscribe, cancel active tasks, and suppress notification bodies."""
    gate = asyncio.Event()
    service, _handler, dispatcher = _make_service(gate=gate)
    try:
        caller = _caller()
        headers = {"A2A-Version": "0.3"}

        stream_req = _rpc_body("s-1", "message/stream", {"message": _v03_rpc_message("rpc-stream-1")})
        status, resp_headers, body = await dispatcher.handle_rpc(
            "s-1", False, "message/stream", stream_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "text/event-stream"
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(body, AsyncIterator)
        first_chunk = await anext(body)
        first_frames = _parse_sse_data_frames([first_chunk])
        assert len(first_frames) == 1
        assert first_frames[0]["jsonrpc"] == "2.0"
        assert first_frames[0]["id"] == "s-1"
        task_id = first_frames[0]["result"]["id"]

        resub_req = _rpc_body("s-2", "tasks/resubscribe", {"id": task_id})
        status, resp_headers, resub_body = await dispatcher.handle_rpc(
            "s-2", False, "tasks/resubscribe", resub_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "text/event-stream"
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(resub_body, AsyncIterator)
        resub_first = _parse_sse_data_frames([await anext(resub_body)])
        assert resub_first[0]["id"] == "s-2"
        assert resub_first[0]["result"]["id"] == task_id

        cancel_req = _rpc_body("c-1", "tasks/cancel", {"id": task_id})
        status, resp_headers, cancel_body = await dispatcher.handle_rpc(
            "c-1", False, "tasks/cancel", cancel_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(cancel_body, bytes)
        assert decode_json(cancel_body)["result"]["status"]["state"] == "canceled"

        rest_chunks = [chunk async for chunk in body]
        assert rest_chunks is not None
        resub_rest = [chunk async for chunk in resub_body]
        assert resub_rest is not None

        notify_req = _rpc_body("n-1", "message/stream", {"message": _v03_rpc_message("rpc-notify-stream")})
        status, resp_headers, notify_body = await dispatcher.handle_rpc(
            None, True, "message/stream", notify_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 204
        assert resp_headers["A2A-Version"] == "0.3"
        assert notify_body == b""

        gate.set()
        notify_send_req = _rpc_body("n-2", "message/send", {"message": _v03_rpc_message("rpc-notify-send")})
        status, resp_headers, notify_send_body = await dispatcher.handle_rpc(
            None, True, "message/send", notify_send_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 204
        assert resp_headers["A2A-Version"] == "0.3"
        assert notify_send_body == b""
    finally:
        gate.set()
        await service.aclose()


async def test_v03_rest_round_trip_all_operations() -> None:
    """Exercise all 10 HTTP+JSON 0.3 REST operations through ``V03CompatDispatcher.handle_rest``."""
    gate = asyncio.Event()
    service, _handler, dispatcher = _make_service(gate=gate)
    try:
        caller = _caller()
        headers = {"A2A-Version": "0.3", "Content-Type": "application/json"}

        status, resp_headers, body = await dispatcher.handle_rest(
            "SendStreamingMessage",
            headers,
            encode_json_bytes(_v03_rest_message("rest-stream-1")),
            {},
            {},
            caller,
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "text/event-stream"
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(body, _PrimedV03Stream)
        first_frame = _parse_sse_data_frames([await anext(body)])
        assert len(first_frame) == 1
        task_id = first_frame[0]["task"]["id"]

        status, resp_headers, resub_body = await dispatcher.handle_rest(
            "SubscribeToTask", headers, b"", {"id": task_id}, {}, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "text/event-stream"
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(resub_body, _PrimedV03Stream)
        assert _parse_sse_data_frames([await anext(resub_body)])[0]["task"]["id"] == task_id

        status, resp_headers, get_body = await dispatcher.handle_rest(
            "GetTask", headers, b"", {"id": task_id}, {"historyLength": "1"}, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(get_body, bytes)
        assert decode_json(get_body)["id"] == task_id

        status, resp_headers, bad_hist = await dispatcher.handle_rest(
            "GetTask", headers, b"", {"id": task_id}, {"historyLength": "abc"}, caller, "tenant-a", frozenset(), {}
        )
        assert status == 400
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(bad_hist, bytes)
        assert decode_json(bad_hist)["error"]["code"] == 400

        push_body = encode_json_bytes(
            {
                "config": {
                    "name": f"tasks/{task_id}/pushNotificationConfigs/cfg-r1",
                    "pushNotificationConfig": {
                        "id": "cfg-r1",
                        "url": "https://127.0.0.1/webhook",
                        "token": "test-token-placeholder",
                    },
                }
            }
        )
        status, resp_headers, created_cfg = await dispatcher.handle_rest(
            "CreateTaskPushNotificationConfig",
            headers,
            push_body,
            {"id": task_id},
            {},
            caller,
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(created_cfg, bytes)
        assert decode_json(created_cfg)["pushNotificationConfig"]["id"] == "cfg-r1"

        status, _hdrs, got_cfg = await dispatcher.handle_rest(
            "GetTaskPushNotificationConfig",
            headers,
            b"",
            {"id": task_id, "push_id": "cfg-r1"},
            {},
            caller,
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert isinstance(got_cfg, bytes)
        assert decode_json(got_cfg)["pushNotificationConfig"]["url"] == "https://127.0.0.1/webhook"

        status, _hdrs, list_cfg = await dispatcher.handle_rest(
            "ListTaskPushNotificationConfigs", headers, b"", {"id": task_id}, {}, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert isinstance(list_cfg, bytes)
        assert len(decode_json(list_cfg)["configs"]) == 1

        status, _hdrs, del_cfg = await dispatcher.handle_rest(
            "DeleteTaskPushNotificationConfig",
            headers,
            b"",
            {"id": task_id, "push_id": "cfg-r1"},
            {},
            caller,
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert isinstance(del_cfg, bytes)
        assert decode_json(del_cfg) == {}

        status, resp_headers, cancel_body = await dispatcher.handle_rest(
            "CancelTask", headers, b"", {"id": task_id}, {}, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(cancel_body, bytes)
        assert decode_json(cancel_body)["status"]["state"] == "TASK_STATE_CANCELLED"

        await body.aclose()
        await resub_body.aclose()

        gate.set()
        status, resp_headers, send_body = await dispatcher.handle_rest(
            "SendMessage",
            headers,
            encode_json_bytes(_v03_rest_message("rest-unary-1")),
            {},
            {},
            caller,
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(send_body, bytes)
        assert "task" in decode_json(send_body)

        status, resp_headers, card_body = await dispatcher.handle_rest(
            "GetExtendedAgentCard", headers, b"", {}, {}, caller, "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(card_body, bytes)
        assert decode_json(card_body)["name"] == "extended-agent"
    finally:
        gate.set()
        await service.aclose()


@pytest.mark.parametrize(
    ("method", "raw_body", "headers", "expected_code"),
    [
        (
            "message/send",
            _rpc_body(1, "message/send", {"message": _v03_rpc_message("err-ver")}),
            {"A2A-Version": "1.0"},
            -32009,
        ),
        (
            "message/stream",
            _rpc_body(2, "message/stream", {"message": _v03_rpc_message("err-stream-ver")}),
            {"A2A-Version": "1.0"},
            -32009,
        ),
        ("tasks/unknown", _rpc_body(3, "tasks/unknown", {}), {"A2A-Version": "0.3"}, -32601),
        ("message/send", _rpc_body(4, "message/send", {"message": "not-a-dict"}), {"A2A-Version": "0.3"}, -32602),
        ("message/stream", _rpc_body(5, "message/stream", {"message": "not-a-dict"}), {"A2A-Version": "0.3"}, -32602),
    ],
)
async def test_v03_rpc_error_and_pre_stream_rejections(
    method: str,
    raw_body: dict[str, Any],
    headers: dict[str, str],
    expected_code: int,
) -> None:
    """Return structured JSON-RPC errors before opening SSE streams."""
    service, _handler, dispatcher = _make_service()
    try:
        status, resp_headers, body = await dispatcher.handle_rpc(
            raw_body["id"], False, method, raw_body, headers, _caller(), "tenant-a", frozenset(), {}
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "application/json"
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(body, bytes)
        assert decode_json(body)["error"]["code"] == expected_code
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    ("operation", "headers", "body", "expected_status"),
    [
        (
            "SendMessage",
            {"A2A-Version": "1.0", "Content-Type": "application/json"},
            encode_json_bytes(_v03_rest_message("rest-err-ver")),
            400,
        ),
        (
            "SendStreamingMessage",
            {"A2A-Version": "1.0", "Content-Type": "application/json"},
            encode_json_bytes(_v03_rest_message("rest-stream-ver")),
            400,
        ),
        (
            "SendMessage",
            {"A2A-Version": "0.3", "Content-Type": "text/plain"},
            b'{"message":{}}',
            400,
        ),
        (
            "SendStreamingMessage",
            {"A2A-Version": "0.3", "Content-Type": "application/json"},
            b"{invalid-json",
            400,
        ),
        ("UnknownOp", {"A2A-Version": "0.3"}, b"", 404),
    ],
)
async def test_v03_rest_error_and_pre_stream_rejections(
    operation: str,
    headers: dict[str, str],
    body: bytes,
    expected_status: int,
) -> None:
    """Return REST error payloads with ``A2A-Version: 0.3`` before opening SSE streams."""
    service, _handler, dispatcher = _make_service()
    try:
        status, resp_headers, resp_body = await dispatcher.handle_rest(
            operation, headers, body, {}, {}, _caller(), "tenant-a", frozenset(), {}
        )
        assert status == expected_status
        assert resp_headers["Content-Type"] == "application/json"
        assert resp_headers["A2A-Version"] == "0.3"
        assert isinstance(resp_body, bytes)
        assert decode_json(resp_body)["error"]["code"] == expected_status
    finally:
        await service.aclose()


async def test_v03_pre_stream_rejects_disabled_streaming_and_missing_extension() -> None:
    """Reject streaming calls before SSE headers when streaming is disabled or extensions are missing."""
    disabled_service, _h1, disabled_dispatcher = _make_service(enable_streaming=False)
    try:
        status, resp_headers, body = await disabled_dispatcher.handle_rpc(
            "ds-1",
            False,
            "message/stream",
            _rpc_body("ds-1", "message/stream", {"message": _v03_rpc_message("ds-m1")}),
            {"A2A-Version": "0.3"},
            _caller(),
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "application/json"
        assert isinstance(body, bytes)
        assert decode_json(body)["error"]["code"] == -32004

        status, resp_headers, rest_body = await disabled_dispatcher.handle_rest(
            "SendStreamingMessage",
            {"A2A-Version": "0.3", "Content-Type": "application/json"},
            encode_json_bytes(_v03_rest_message("ds-m2")),
            {},
            {},
            _caller(),
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 400
        assert resp_headers["Content-Type"] == "application/json"
        assert isinstance(rest_body, bytes)
        assert decode_json(rest_body)["error"]["code"] == 400
    finally:
        await disabled_service.aclose()

    ext_options = A2ABindingsConfig(
        card_template=proto.AgentCard(
            capabilities=proto.AgentCapabilities(
                streaming=True,
                extensions=[proto.AgentExtension(uri="https://example.test/ext", required=True)],
            )
        )
    )
    ext_service = A2AService(config=A2AConfig(agent_card=_agent_card("ext-agent")))
    try:
        ext_dispatcher = V03CompatDispatcher(
            A2ARequestHandler(ext_service, ext_options, resolve_interfaces=_dual_version_interfaces)
        )
        status, resp_headers, body = await ext_dispatcher.handle_rpc(
            "ext-1",
            False,
            "message/stream",
            _rpc_body("ext-1", "message/stream", {"message": _v03_rpc_message("ext-m1")}),
            {"A2A-Version": "0.3"},
            _caller(),
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "application/json"
        assert isinstance(body, bytes)
        assert decode_json(body)["error"]["code"] == -32008
    finally:
        await ext_service.aclose()


async def test_v03_unconsumed_primed_stream_closes_cleanly() -> None:
    """Close unconsumed RPC and REST primed streams without reading any frames."""
    gate = asyncio.Event()
    service, _handler, dispatcher = _make_service(gate=gate)
    try:
        status, resp_headers, rpc_stream = await dispatcher.handle_rpc(
            "uc-1",
            False,
            "message/stream",
            _rpc_body("uc-1", "message/stream", {"message": _v03_rpc_message("uc-rpc")}),
            {"A2A-Version": "0.3"},
            _caller(),
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "text/event-stream"
        assert isinstance(rpc_stream, _PrimedV03Stream)
        await rpc_stream.aclose()
        await rpc_stream.aclose()
        with pytest.raises(StopAsyncIteration):
            await anext(rpc_stream)

        status, resp_headers, rest_stream = await dispatcher.handle_rest(
            "SendStreamingMessage",
            {"A2A-Version": "0.3", "Content-Type": "application/json"},
            encode_json_bytes(_v03_rest_message("uc-rest")),
            {},
            {},
            _caller(),
            "tenant-a",
            frozenset(),
            {},
        )
        assert status == 200
        assert resp_headers["Content-Type"] == "text/event-stream"
        assert isinstance(rest_stream, _PrimedV03Stream)
        await rest_stream.aclose()
        with pytest.raises(StopAsyncIteration):
            await anext(rest_stream)
    finally:
        gate.set()
        await service.aclose()
