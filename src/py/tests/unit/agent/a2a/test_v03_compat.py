"""Unit tests for the circular-import-safe A2A 0.3 compatibility dispatcher."""

import asyncio
import subprocess
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

import pytest
from a2a.types import a2a_pb2 as proto
from a2a.utils.errors import InvalidParamsError
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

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
from vertebra.agent.a2a.sdk import AGENT_CONTEXT, A2ABindingsConfig, A2ARequestHandler
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    LoweredHeaders,
    bind_agent_context,
    reset_agent_context,
)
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

        async with asyncio.timeout(2):
            rest_chunks = [chunk async for chunk in body]
            resub_rest = [chunk async for chunk in resub_body]
        rest_frames = _parse_sse_data_frames(rest_chunks)
        resub_frames = _parse_sse_data_frames(resub_rest)
        assert rest_frames
        assert resub_frames
        assert all(frame["jsonrpc"] == "2.0" and frame["id"] == "s-1" for frame in rest_frames)
        assert all(frame["jsonrpc"] == "2.0" and frame["id"] == "s-2" for frame in resub_frames)
        assert rest_frames[-1]["result"]["kind"] == "status-update"
        assert rest_frames[-1]["result"]["status"]["state"] == "canceled"
        assert resub_frames[-1]["result"]["kind"] == "status-update"
        assert resub_frames[-1]["result"]["status"]["state"] == "canceled"

        notify_req = _rpc_body("n-1", "message/stream", {"message": _v03_rpc_message("rpc-notify-stream")})
        status, resp_headers, notify_body = await dispatcher.handle_rpc(
            None, True, "message/stream", notify_req, headers, caller, "tenant-a", frozenset(), {}
        )
        assert status == 204
        assert resp_headers["A2A-Version"] == "0.3"
        assert notify_body == b""
        assert any(
            msg.message_id == "rpc-notify-stream"
            for task in service.list_tasks(caller, tenant="tenant-a").tasks
            for msg in task.history
        )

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


@pytest.mark.parametrize("method", ["message/send", "message/stream"])
@pytest.mark.parametrize("mode", ["notification", "id_null"])
async def test_v03_rpc_notification_and_id_null_preserve_semantics(method: str, mode: str) -> None:
    """Accept missing or null JSON-RPC IDs across v0.3 models, preserving null and starting stream notifications."""
    started = asyncio.Event()
    gate = asyncio.Event()

    async def execute(
        message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        started.set()
        await gate.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(
        config=A2AConfig(agent_card=_agent_card("notify-agent")),
        executor=execute,
    )
    dispatcher = V03CompatDispatcher(A2ARequestHandler(service, resolve_interfaces=_dual_version_interfaces))
    try:
        caller = _caller()
        headers = {"A2A-Version": "0.3"}
        raw_body: dict[str, Any] = {
            "jsonrpc": "2.0",
            "method": method,
            "params": {"message": _v03_rpc_message(f"{method}-{mode}")},
        }
        if mode == "id_null":
            raw_body["id"] = None
            notification = False
        else:
            notification = True
        if method == "message/send":
            gate.set()
        status, resp_headers, body = await dispatcher.handle_rpc(
            None, notification, method, raw_body, headers, caller, "tenant-a", frozenset(), {}
        )
        assert resp_headers["A2A-Version"] == "0.3"
        if notification:
            assert status == 204
            assert body == b""
            async with asyncio.timeout(2):
                await started.wait()
            gate.set()
        else:
            assert status == 200
            if method == "message/stream":
                assert isinstance(body, _PrimedV03Stream)
                first_chunk = await anext(body)
                assert b'"id":null' in first_chunk
                payload = _parse_sse_data_frames([first_chunk])[0]
                assert "id" in payload and payload["id"] is None
                gate.set()
                async with asyncio.timeout(2):
                    _ = [chunk async for chunk in body]
            else:
                assert isinstance(body, bytes)
                assert b'"id":null' in body
                payload = decode_json(body)
                assert "id" in payload and payload["id"] is None
    finally:
        gate.set()
        await service.aclose()


@pytest.mark.parametrize(
    ("param_tenant", "header_tenant", "expected_code"),
    [
        ("tenant-b", "tenant-a", -32602),
        ("  tenant-b  ", "tenant-a", -32602),
        ("   ", "tenant-a", None),
        ("  tenant-a  ", "tenant-b", None),
    ],
)
async def test_v03_rpc_tenant_precedence_prefers_payload_over_header(
    param_tenant: str,
    header_tenant: str,
    expected_code: int | None,
) -> None:
    """Authorize stripped params.tenant ahead of header tenant, falling back only when blank."""
    service, _handler, dispatcher = _make_service()
    try:
        raw_body = _rpc_body(
            "t-1",
            "message/send",
            {"message": _v03_rpc_message("tenant-check"), "tenant": param_tenant},
        )
        status, _resp_headers, body = await dispatcher.handle_rpc(
            "t-1",
            False,
            "message/send",
            raw_body,
            {"A2A-Version": "0.3"},
            _caller(),
            header_tenant,
            frozenset(),
            {},
        )
        assert status == 200 and isinstance(body, bytes)
        payload = decode_json(body)
        if expected_code is not None:
            assert payload["error"]["code"] == expected_code
        else:
            assert "result" in payload
    finally:
        await service.aclose()


@pytest.mark.parametrize("kind", ["rpc_send", "rpc_sub", "rest_send", "rest_sub"])
async def test_v03_primed_stream_aclose_tears_down_watcher_and_spans_synchronously(kind: str) -> None:
    """Awaiting _PrimedV03Stream.aclose() immediately removes watchers and finishes RPC and OTel spans."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    gate = asyncio.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await gate.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(
        config=A2AConfig(agent_card=_agent_card("teardown-agent")),
        executor=execute,
    )
    handler = A2ARequestHandler(
        service,
        A2ABindingsConfig(enable_otel_plugin=True, otel_tracer_provider=provider),
        resolve_interfaces=_dual_version_interfaces,
    )
    dispatcher = V03CompatDispatcher(handler)
    caller = _caller()
    try:
        if kind in ("rpc_sub", "rest_sub"):
            seed_status, _, seed_body = await dispatcher.handle_rpc(
                "seed",
                False,
                "message/stream",
                _rpc_body("seed", "message/stream", {"message": _v03_rpc_message(f"seed-{kind}")}),
                {"A2A-Version": "0.3"},
                caller,
                "tenant-a",
                frozenset(),
                {},
            )
            assert seed_status == 200 and isinstance(seed_body, _PrimedV03Stream)
            task_id = _parse_sse_data_frames([await anext(seed_body)])[0]["result"]["id"]
            await seed_body.aclose()
            service.telemetry.span_exporter.drain_spans()
            exporter.clear()

        if kind == "rpc_send":
            status, _, stream = await dispatcher.handle_rpc(
                "td-1",
                False,
                "message/stream",
                _rpc_body("td-1", "message/stream", {"message": _v03_rpc_message("td-rpc")}),
                {"A2A-Version": "0.3"},
                caller,
                "tenant-a",
                frozenset(),
                {},
            )
        elif kind == "rpc_sub":
            status, _, stream = await dispatcher.handle_rpc(
                "td-2",
                False,
                "tasks/resubscribe",
                _rpc_body("td-2", "tasks/resubscribe", {"id": task_id}),
                {"A2A-Version": "0.3"},
                caller,
                "tenant-a",
                frozenset(),
                {},
            )
        elif kind == "rest_send":
            status, _, stream = await dispatcher.handle_rest(
                "SendStreamingMessage",
                {"A2A-Version": "0.3", "Content-Type": "application/json"},
                encode_json_bytes(_v03_rest_message("td-rest")),
                {},
                {},
                caller,
                "tenant-a",
                frozenset(),
                {},
            )
        else:
            status, _, stream = await dispatcher.handle_rest(
                "SubscribeToTask",
                {"A2A-Version": "0.3"},
                b"",
                {"id": task_id},
                {},
                caller,
                "tenant-a",
                frozenset(),
                {},
            )

        assert status == 200 and isinstance(stream, _PrimedV03Stream)
        assert len(service.stream_broker.active_stream_ids()) == 1
        assert not service.telemetry.span_exporter.get_spans()
        assert exporter.get_finished_spans() == ()

        await stream.aclose()

        assert service.stream_broker.active_stream_ids() == ()
        assert len(service.telemetry.span_exporter.get_spans()) == 1
        assert len(exporter.get_finished_spans()) == 1
    finally:
        gate.set()
        await service.aclose()
        provider.shutdown()


@pytest.mark.parametrize("kind", ["rpc", "rest"])
async def test_v03_stream_unexpected_error_logs_error_level(
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log unexpected non-protocol v0.3 stream exceptions at ERROR level with exc_info."""
    service, _handler, dispatcher = _make_service()
    try:

        async def broken_rpc(_method: str, _req: Any, _req_id: Any, _ctx: Any) -> AsyncIterator[dict[str, Any]]:
            yield {"jsonrpc": "2.0", "id": "e-1", "result": {}}
            raise RuntimeError("boom-stream")

        async def broken_rest(_op: str, _req: Any, _ctx: Any) -> AsyncIterator[dict[str, Any]]:
            yield {"task": {"id": "t-1"}}
            raise RuntimeError("boom-stream")

        monkeypatch.setattr(dispatcher, "_stream_rpc_events", broken_rpc)
        monkeypatch.setattr(dispatcher, "_stream_rest_events", broken_rest)
        caplog.set_level("ERROR", logger="vertebra.agent.a2a._v03_compat")

        if kind == "rpc":
            status, _, stream = await dispatcher.handle_rpc(
                "e-1",
                False,
                "message/stream",
                _rpc_body("e-1", "message/stream", {"message": _v03_rpc_message("err-rpc")}),
                {"A2A-Version": "0.3"},
                _caller(),
                "tenant-a",
                frozenset(),
                {},
            )
        else:
            status, _, stream = await dispatcher.handle_rest(
                "SendStreamingMessage",
                {"A2A-Version": "0.3", "Content-Type": "application/json"},
                encode_json_bytes(_v03_rest_message("err-rest")),
                {},
                {},
                _caller(),
                "tenant-a",
                frozenset(),
                {},
            )
        assert status == 200 and isinstance(stream, _PrimedV03Stream)
        await anext(stream)
        error_chunk = await anext(stream)
        assert b"boom-stream" not in error_chunk
        assert any(
            record.levelname == "ERROR"
            and record.getMessage() == "A2A 0.3 stream failed"
            and record.exc_info is not None
            for record in caplog.records
        )

        caplog.clear()

        async def protocol_error_rpc(_method: str, _req: Any, _req_id: Any, _ctx: Any) -> AsyncIterator[dict[str, Any]]:
            yield {"jsonrpc": "2.0", "id": "e-2", "result": {}}
            raise InvalidParamsError("bad param")

        monkeypatch.setattr(dispatcher, "_stream_rpc_events", protocol_error_rpc)
        _, _, proto_stream = await dispatcher.handle_rpc(
            "e-2",
            False,
            "message/stream",
            _rpc_body("e-2", "message/stream", {"message": _v03_rpc_message("err-proto")}),
            {"A2A-Version": "0.3"},
            _caller(),
            "tenant-a",
            frozenset(),
            {},
        )
        assert isinstance(proto_stream, _PrimedV03Stream)
        await anext(proto_stream)
        proto_err_chunk = await anext(proto_stream)
        assert b"bad param" in proto_err_chunk
        assert caplog.records == []
    finally:
        await service.aclose()


async def test_v03_build_server_context_normalizes_version_preserves_duplicates_and_uses_ambient_context() -> None:
    """Preserve LoweredHeaders duplicates, normalize valid v0.3 versions, and honor bind_agent_context."""
    service, _handler, dispatcher = _make_service()
    try:
        dup_headers = LoweredHeaders.from_pairs(
            [
                ("A2A-Version", "0.3"),
                ("A2A-Version", "0.3"),
                ("X-Goog-IAP-JWT-Assertion", "tok-1"),
                ("X-Goog-IAP-JWT-Assertion", "tok-2"),
            ]
        )
        ctx_dup = dispatcher.build_server_context(dup_headers, None, "HTTP+JSON", "", frozenset())
        assert isinstance(ctx_dup.state["headers"], LoweredHeaders)
        assert ctx_dup.state["headers"].duplicates == frozenset({"a2a-version", "x-goog-iap-jwt-assertion"})

        ctx_multi = dispatcher.build_server_context(
            {"A2A-Version": "0.3, 0.3.0", "X-Custom": "v"}, None, "HTTP+JSON", "", frozenset()
        )
        assert ctx_multi.state["headers"]["a2a-version"] == "0.3"
        assert ctx_multi.state["headers"]["x-custom"] == "v"

        ctx_blank = dispatcher.build_server_context({"A2A-Version": "   "}, None, "HTTP+JSON", "", frozenset())
        assert ctx_blank.state["headers"]["a2a-version"] == "0.3"

        ctx_bad = dispatcher.build_server_context({"A2A-Version": "0.3, 1.0"}, None, "HTTP+JSON", "", frozenset())
        assert ctx_bad.state["headers"]["a2a-version"] == "0.3, 1.0"

        caller = _caller()
        token = bind_agent_context(caller)
        try:
            ctx_ambient = dispatcher.build_server_context({"A2A-Version": "0.3"}, None, "HTTP+JSON", "", frozenset())
            assert ctx_ambient.state[AGENT_CONTEXT] is caller

            status, resp_headers, rest_body = await dispatcher.handle_rest(
                "SendMessage",
                {"A2A-Version": "0.3, 0.3.0", "Content-Type": "application/json"},
                encode_json_bytes(_v03_rest_message("rest-multi-ver")),
                {},
                {},
                None,
                "tenant-a",
                frozenset(),
                {},
            )
            assert status == 200
            assert resp_headers["A2A-Version"] == "0.3"
            assert isinstance(rest_body, bytes)
            task_id = decode_json(rest_body)["task"]["id"]

            status, _, get_body = await dispatcher.handle_rpc(
                "g-1",
                False,
                "tasks/get",
                _rpc_body("g-1", "tasks/get", {"id": task_id}),
                {"A2A-Version": "0.3"},
                None,
                "tenant-a",
                frozenset(),
                {},
            )
            assert status == 200 and isinstance(get_body, bytes)
            assert decode_json(get_body)["result"]["id"] == task_id
        finally:
            reset_agent_context(token)
    finally:
        await service.aclose()
