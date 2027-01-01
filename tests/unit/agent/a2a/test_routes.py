"""Exercise native A2A HTTP wire contracts using official protobuf types."""

import asyncio
import json
import time
from collections.abc import AsyncIterable, Mapping
from typing import Any, cast

import jwt
import pytest
from a2a.types import a2a_pb2 as proto
from cryptography.hazmat.primitives.asymmetric import ec
from google.protobuf.json_format import ParseDict
from jwt.algorithms import ECAlgorithm

from tests.unit.agent._sse import generator_stream
from vertebra._testing import TestResponseSink as _ResponseSink
from vertebra._testing import sse_capture, sse_captured
from vertebra._vertebra import TopicSubscription, drive_native_batch, init_transport
from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, A2AHttpHandler, A2AService, AgentCard
from vertebra.agent.a2a.models import Message, Task, TaskStatus, TaskStatusUpdateEvent, TextPart
from vertebra.agent.a2a.service import streaming, v03
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import IAP_ASSERTION_HEADER, IAP_ISSUER, IapIdentitySource
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.framework import Vertebra
from vertebra.framework.security import RequestPathAudience
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes

headers = {"host": "agent.test", "a2a-version": "1.0.1"}


message = {"message": {"role": "ROLE_USER", "messageId": "m1", "parts": [{"text": "hello"}]}}


def rpc(method: str, params: Mapping[str, object]) -> bytes:
    """Build an A2A 1.0 JSON-RPC request."""
    return encode_json_bytes({"jsonrpc": "2.0", "id": "req", "method": method, "params": dict(params)})


@pytest.mark.parametrize("binding", ["JSONRPC", "HTTP+JSON"])
@pytest.mark.parametrize(
    ("operation", "path"),
    [("SendMessage", "/message:send"), ("SendStreamingMessage", "/message:stream")],
)
async def test_official_http_operations_keep_the_remote_trace(binding: str, operation: str, path: str) -> None:
    """Correlate task spans and isolate telemetry from the stream consumer's context."""
    trace = TraceContext.generate()
    request_headers = {**headers, "traceparent": trace.format()}
    service = A2AService(A2AConfig(path="/rpc"))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        request = {
            "message": {**message["message"], "messageId": operation},
        }
        payload = rpc(operation, request) if binding == "JSONRPC" else encode_json_bytes(request)
        active = TraceContext.current()
        response_status, _, response = await handler.handle_request(
            "POST", "/rpc" if binding == "JSONRPC" else "/rest" + path, request_headers, payload
        )
        assert response_status == 200
        assert TraceContext.current() == active
        if not isinstance(response, bytes):

            async def consume(events: AsyncIterable[bytes]) -> list[bytes]:
                return [event async for event in events]

            assert len(await asyncio.create_task(consume(generator_stream(response)))) >= 2
            assert TraceContext.current() == active
        spans = service.telemetry.span_exporter.drain_spans()
        rpc_span = next((span for span in spans if span.name == f"a2a.rpc.{operation}"), None)
        assert rpc_span is not None
        assert rpc_span.trace_id == trace.trace_id and rpc_span.parent_span_id == trace.span_id
        task_spans = [span for span in spans if span.name == "a2a.task.transition"]
        assert task_spans and all(
            span.trace_id == trace.trace_id and span.parent_span_id == rpc_span.span_id for span in task_spans
        )
    finally:
        await service.aclose()


async def test_official_http_contract_and_caller_scope() -> None:
    """Round-trip between official JSON-RPC and REST with the same caller scope."""
    from a2a.client.card_resolver import parse_agent_card

    service = A2AService(A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="Example")))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest", v03_path="/v03"))
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))
        bob = AgentContext(CallerIdentity(user_id="bob", tenant_id="red", auth_scheme="jwt"))
        status, metadata, payload = await handler.handle_request("GET", "/card", headers, b"")
        assert status == 200 and isinstance(payload, bytes)
        card_document = decode_json(payload)
        assert card_document["skills"] == []
        assert card_document["version"] == "1.0"
        assert card_document["protocolVersion"] == "0.3.0"
        assert card_document["url"] == "http://agent.test/rpc"
        assert card_document["preferredTransport"] == "JSONRPC"
        assert card_document["additionalInterfaces"]
        card = parse_agent_card(card_document)
        assert [(item.protocol_binding, item.protocol_version, item.url) for item in card.supported_interfaces] == [
            ("JSONRPC", "1.0", "http://agent.test/rpc"),
            ("HTTP+JSON", "1.0", "http://agent.test/rest"),
            ("JSONRPC", "0.3.0", "http://agent.test/rpc"),
            ("HTTP+JSON", "0.3.0", "http://agent.test/rest"),
        ]
        assert (await handler.handle_request("GET", "/card", {**headers, "if-none-match": metadata["ETag"]}, b""))[
            0
        ] == 304
        status, metadata, payload = await handler.handle_request(
            "POST", "/rpc", headers, rpc("SendMessage", message), alice
        )
        assert status == 200 and metadata["Content-Type"] == "application/json" and isinstance(payload, bytes)
        assert metadata["A2A-Version"] == "1.0"
        response = decode_json(payload)
        assert response["jsonrpc"] == "2.0" and response["id"] == "req"
        task = ParseDict(response["result"], proto.SendMessageResponse()).task
        assert task.status.state == proto.TASK_STATE_COMPLETED

        status, metadata, payload = await handler.handle_request(
            "GET", f"/rest/tasks/{task.id}?historyLength=1", headers, b"", alice
        )
        assert status == 200 and metadata["Content-Type"] == "application/a2a+json" and isinstance(payload, bytes)
        assert metadata["A2A-Version"] == "1.0"
        assert ParseDict(decode_json(payload), proto.Task()).id == task.id
        assert (await handler.handle_request("GET", f"/rest/tasks/{task.id}", headers, b"", bob))[0] == 404
        assert (await handler.handle_request("GET", "/rest/blue/tasks", headers, b"", alice))[0] == 400
        status, _, payload = await handler.handle_request("GET", "/rest/red/tasks", headers, b"", alice)
        assert status == 200 and isinstance(payload, bytes)
        assert [item.id for item in ParseDict(decode_json(payload), proto.ListTasksResponse()).tasks] == [task.id]
        assert (await handler.handle_request("POST", f"/rest/tasks/{task.id}:cancel", headers, b"{}", alice))[0] == 400
        assert (await handler.handle_request("GET", f"/rest/tasks/{task.id}:subscribe", headers, b"", alice))[0] == 400
        status, metadata, payload = await handler.handle_request("POST", "/rest/tasks/missing:subscribe", headers, b"")
        assert status == 404 and metadata["Content-Type"] == "application/a2a+json" and isinstance(payload, bytes)
        assert metadata["A2A-Version"] == "1.0"
        assert decode_json(payload)["error"]["details"][0]["reason"] == "TASK_NOT_FOUND"

        status, metadata, payload = await handler.handle_request("POST", "/rpc", headers, rpc("message/send", message))
        assert status == 200 and metadata["A2A-Version"] == "1.0" and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32601
        v03 = {"message": {"role": "user", "messageId": "v03", "parts": [{"kind": "text", "text": "hello"}]}}
        status, metadata, payload = await handler.handle_request("POST", "/v03", {}, rpc("message/send", v03))
        assert status == 200 and metadata["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert "result" in decode_json(payload)
    finally:
        await service.aclose()


async def test_shared_url_serves_v03_and_v10_jsonrpc_and_rest_without_opt_in() -> None:
    """Serve A2A 0.3.0 and 1.0 concurrently on shared JSON-RPC and HTTP+JSON routes with zero opt-in flag."""
    from vertebra._vertebra import Request
    from vertebra.agent.a2a.models import AgentCapabilities
    from vertebra.agent.core.context import LoweredHeaders
    from vertebra.server.dispatch.handlers import compile_handler_spec
    from vertebra.server.routing.paths import RouterTable

    service = A2AService(
        A2AConfig(
            path="/rpc",
            agent_card_path="/card",
            allow_insecure_webhooks=True,
            agent_card=AgentCard(name="Dual", capabilities=AgentCapabilities(extended_card=True)),
            extended_card=AgentCard(name="DualExtended"),
        )
    )
    try:
        same_path_handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(v03_path="/rpc"))
        assert ("POST", "/rpc") in same_path_handler.route_bindings()

        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))
        bob = AgentContext(CallerIdentity(user_id="bob", tenant_id="red", auth_scheme="jwt"))
        v03_headers = {"host": "agent.test", "a2a-version": "0.3"}
        v03_msg = {"message": {"role": "user", "messageId": "v03-m1", "parts": [{"kind": "text", "text": "hello"}]}}
        v03_rest_msg = {"request": {"role": "ROLE_USER", "messageId": "v03-r1", "content": [{"text": "hello"}]}}
        push_cfg = {"url": "http://127.0.0.1:9999/a2a", "token": "test-token-placeholder"}

        status, meta, payload = await handler.handle_request("POST", "/rpc", {}, rpc("message/send", v03_msg), alice)
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rpc_task_id = decode_json(payload)["result"]["id"]

        status, meta, payload = await handler.handle_request("GET", f"/rest/tasks/{rpc_task_id}", headers, b"", alice)
        assert status == 200 and meta["A2A-Version"] == "1.0" and isinstance(payload, bytes)
        assert decode_json(payload)["id"] == rpc_task_id
        assert (await handler.handle_request("GET", f"/rest/tasks/{rpc_task_id}", headers, b"", bob))[0] == 404

        status, meta, payload = await handler.handle_request(
            "GET", f"/rest/v1/tasks/{rpc_task_id}?historyLength=1", {}, b"", alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["id"] == rpc_task_id
        status, meta, _ = await handler.handle_request("GET", f"/rest/v1/tasks/{rpc_task_id}", v03_headers, b"", bob)
        assert status == 404 and meta["A2A-Version"] == "0.3"

        status, meta, payload = await handler.handle_request(
            "POST", "/rpc", v03_headers, rpc("tasks/get", {"id": rpc_task_id}), alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["result"]["id"] == rpc_task_id

        status, meta, stream = await handler.handle_request(
            "POST", "/rpc", v03_headers, rpc("message/stream", v03_msg), alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(stream, AsyncIterable)
        rpc_frames = [decode_json(frame.removeprefix(b"data: ").strip()) async for frame in stream]
        assert rpc_frames and "result" in rpc_frames[0]

        for card_method in ("agent/getAuthenticatedExtendedCard", "agent/authenticatedExtendedCard"):
            status, meta, payload = await handler.handle_request(
                "POST", "/rpc", v03_headers, rpc(card_method, {}), alice
            )
            assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
            assert decode_json(payload)["result"]["name"] == "DualExtended"

        status, meta, payload = await handler.handle_request(
            "POST", "/rest/v1/message:send", {}, encode_json_bytes(v03_rest_msg), alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rest_task_id = decode_json(payload)["task"]["id"]
        status, meta, _ = await handler.handle_request("GET", f"/rest/tasks/{rest_task_id}", headers, b"", alice)
        assert status == 200 and meta["A2A-Version"] == "1.0"
        assert (await handler.handle_request("GET", f"/rest/tasks/{rest_task_id}", headers, b"", bob))[0] == 404

        status, meta, stream = await handler.handle_request(
            "POST", "/rest/v1/message:stream", v03_headers, encode_json_bytes(v03_rest_msg), alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(stream, AsyncIterable)
        rest_frames = [frame async for frame in stream]
        assert rest_frames

        status, meta, payload = await handler.handle_request("GET", "/rest/v1/card", {}, b"", alice)
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["name"] == "DualExtended"

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rpc",
            v03_headers,
            rpc("tasks/pushNotificationConfig/set", {"taskId": rpc_task_id, "pushNotificationConfig": push_cfg}),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rpc_cfg_id = decode_json(payload)["result"]["pushNotificationConfig"]["id"]
        for method, params in (
            ("tasks/pushNotificationConfig/get", {"id": rpc_task_id, "pushNotificationConfigId": rpc_cfg_id}),
            ("tasks/pushNotificationConfig/list", {"id": rpc_task_id}),
            ("tasks/pushNotificationConfig/delete", {"id": rpc_task_id, "pushNotificationConfigId": rpc_cfg_id}),
        ):
            status, meta, payload = await handler.handle_request(
                "POST", "/rpc", v03_headers, rpc(method, params), alice
            )
            assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
            assert "result" in decode_json(payload)

        status, meta, payload = await handler.handle_request(
            "POST",
            f"/rest/v1/tasks/{rest_task_id}/pushNotificationConfigs",
            v03_headers,
            encode_json_bytes({"config": {"pushNotificationConfig": push_cfg}}),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rest_cfg_id = decode_json(payload)["pushNotificationConfig"]["id"]
        status, meta, payload = await handler.handle_request(
            "GET", f"/rest/v1/tasks/{rest_task_id}/pushNotificationConfigs", v03_headers, b"", alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert any(item["pushNotificationConfig"]["id"] == rest_cfg_id for item in decode_json(payload)["configs"])
        status, meta, payload = await handler.handle_request(
            "GET", f"/rest/v1/tasks/{rest_task_id}/pushNotificationConfigs/{rest_cfg_id}", v03_headers, b"", alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["pushNotificationConfig"]["id"] == rest_cfg_id
        status, meta, payload = await handler.handle_request(
            "DELETE", f"/rest/v1/tasks/{rest_task_id}/pushNotificationConfigs/{rest_cfg_id}", v03_headers, b"", alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and payload == b"{}"

        working_rpc = "task-working-rpc"
        working_rest = "task-working-rest"
        alice_scope = A2AService._scoped_owner(alice, "")
        service.task_store.save(Task(task_id=working_rpc, status=TaskStatus(state="working")), alice_scope)
        service.task_store.save(Task(task_id=working_rest, status=TaskStatus(state="working")), alice_scope)
        streaming.publish_event(
            service, working_rpc, TaskStatusUpdateEvent(task_id=working_rpc, status=TaskStatus(state="working"))
        )
        streaming.publish_event(
            service, working_rest, TaskStatusUpdateEvent(task_id=working_rest, status=TaskStatus(state="working"))
        )
        status, meta, stream = await handler.handle_request(
            "POST", "/rpc", v03_headers, rpc("tasks/resubscribe", {"id": working_rpc}), alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(stream, AsyncIterable)
        assert await anext(aiter(stream))
        await aclose_quietly(stream)
        status, meta, payload = await handler.handle_request(
            "POST", "/rpc", v03_headers, rpc("tasks/cancel", {"id": working_rpc}), alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["result"]["status"]["state"] == "canceled"

        status, meta, stream = await handler.handle_request(
            "GET", f"/rest/v1/tasks/{working_rest}:subscribe", v03_headers, b"", alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(stream, AsyncIterable)
        assert await anext(aiter(stream))
        await aclose_quietly(stream)
        status, meta, payload = await handler.handle_request(
            "POST", f"/rest/v1/tasks/{working_rest}:cancel", v03_headers, b"{}", alice
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["status"]["state"] == "TASK_STATE_CANCELLED"

        status, meta, payload = await handler.handle_request("POST", "/rpc", {}, rpc("SendMessage", message), alice)
        assert status == 200 and meta["A2A-Version"] == "1.0" and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32009
        status, meta, payload = await handler.handle_request(
            "POST", "/rest/message:send", {"host": "agent.test"}, encode_json_bytes(message), alice
        )
        assert status == 400 and meta["A2A-Version"] == "1.0" and isinstance(payload, bytes)
        status, meta, payload = await handler.handle_request("POST", "/rpc", {}, rpc("nope/unknown", {}), alice)
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32601
        status, meta, payload = await handler.handle_request("POST", "/rpc", v03_headers, rpc("SendMessage", message))
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32601
        status, meta, payload = await handler.handle_request(
            "POST", "/rpc", {"host": "agent.test", "a2a-version": "0.3, 1.0"}, rpc("message/send", v03_msg), alice
        )
        assert status == 200 and isinstance(payload, bytes) and decode_json(payload)["error"]["code"] == -32009
        dup_headers = LoweredHeaders.from_pairs(
            [("host", "agent.test"), ("a2a-version", "0.3"), ("a2a-version", "0.3")]
        )
        status, meta, payload = await handler.handle_request(
            "POST", "/rpc", dup_headers, rpc("message/send", v03_msg), alice
        )
        assert status == 200 and isinstance(payload, bytes) and decode_json(payload)["error"]["code"] == -32009
        assert (await handler.handle_request("GET", "/rest/v1/tasks", v03_headers, b"", alice))[0] == 404

        app = Vertebra()
        handler.mount(app)
        table = RouterTable()
        for entry in app.handler_index.values():
            table.add_route(entry.method, entry.path, app._handlers[entry.handler_id], handler_id=entry.handler_id)
        reserved_match = table.match_with_params("GET", "/rest/v1/tasks")
        assert reserved_match is not None
        reserved_binding, reserved_params = reserved_match
        reserved_req = Request.from_parts(
            "GET",
            "/rest/v1/tasks",
            b"",
            handler_id=reserved_binding.handler_id,
            headers=list(v03_headers.items()),
            path_params=reserved_params,
        )
        reserved_status, _, _ = await compile_handler_spec(reserved_binding.handler).invoker(reserved_req)
        assert reserved_status == 404
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    ("header_name", "version", "path", "expected_version"),
    [
        ("a2a-extensions", "1.0", "/rpc", "1.0"),
        ("x-a2a-extensions", "1.0", "/rpc", "1.0"),
        ("a2a-extensions", "1.0", "/rest", "1.0"),
        ("x-a2a-extensions", "1.0", "/rest", "1.0"),
        ("a2a-extensions", "0.3", "/rpc", "0.3"),
        ("x-a2a-extensions", "0.3", "/rpc", "0.3"),
        ("a2a-extensions", "0.3", "/rest/v1", "0.3"),
        ("x-a2a-extensions", "0.3", "/rest/v1", "0.3"),
    ],
)
async def test_a2a_extensions_echoed_and_allowed_in_cors(
    header_name: str,
    version: str,
    path: str,
    expected_version: str,
) -> None:
    """Read and echo activated extensions across A2A-Extensions and X-A2A-Extensions on JSON, SSE, and CORS."""
    ext_a = "https://example.test/ext-a"
    ext_unknown = "https://example.test/ext-unknown"
    template = proto.AgentCard(
        name="ExtAgent",
        capabilities=proto.AgentCapabilities(extensions=[proto.AgentExtension(uri=ext_a)]),
    )
    service = A2AService(A2AConfig(path="/rpc"))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest", card_template=template))
        req_headers = {"host": "agent.test", "a2a-version": version, header_name: f"{ext_a}, {ext_unknown}"}
        v03_msg = {"message": {"role": "user", "messageId": "ext-m", "parts": [{"kind": "text", "text": "hi"}]}}
        v03_rest_msg = {"request": {"role": "ROLE_USER", "messageId": "ext-rm", "content": [{"text": "hi"}]}}
        if path == "/rpc":
            unary_body = rpc("SendMessage", message) if version == "1.0" else rpc("message/send", v03_msg)
            stream_body = rpc("SendStreamingMessage", message) if version == "1.0" else rpc("message/stream", v03_msg)
            unary_path = stream_path = "/rpc"
        else:
            unary_body = encode_json_bytes(message if version == "1.0" else v03_rest_msg)
            stream_body = unary_body
            unary_path = f"{path}/message:send"
            stream_path = f"{path}/message:stream"

        status, meta, payload = await handler.handle_request("POST", unary_path, req_headers, unary_body)
        assert status == 200 and isinstance(payload, bytes)
        assert meta["A2A-Version"] == expected_version
        assert meta["A2A-Extensions"] == ext_a
        assert meta["X-A2A-Extensions"] == ext_a

        status, meta, stream = await handler.handle_request("POST", stream_path, req_headers, stream_body)
        assert status == 200 and isinstance(stream, AsyncIterable)
        assert meta["A2A-Version"] == expected_version
        assert meta["A2A-Extensions"] == ext_a
        assert meta["X-A2A-Extensions"] == ext_a
        async for _ in stream:
            pass

        status, cors, body = await handler.handle_request(
            "OPTIONS", "/rpc", {"host": "agent.test", "origin": "http://agent.test"}, b""
        )
        assert status == 204 and body == b""
        assert "X-A2A-Extensions" in cors["Access-Control-Allow-Headers"]
        assert "A2A-Extensions" in cors["Access-Control-Allow-Headers"]
        assert cors["Access-Control-Expose-Headers"] == "A2A-Version, A2A-Extensions, X-A2A-Extensions, ETag"
    finally:
        await service.aclose()


async def test_signed_dual_agent_card_verifies_v10_and_v03() -> None:
    """Dual Agent Card preserves JWS signatures verifiable under 1.0 and validates as 0.3 AgentCard."""
    from a2a.client.card_resolver import parse_agent_card
    from a2a.compat.v0_3 import types as types_v03
    from a2a.utils.signing import create_agent_card_signer, create_signature_verifier
    from jwt import PyJWK

    private_key = ec.generate_private_key(ec.SECP256R1())
    public_jwk_dict = json.loads(ECAlgorithm.to_jwk(private_key.public_key()))
    public_jwk_dict["kid"] = "dual-card-key"
    private_jwk_dict = json.loads(ECAlgorithm.to_jwk(private_key))
    private_jwk_dict["kid"] = "dual-card-key"
    signer = create_agent_card_signer(
        PyJWK.from_dict(private_jwk_dict),
        protected_header={"alg": "ES256", "kid": "dual-card-key", "jku": None, "typ": "JOSE"},
    )
    verifier = create_signature_verifier(
        lambda _kid, _jku: PyJWK.from_dict(public_jwk_dict),
        algorithms=["ES256"],
    )
    service = A2AService(
        A2AConfig(
            base_url="https://agent.example.com",
            path="/rpc",
            agent_card_path="/card",
            agent_card=AgentCard(name="SignedDual", description="Dual signed card"),
        )
    )
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest", card_signer=signer))
        status, _, payload = await handler.handle_request("GET", "/card", {"host": "agent.example.com"}, b"")
        assert status == 200 and isinstance(payload, bytes)
        doc = decode_json(payload)
        assert doc["signatures"]
        assert doc["protocolVersion"] == "0.3.0"
        assert doc["url"] == "https://agent.example.com/rpc"
        assert doc["preferredTransport"] == "JSONRPC"
        assert doc["additionalInterfaces"]
        v03_card = types_v03.AgentCard.model_validate(doc)
        assert v03_card.name == "SignedDual"
        assert v03_card.protocol_version == "0.3.0"
        parsed = parse_agent_card(dict(doc))
        verifier(parsed)
    finally:
        await service.aclose()


@pytest.mark.parametrize(("path", "message_id"), [("/a2a", "m1"), ("/rest/message:stream", "m2")])
async def test_http_sse_wraps_results_and_validates_before_streaming(path: str, message_id: str) -> None:
    """Reject unsupported versions and extensions before opening the appropriate stream."""
    extension = "https://example.test/credential"
    template = proto.AgentCard(
        name="Example",
        capabilities=proto.AgentCapabilities(extensions=[proto.AgentExtension(uri=extension, required=True)]),
    )
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest", card_template=template))
        status, _, payload = await handler.handle_request("POST", "/a2a", {}, rpc("SendStreamingMessage", message))
        assert status == 200 and isinstance(payload, bytes) and decode_json(payload)["error"]["code"] == -32009
        status, _, payload = await handler.handle_request(
            "POST", "/rest/message:stream", headers, encode_json_bytes(message)
        )
        assert status == 400 and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["details"][0]["reason"] == "EXTENSION_SUPPORT_REQUIRED"
        request_message = {**message, "message": {**message["message"], "messageId": message_id}}
        body = rpc("SendStreamingMessage", request_message) if path == "/a2a" else encode_json_bytes(request_message)
        status, metadata, payload = await handler.handle_request(
            "POST", path, {**headers, "a2a-extensions": extension}, body
        )
        assert status == 200 and metadata["Content-Type"] == "text/event-stream"
        assert isinstance(payload, AsyncIterable)
        frames = [decode_json(frame.removeprefix(b"data: ").strip()) async for frame in payload]
        if path == "/a2a":
            assert all(frame["jsonrpc"] == "2.0" and frame["id"] == "req" for frame in frames)
            frames = [frame["result"] for frame in frames]
        assert ParseDict(frames[0], proto.StreamResponse()).HasField("task")
        assert ParseDict(frames[-1], proto.StreamResponse()).status_update.status.state == proto.TASK_STATE_COMPLETED
    finally:
        await service.aclose()


class _NativeTestDispatcher:
    """Mounted native A2A plugin helper that dispatches requests with a test identity."""

    def __init__(self) -> None:
        from vertebra.agent.core.identity import IdentityRequest
        from vertebra.server.routing.paths import RouterTable

        class TestIdentitySource:
            def resolve(self, request: IdentityRequest) -> CallerIdentity | None:
                raise AssertionError("Native routing must use the asynchronous identity resolver")

            async def resolve_async(self, request: IdentityRequest) -> CallerIdentity | None:
                principal = request.headers.get("authorization")
                return CallerIdentity(user_id=principal, tenant_id="red", auth_scheme="jwt") if principal else None

        app = Vertebra()
        plugin = AgentPlugin(
            AgentPluginConfig(
                mcp=None,
                a2a=A2AConfig(
                    agent_card=AgentCard(name="Mounted"), enable_push_notifications=False, enable_streaming=False
                ),
                a2a_bindings=A2ABindingsConfig(http_json_path="/rest"),
                identity_source=TestIdentitySource(),
            ),
        )
        plugin.mount_native(app)
        service = plugin.a2a_service
        assert service is not None
        self.service = service
        self._table = RouterTable()
        for entry in app.handler_index.values():
            self._table.add_route(
                entry.method, entry.path, app._handlers[entry.handler_id], handler_id=entry.handler_id
            )

    async def dispatch(self, method: str, path: str, principal: str, body: bytes = b"") -> tuple[int, dict[str, Any]]:
        from vertebra._vertebra import Request
        from vertebra.server.dispatch.handlers import compile_handler_spec

        matched = self._table.match_with_params(method, path)
        assert matched is not None
        binding, params = matched
        request = Request.from_parts(
            method,
            path,
            body,
            handler_id=binding.handler_id,
            headers=list({**headers, "Authorization": principal}.items()),
            path_params=params,
        )
        response_status, _, content = await compile_handler_spec(binding.handler).invoker(request)
        assert isinstance(content, bytes)
        return response_status, decode_json(content)


async def test_native_plugin_dispatches_task_actions_with_trusted_identity() -> None:
    """Resolve both principals at registered native routes and reject an unrelated tenant."""
    mounted = _NativeTestDispatcher()
    service = mounted.service
    try:
        status, card = await mounted.dispatch("GET", "/.well-known/agent-card.json", "alice")
        assert status == 200
        assert [
            (interface["protocolBinding"], interface["protocolVersion"]) for interface in card["supportedInterfaces"]
        ] == [
            ("JSONRPC", "1.0"),
            ("HTTP+JSON", "1.0"),
            ("JSONRPC", "0.3.0"),
            ("HTTP+JSON", "0.3.0"),
        ]
        assert card["protocolVersion"] == "0.3.0"
        assert card["preferredTransport"] == "JSONRPC"
        assert card["additionalInterfaces"]
        status, response = await mounted.dispatch(
            "POST", "/rest/red/message:send", "alice", encode_json_bytes({**message, "futureField": "opaque"})
        )
        assert status == 200
        task_id = ParseDict(response, proto.SendMessageResponse()).task.id
        assert (await mounted.dispatch("GET", f"/rest/red/tasks/{task_id}", "alice"))[0] == 200
        assert (await mounted.dispatch("GET", f"/rest/red/tasks/{task_id}", "bob"))[0] == 404
        assert (await mounted.dispatch("GET", f"/rest/blue/tasks/{task_id}", "alice"))[0] == 400
        status, response = await mounted.dispatch("POST", f"/rest/red/tasks/{task_id}:cancel", "alice")
        assert status == 400 and response["error"]["details"][0]["reason"] == "TASK_NOT_CANCELABLE"
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    ("verb", "path_template", "reason"),
    [
        ("POST", "/rest/red/tasks/{task_id}:subscribe", "UNSUPPORTED_OPERATION"),
        ("GET", "/rest/red/tasks/{task_id}/pushNotificationConfigs", "PUSH_NOTIFICATION_NOT_SUPPORTED"),
        ("GET", "/rest/red/extendedAgentCard", "UNSUPPORTED_OPERATION"),
    ],
)
async def test_native_plugin_rejects_disabled_capability_rest_routes(
    verb: str, path_template: str, reason: str
) -> None:
    """Reject REST calls for disabled streaming, push notification, and extended card capabilities."""
    mounted = _NativeTestDispatcher()
    service = mounted.service
    try:
        status, response = await mounted.dispatch(
            "POST", "/rest/red/message:send", "alice", encode_json_bytes({**message, "futureField": "opaque"})
        )
        assert status == 200
        task_id = ParseDict(response, proto.SendMessageResponse()).task.id
        status, response = await mounted.dispatch(verb, path_template.format(task_id=task_id), "alice")
        assert status == 400 and response["error"]["details"][0]["reason"] == reason
    finally:
        await service.aclose()


async def test_native_primed_stream_closes_if_client_disconnects_before_first_frame() -> None:
    """Release the subscription even if the HTTP response body is never iterated."""
    from vertebra.agent.a2a import Artifact, Message, TaskStatus

    gate = asyncio.Event()

    async def execute(
        message: Message, context_id: str | None, task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await gate.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(executor=execute)
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig())
        trace = TraceContext.generate()
        response_status, _, payload = await handler.handle_request(
            "POST",
            "/a2a",
            {**headers, "traceparent": trace.format()},
            rpc("SendStreamingMessage", message),
        )
        assert response_status == 200 and not isinstance(payload, bytes)
        assert len(service.stream_broker.active_stream_ids()) == 1
        await asyncio.ensure_future(generator_stream(payload).aclose())
        assert service.stream_broker.active_stream_ids() == ()
        span = next(
            span for span in service.telemetry.span_exporter.get_spans() if span.name == "a2a.rpc.SendStreamingMessage"
        )
        assert span.status_code == 499 and span.trace_id == trace.trace_id
    finally:
        gate.set()
        await service.aclose()


@pytest.mark.parametrize("v03_only", [False, True])
async def test_native_plugin_defaults_to_official_jsonrpc_with_explicit_v03_selection(v03_only: bool) -> None:
    """Expose the advertised JSON-RPC endpoint with either conventional URL spelling."""
    from vertebra._vertebra import Request
    from vertebra.server.dispatch.handlers import compile_handler_spec

    guard_paths: list[str] = []

    def record_guard(request: Request) -> None:
        guard_paths.append(request.path)

    app = Vertebra(guards=[record_guard])
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, a2a=A2AConfig(), a2a_v03_only=v03_only))
    plugin.mount_native(app)
    service = plugin.a2a_service
    assert service is not None
    request = rpc("SendMessage", message)
    if v03_only:
        v03_message = {"message": {"role": "user", "messageId": "v03", "parts": [{"kind": "text", "text": "hi"}]}}
        request = rpc("message/send", v03_message)
    try:
        mounted = {row.path: row.handler_id for row in app.handler_index.values() if row.method == "POST"}
        for path in ("/a2a",) if v03_only else ("/a2a", "/a2a/"):
            binding_id = mounted[path]
            invoker = compile_handler_spec(app._handlers[binding_id]).invoker
            response_status, _, payload = await invoker(
                Request.from_parts("POST", path, request, handler_id=binding_id, headers=list(headers.items()))
            )
            assert response_status == 200 and isinstance(payload, bytes)
            assert "result" in decode_json(payload)
        assert guard_paths == (["/a2a"] if v03_only else ["/a2a", "/a2a"])
    finally:
        await service.aclose()


async def test_rpc_notifications_dispatch_without_a_response_and_content_type_errors_keep_the_id() -> None:
    """Honor the JSON-RPC notification rule and retain IDs on structured errors."""
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        status, _, payload = await handler.handle_request(
            "POST", "/a2a", headers, encode_json_bytes({"jsonrpc": "2.0", "method": "SendMessage", "params": message})
        )
        assert (status, payload) == (204, b"")
        status, _, payload = await handler.handle_request("POST", "/a2a", headers, rpc("ListTasks", {}))
        assert status == 200 and isinstance(payload, bytes)
        assert len(decode_json(payload)["result"]["tasks"]) == 1

        wrong_type = {**headers, "content-type": "text/plain"}
        status, _, payload = await handler.handle_request("POST", "/a2a", wrong_type, rpc("SendMessage", message))
        assert status == 200 and isinstance(payload, bytes)
        error = decode_json(payload)
        assert error["id"] == "req" and error["error"]["code"] == -32005
        status, _, payload = await handler.handle_request(
            "POST", "/rest/message:send", wrong_type, encode_json_bytes(message)
        )
        assert status == 400 and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["details"][0]["reason"] == "CONTENT_TYPE_NOT_SUPPORTED"
    finally:
        await service.aclose()


def test_discovery_signing_requires_a_configured_public_origin() -> None:
    """Require applications to choose the origin that signed cards will advertise."""
    with pytest.raises(ValueError, match="configured public base URL"):
        A2AHttpHandler(A2AService(), bindings=A2ABindingsConfig(card_signer=lambda card: card))


async def test_fixed_origin_card_is_published_on_mount() -> None:
    """A card with a configured base URL is published with the route's body, ETag, and version header."""
    service = A2AService(
        A2AConfig(
            path="/rpc", agent_card_path="/card", base_url="https://agent.example", agent_card=AgentCard(name="X")
        )
    )
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig())
        app = Vertebra()
        handler.mount(app)
        published = {document.path: document for document in app.discovery_documents}
        document = published["/card"]
        assert dict(document.headers)["A2A-Version"] == "1.0"
        status, metadata, payload = await handler.handle_request("GET", "/card", {}, b"")
        assert (status, payload, metadata["ETag"]) == (200, document.body, document.etag)
        assert document.preflight_headers == ()
    finally:
        await service.aclose()


async def test_dynamic_origin_card_is_not_published() -> None:
    """A card whose URLs follow request headers stays on the Python route."""
    service = A2AService(A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="X")))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig())
        app = Vertebra()
        handler.mount(app)
        assert "/card" not in {document.path for document in app.discovery_documents}
    finally:
        await service.aclose()


class _CountingHeaders:
    """Header view double that counts `as_dict` reads."""

    def __init__(self, values: Mapping[str, str]) -> None:
        self.values = dict(values)
        self.reads = 0

    def as_dict(self) -> dict[str, str]:
        self.reads += 1
        return dict(self.values)


class _NativeRequest:
    """Native request double exposing the attributes the A2A endpoint reads."""

    def __init__(self, method: str, path: str, body: bytes = b"", extra: Mapping[str, str] | None = None) -> None:
        self.method = method
        self.path = path
        self.body = body
        self.query = ""
        self.headers = _CountingHeaders({**headers, **(extra or {})})
        self.path_params: dict[str, str] = {}
        self.scope_reads = 0

    def headers_dict(self) -> dict[str, str]:
        return self.headers.as_dict()

    def asgi_scope(self) -> dict[str, Any]:
        self.scope_reads += 1
        return {"scheme": "http", "client": ("203.0.113.9", 50000)}


class _EndpointCapture:
    """App double that routes requests to the endpoints `A2AHttpHandler.mount` registers."""

    def __init__(self) -> None:
        from vertebra.server.routing.paths import RouterTable

        self.table = RouterTable()

    def route(self, path: str, *, http_method: str) -> Any:
        def register(handler: Any) -> Any:
            self.table.add_route(http_method, path, handler)
            return handler

        return register

    def endpoint(self, request: Any) -> Any:
        """Return the coroutine of the endpoint registered for the request's method and path.

        The router's matched parameters stand in for the ones the ingress router carries on `Request`.
        """
        matched = self.table.match_with_params(request.method, request.path.partition("?")[0])
        assert matched is not None, (request.method, request.path)
        binding, params = matched
        request.path_params = params
        return binding.handler(request)

    def add_route(self, route: Any) -> None:
        """Accept the trailing-slash JSON-RPC routes."""

    def publish_discovery_document(self, document: Any) -> None:
        """Accept the fixed-origin card document."""


def _mounted(service: A2AService, identity_source: Any = None) -> tuple[A2AHttpHandler, Any]:
    handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
    app = _EndpointCapture()
    handler.mount(cast("Vertebra", app), identity_source=identity_source)
    return handler, app.endpoint


def _drive_once(coroutine: Any) -> tuple[bool, Any]:
    """Step a coroutine once outside any event loop; report whether it finished and its result."""
    try:
        coroutine.send(None)
    except StopIteration as stop:
        return True, stop.value
    coroutine.close()
    return False, None


_REST_CASES = [
    ("POST", "/message:send", "SendMessage"),
    ("POST", "/message:stream", "SendStreamingMessage"),
    ("GET", "/tasks", "ListTasks"),
    ("GET", "/tasks/{id}", "GetTask"),
    ("POST", "/tasks/{id}:cancel", "CancelTask"),
    ("GET", "/tasks/{id}:subscribe", "SubscribeToTask"),
    ("POST", "/tasks/{id}:subscribe", "SubscribeToTask"),
    ("POST", "/tasks/{id}/pushNotificationConfigs", "CreateTaskPushNotificationConfig"),
    ("GET", "/tasks/{id}/pushNotificationConfigs", "ListTaskPushNotificationConfigs"),
    ("GET", "/tasks/{id}/pushNotificationConfigs/cfg", "GetTaskPushNotificationConfig"),
    ("DELETE", "/tasks/{id}/pushNotificationConfigs/cfg", "DeleteTaskPushNotificationConfig"),
    ("GET", "/extendedAgentCard", "GetExtendedAgentCard"),
]
_NOT_FOUND_PATHS = [
    ("GET", "/tasks/{id}:archive"),
    ("POST", "/tasks/{id}"),
    ("GET", "/tasks/a:b:cancel"),
    ("GET", "/tasks/{id}/pushNotificationConfigs/a/b"),
    ("PUT", "/tasks/{id}/pushNotificationConfigs"),
    ("GET", "/unknown/route/here"),
    ("GET", ""),
    ("GET", "/tenant-only"),
]


@pytest.mark.parametrize("tenant", ["", "/red"])
async def test_rest_paths_resolve_to_operations(tenant: str) -> None:
    """Route every HTTP+JSON path, with and without a tenant, and leave other paths unresolved."""
    service = A2AService(A2AConfig(enable_push_notifications=False, enable_streaming=False))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        task = await service.send_message(Message(message_id="seed", role="user", parts=(TextPart(text="x"),)))
        for method, path, _ in _REST_CASES:
            status, response_headers, _ = await handler.handle_request(
                method, "/rest" + tenant + path.replace("{id}", "t%2D1"), headers, b""
            )
            assert response_headers.get("Content-Type") == "application/a2a+json", (method, path, status)
        for method, path in _NOT_FOUND_PATHS:
            response = await handler.handle_request(method, "/rest" + tenant + path.replace("{id}", "t1"), headers, b"")
            assert response == (404, {"Content-Type": "text/plain"}, b"Not Found"), (method, path)
        if not tenant:
            encoded = task.task_id.replace("-", "%2D")
            status, _, body = await handler.handle_request("GET", f"/rest/tasks/{encoded}", headers, b"")
            assert status == 200 and isinstance(body, bytes) and decode_json(body)["id"] == task.task_id
    finally:
        await service.aclose()


async def test_native_endpoint_skips_the_public_normalizing_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve a native request without `handle_request`, reading the header view once."""
    service = A2AService()
    try:
        handler, endpoint = _mounted(service)

        async def forbidden(*_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("The native endpoint used the public normalizing entry")

        monkeypatch.setattr(handler, "handle_request", forbidden)
        request = _NativeRequest("POST", "/rest/message:send", encode_json_bytes(message))
        status, _, body = await endpoint(request)
        assert status == 200 and isinstance(body, bytes)
        assert decode_json(body)["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
        assert request.headers.reads == 1
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    ("method", "template", "params", "expected_status", "expected_body", "expected_tenant"),
    [
        ("GET", "/rest/tasks/{task_segment}", {"task_segment": "t%2D1"}, 200, {"id": "t-1"}, None),
        (
            "POST",
            "/rest/{tenant}/tasks/{task_segment}",
            {"tenant": "r%2Fd", "task_segment": "t1:cancel"},
            200,
            {"id": "t1", "state": "TASK_STATE_CANCELED"},
            "r/d",
        ),
        ("GET", "/rest/tasks/{task_segment}", {"task_segment": "t%3Acancel"}, 200, {"id": "t:cancel"}, None),
        ("GET", "/rest/tasks/{task_segment}", {"task_segment": "t1:archive"}, 404, None, None),
        (
            "GET",
            "/rest/tasks/{task_id}/pushNotificationConfigs/{config_id}",
            {"task_id": "t1", "config_id": "c%201"},
            200,
            {"taskId": "t1", "id": "c 1"},
            None,
        ),
        ("GET", "/rest/tasks/{task_id}/pushNotificationConfigs", {"task_id": "a:b"}, 404, None, None),
        ("GET", "/rest/{tenant}/extendedAgentCard", {"tenant": "blue"}, 200, {"name": "Extended"}, "blue"),
        ("GET", "/rest/tasks/{task_segment}", {}, 404, None, None),
    ],
)
async def test_rest_endpoint_reads_router_matched_path_params(
    method: str,
    template: str,
    params: dict[str, str],
    expected_status: int,
    expected_body: dict[str, str] | None,
    expected_tenant: str | None,
) -> None:
    """Resolve each HTTP+JSON operation from `Request.path_params`, splitting the raw task verb before unquoting."""
    from vertebra._vertebra import Request
    from vertebra.agent.a2a.models import PushNotificationConfig
    from vertebra.agent.core.identity import CallableIdentitySource

    alice_identity = CallerIdentity(user_id="alice", tenant_id="default", auth_scheme="jwt")
    alice = AgentContext(alice_identity)
    authorized_tenants: list[str] = []

    def authorize_tenant(_context: AgentContext, tenant: str) -> bool:
        authorized_tenants.append(tenant)
        return tenant in {"r/d", "blue"}

    service = A2AService(
        A2AConfig(
            agent_card=AgentCard(name="Public"),
            extended_card=AgentCard(name="Extended"),
            enable_push_notifications=True,
            allow_insecure_webhooks=True,
            enable_streaming=False,
        )
    )
    service.task_store.save(
        Task(task_id="t-1", status=TaskStatus(state="working")), A2AService._scoped_owner(alice, "")
    )
    service.task_store.save(
        Task(task_id="t:cancel", status=TaskStatus(state="working")), A2AService._scoped_owner(alice, "")
    )
    t1_tenant = expected_tenant or ""
    service.task_store.save(
        Task(task_id="t1", status=TaskStatus(state="working")), A2AService._scoped_owner(alice, t1_tenant)
    )
    if not t1_tenant:
        await service.create_push_notification_config(
            "t1", PushNotificationConfig(url="http://127.0.0.1/hook"), alice, config_id="c 1"
        )
    handler = A2AHttpHandler(
        service,
        bindings=A2ABindingsConfig(http_json_path="/rest", authorize_tenant=authorize_tenant),
    )
    app = _EndpointCapture()
    handler.mount(cast("Vertebra", app), identity_source=CallableIdentitySource(resolver=lambda _req: alice_identity))
    endpoint = next(e.handler for e in app.table.routes.values() if (e.method, e.path_template) == (method, template))
    request = Request.from_parts(method, "/rest/ignored", b"", headers=list(headers.items()), path_params=params)
    try:
        status, response_headers, body = await endpoint(request)
    finally:
        await service.aclose()
    assert status == expected_status
    if expected_body is None:
        assert (status, response_headers, body) == (404, {"Content-Type": "text/plain"}, b"Not Found")
        assert authorized_tenants == []
    else:
        assert response_headers["Content-Type"] == "application/a2a+json"
        assert isinstance(body, bytes)
        decoded = decode_json(body)
        for key, expected_value in expected_body.items():
            if key == "state":
                assert decoded["status"]["state"] == expected_value
            else:
                assert decoded[key] == expected_value
        assert authorized_tenants == ([expected_tenant] if expected_tenant is not None else [])


async def test_v03_resubscribe_does_not_mutate_decoded_params(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pass Last-Event-ID to the stream through a copy, leaving the decoded request untouched."""
    from vertebra.agent.a2a import routes as routes_module

    service = A2AService()
    try:
        handler = A2AHttpHandler(service)
        task_id = "task-resubscribe"
        service.task_store.save(Task(task_id=task_id, status=TaskStatus(state="working")), "default:anonymous")
        first = streaming.publish_event(
            service, task_id, TaskStatusUpdateEvent(task_id=task_id, status=TaskStatus(state="working"))
        )
        streaming.publish_event(
            service, task_id, TaskStatusUpdateEvent(task_id=task_id, status=TaskStatus(state="working"))
        )
        shared: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tasks/resubscribe",
            "params": {"taskId": task_id},
        }
        monkeypatch.setattr(routes_module, "decode_json", lambda _body: shared)
        status, _, stream = await handler.handle_request("POST", "/a2a", {**headers, "Last-Event-ID": first.id}, b"{}")
        assert status == 200 and not isinstance(stream, bytes)
        frames = aiter(generator_stream(stream))
        assert (await anext(frames)).startswith(b"id: evt-2\n")
        await generator_stream(stream).aclose()
        assert shared["params"] == {"taskId": task_id}
    finally:
        await service.aclose()


async def test_v03_body_is_decoded_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decode a non-stream 0.3 request body once across the route and the service."""
    from vertebra.agent.a2a import routes as routes_module

    service = A2AService()
    try:
        handler = A2AHttpHandler(service)
        sent = await service.handle_message_send(
            {"message": {"messageId": "v03", "role": "user", "parts": [{"kind": "text", "text": "hi"}]}}
        )
        decodes: list[bytes] = []
        original = decode_json

        def counting(value: Any, **kwargs: Any) -> Any:
            if not kwargs:
                decodes.append(value)
            return original(value, **kwargs)

        monkeypatch.setattr(routes_module, "decode_json", counting)
        monkeypatch.setattr(v03, "decode_json", counting)
        body = encode_json_bytes(
            {"jsonrpc": "2.0", "id": 1, "method": "tasks/get", "params": {"taskId": sent["taskId"]}}
        )
        status, metadata, response = await handler.handle_request("POST", "/a2a", headers, body)
        assert status == 200 and metadata["A2A-Version"] == "0.3" and isinstance(response, bytes)
        assert decode_json(response)["result"]["taskId"] == sent["taskId"]
        assert decodes.count(body) == 1
    finally:
        await service.aclose()


def test_inline_read_completes_without_a_loop_yield() -> None:
    """Finish a native task read in one step outside any task when no identity source is configured."""
    service = A2AService()
    task_id = service.task_store.reserve(
        Message(message_id="seed", role="user", parts=(TextPart(text="x"),)),
        _anonymous_owner(),
        b"digest",
    )[0].task.task_id
    _, endpoint = _mounted(service)
    finished, response = _drive_once(endpoint(_NativeRequest("GET", f"/rest/tasks/{task_id}")))
    assert finished
    assert response[0] == 200 and decode_json(response[2])["id"] == task_id


async def test_send_message_runs_inside_request_task() -> None:
    """Native send_message runs inside _RequestTask from step 1 via drive_native_batch."""
    init_transport()
    service = A2AService()
    _, endpoint = _mounted(service)
    loop = asyncio.get_running_loop()
    seen_task: list[bool] = []

    async def _wrapped() -> Any:
        seen_task.append(asyncio.current_task() is not None)
        return await endpoint(_NativeRequest("POST", "/rest/message:send", encode_json_bytes(message)))

    before = asyncio.all_tasks(loop)
    try:
        with _ResponseSink() as sink:
            drive_native_batch([(4101, _wrapped(), 200)], loop_obj=loop)
            spawned = asyncio.all_tasks(loop) - before
            if spawned:
                await asyncio.wait_for(asyncio.gather(*spawned), timeout=5.0)
        assert seen_task == [True]
        assert any(req_id == 4101 and status == 200 for req_id, status, _, _ in sink.raw_responses)
        assert len(service.task_store.owned_tasks(_anonymous_owner())) == 1
    finally:
        await service.aclose()


async def test_identity_source_resolves_inside_request_task_for_reads() -> None:
    """A configured synchronous identity source resolves cleanly inside _RequestTask for native reads."""
    init_transport()
    resolved: list[object] = []

    class SyncIdentitySource:
        def resolve(self, request: Any) -> CallerIdentity | None:
            resolved.append(request)
            return None

    service = A2AService()
    _, endpoint = _mounted(service, SyncIdentitySource())
    request = _NativeRequest("GET", "/rest/tasks/task-1")
    loop = asyncio.get_running_loop()
    before = asyncio.all_tasks(loop)
    try:
        with _ResponseSink() as sink:
            drive_native_batch([(4102, endpoint(request), 200)], loop_obj=loop)
            spawned = asyncio.all_tasks(loop) - before
            if spawned:
                await asyncio.wait_for(asyncio.gather(*spawned), timeout=5.0)
        assert len(resolved) == 1
        assert request.scope_reads == 1
        assert any(req_id == 4102 and status == 404 for req_id, status, _, _ in sink.raw_responses)
    finally:
        await service.aclose()


def _anonymous_owner() -> str:
    return A2AService._scoped_owner(AgentContext.from_headers(headers, peer="203.0.113.9"), "")


def _forbid_protobuf(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the protobuf JSON path fail where the HTTP bindings reach it."""
    from a2a.utils import proto_utils
    from google.protobuf import json_format

    def forbidden(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Canonical ProtoJSON reached the protobuf path")

    for module, name in (
        (json_format, "ParseDict"),
        (json_format, "MessageToDict"),
        (proto_utils, "validate_proto_required_fields"),
        (proto_utils, "parse_params"),
    ):
        monkeypatch.setattr(module, name, forbidden)


def _gated_service(release: asyncio.Event) -> A2AService:
    async def execute(_message: Message, _context_id: str | None, _task_id: str) -> tuple[TaskStatus, tuple[Any, ...]]:
        await release.wait()
        return TaskStatus(state="completed"), ()

    return A2AService(A2AConfig(allow_insecure_webhooks=True), executor=execute)


async def _operation(
    handler: A2AHttpHandler, binding: str, name: str, params: dict[str, Any], rest: tuple[str, str]
) -> Any:
    """Run one operation on a binding and return its decoded result, or the first stream frame."""
    if binding == "JSONRPC":
        status, _, payload = await handler.handle_request("POST", "/a2a", headers, rpc(name, params))
    else:
        method, path = rest
        body = encode_json_bytes(params) if method == "POST" else b""
        status, _, payload = await handler.handle_request(method, "/rest" + path, headers, body)
    if isinstance(payload, bytes):
        result = decode_json(payload)
        assert status == 200, result
        return result["result"] if binding == "JSONRPC" else result
    frames = aiter(generator_stream(payload))
    first = decode_json((await anext(frames)).removeprefix(b"data: ").strip())
    await generator_stream(payload).aclose()
    return first["result"] if binding == "JSONRPC" else first


@pytest.mark.parametrize("binding", ["JSONRPC", "HTTP+JSON"])
async def test_canonical_requests_do_not_touch_protobuf(binding: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the ten task and push operations on canonical ProtoJSON without the protobuf path."""
    release = asyncio.Event()
    service = _gated_service(release)
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        _forbid_protobuf(monkeypatch)
        sent = await _operation(
            handler,
            binding,
            "SendMessage",
            {**message, "configuration": {"returnImmediately": True}},
            ("POST", "/message:send"),
        )
        task_id = sent["task"]["id"]
        stream_first = await _operation(
            handler,
            binding,
            "SendStreamingMessage",
            {"message": {**message["message"], "messageId": "m2"}},
            ("POST", "/message:stream"),
        )
        assert stream_first["task"]["status"]["state"] == "TASK_STATE_WORKING"
        subscribed = await _operation(
            handler, binding, "SubscribeToTask", {"id": task_id}, ("GET", f"/tasks/{task_id}:subscribe")
        )
        assert subscribed["task"]["id"] == task_id
        fetched = await _operation(handler, binding, "GetTask", {"id": task_id}, ("GET", f"/tasks/{task_id}"))
        assert fetched["id"] == task_id
        listed = await _operation(handler, binding, "ListTasks", {}, ("GET", "/tasks"))
        assert listed["totalSize"] == 2
        config = {"taskId": task_id, "id": "hook", "url": "http://127.0.0.1/hook"}
        created = await _operation(
            handler,
            binding,
            "CreateTaskPushNotificationConfig",
            config,
            ("POST", f"/tasks/{task_id}/pushNotificationConfigs"),
        )
        assert created["id"] == "hook"
        selector = {"taskId": task_id, "id": "hook"}
        got = await _operation(
            handler,
            binding,
            "GetTaskPushNotificationConfig",
            selector,
            ("GET", f"/tasks/{task_id}/pushNotificationConfigs/hook"),
        )
        assert got["url"] == "http://127.0.0.1/hook"
        configs = await _operation(
            handler,
            binding,
            "ListTaskPushNotificationConfigs",
            {"taskId": task_id},
            ("GET", f"/tasks/{task_id}/pushNotificationConfigs"),
        )
        assert [item["id"] for item in configs["configs"]] == ["hook"]
        assert (
            await _operation(
                handler,
                binding,
                "DeleteTaskPushNotificationConfig",
                selector,
                ("DELETE", f"/tasks/{task_id}/pushNotificationConfigs/hook"),
            )
            == {}
        )
        canceled = await _operation(
            handler, binding, "CancelTask", {"id": task_id}, ("POST", f"/tasks/{task_id}:cancel")
        )
        assert canceled["status"]["state"] == "TASK_STATE_CANCELED"
    finally:
        release.set()
        await service.aclose()


@pytest.mark.parametrize("variant_field", [{"history_length": 1}, {"historyLength": "1"}])
async def test_non_canonical_requests_match_canonical_results(variant_field: dict[str, Any]) -> None:
    """Accept snake_case keys, numeric enums, and string numbers with the canonical result."""
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        sent = await _operation(handler, "JSONRPC", "SendMessage", message, ("POST", "/message:send"))
        task_id = sent["task"]["id"]
        canonical = await _operation(handler, "JSONRPC", "GetTask", {"id": task_id, "historyLength": 1}, ("", ""))
        assert await _operation(handler, "JSONRPC", "GetTask", {"id": task_id, **variant_field}, ("", "")) == canonical
        listed = await _operation(handler, "JSONRPC", "ListTasks", {"status": "TASK_STATE_COMPLETED"}, ("", ""))
        assert (
            await _operation(handler, "JSONRPC", "ListTasks", {"status": proto.TASK_STATE_COMPLETED}, ("", ""))
            == listed
        )
        snake = {"message": {"role": "ROLE_USER", "message_id": "snake", "parts": [{"text": "hello"}]}}
        sent_snake = await _operation(handler, "JSONRPC", "SendMessage", snake, ("", ""))
        assert sent_snake["task"]["history"][0]["messageId"] == "snake"
        assert sent_snake["task"]["status"]["state"] == sent["task"]["status"]["state"]
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    ("body", "content_type", "code"),
    [
        (rpc("SendMessage", {"message": {"role": "ROLE_USER", "parts": [{"text": "x"}]}}), None, -32602),
        (rpc("SendMessage", {"message": {"role": "ROLE_USER", "messageId": "m", "parts": []}}), None, -32602),
        (
            rpc("SendMessage", {"message": {"role": "ROLE_AGENT", "messageId": "m", "parts": [{"text": "x"}]}}),
            None,
            -32602,
        ),
        (rpc("NoSuchMethod", {}), None, -32601),
        (rpc("GetTask", {"id": "t"}), "text/plain", -32005),
        (encode_json_bytes({"jsonrpc": "2.0", "id": 1.5, "method": "GetTask"}), None, -32600),
    ],
    ids=["missing-message-id", "empty-parts", "agent-role", "unknown-method", "content-type", "float-id"],
)
async def test_invalid_requests_keep_their_error_codes_and_data(
    body: bytes, content_type: str | None, code: int
) -> None:
    """Return the JSON-RPC error codes the protobuf path returned for malformed requests."""
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        request_headers = {**headers, "content-type": content_type} if content_type else headers
        status, _, payload = await handler.handle_request("POST", "/a2a", request_headers, body)
        assert status == 200 and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == code
        status, _, payload = await handler.handle_request(
            "GET", "/rest/tasks/one", headers, encode_json_bytes({"id": "two"})
        )
        assert status == 400 and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["message"] == "Conflicting parameter selectors"
    finally:
        await service.aclose()


async def test_operation_runs_once_when_response_needs_protobuf_encoding() -> None:
    """Encode a nine-digit timestamp through protobuf without running the executor again."""
    calls = 0

    async def execute(_message: Message, _context_id: str | None, _task_id: str) -> tuple[TaskStatus, tuple[Any, ...]]:
        nonlocal calls
        calls += 1
        return TaskStatus(state="completed", timestamp="2026-11-28T12:00:00.123456789+00:00"), ()

    service = A2AService(executor=execute)
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        sent = await _operation(handler, "JSONRPC", "SendMessage", message, ("", ""))
        assert sent["task"]["status"]["timestamp"] == "2026-11-28T12:00:00.123456789Z"
        assert ParseDict(sent, proto.SendMessageResponse()).task.status.state == proto.TASK_STATE_COMPLETED
        assert calls == 1
    finally:
        await service.aclose()


@pytest.mark.parametrize("binding", ["JSONRPC", "HTTP+JSON"])
async def test_stream_frames_are_built_from_bytes(binding: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Frame stream events from encoded bytes, with the text JSON encoder unavailable."""
    from vertebra.utils import serializers
    from vertebra.utils.serializers import _json

    def forbidden(*_args: Any, **_kwargs: Any) -> str:
        raise AssertionError("A stream frame went through the text JSON encoder")

    monkeypatch.setattr(serializers, "encode_json", forbidden)
    monkeypatch.setattr(_json, "encode_json", forbidden)
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        if binding == "JSONRPC":
            response = await handler.handle_request("POST", "/a2a", headers, rpc("SendStreamingMessage", message))
        else:
            response = await handler.handle_request("POST", "/rest/message:stream", headers, encode_json_bytes(message))
        stream = response[2]
        assert not isinstance(stream, bytes)
        frames = [decode_json(frame.removeprefix(b"data: ").strip()) async for frame in generator_stream(stream)]
        events = [frame["result"] for frame in frames] if binding == "JSONRPC" else frames
        parsed = [ParseDict(event, proto.StreamResponse()) for event in events]
        assert parsed[0].HasField("task")
        assert parsed[-1].status_update.status.state == proto.TASK_STATE_COMPLETED
    finally:
        await service.aclose()


async def test_rpc_stream_frames_carry_the_request_id() -> None:
    """Put the JSON-RPC request id on every stream frame."""
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        body = encode_json_bytes({"jsonrpc": "2.0", "id": 41, "method": "SendStreamingMessage", "params": message})
        _, _, stream = await handler.handle_request("POST", "/a2a", headers, body)
        assert not isinstance(stream, bytes)
        frames = [decode_json(frame.removeprefix(b"data: ").strip()) async for frame in generator_stream(stream)]
        assert len(frames) >= 2
        assert all(frame["jsonrpc"] == "2.0" and frame["id"] == 41 and "result" in frame for frame in frames)
    finally:
        await service.aclose()


async def test_list_tasks_query_parameters_decode_directly(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decode ListTasks query parameters into the params struct without protobuf."""
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        for index in range(3):
            await _operation(
                handler,
                "HTTP+JSON",
                "SendMessage",
                {"message": {**message["message"], "messageId": f"q{index}"}},
                ("POST", "/message:send"),
            )
        _forbid_protobuf(monkeypatch)
        status, _, payload = await handler.handle_request(
            "GET", "/rest/tasks?pageSize=2&status=TASK_STATE_COMPLETED&includeArtifacts=true", headers, b""
        )
        assert status == 200 and isinstance(payload, bytes)
        page = decode_json(payload)
        assert len(page["tasks"]) == 2 and page["totalSize"] == 3 and page["nextPageToken"]
    finally:
        await service.aclose()


async def test_dynamic_origin_cards_differ_per_host() -> None:
    """Give each request origin interface URLs for its own host."""
    service = A2AService(A2AConfig(agent_card=AgentCard(name="Dynamic")))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        urls = []
        for host in ("one.test", "two.test", "one.test"):
            status, _, body = await handler.handle_request(
                "GET", "/.well-known/agent-card.json", {"host": host, "x-forwarded-proto": "https"}, b""
            )
            assert status == 200 and isinstance(body, bytes)
            urls.append([interface["url"] for interface in decode_json(body)["supportedInterfaces"]])
        assert urls[0] == [
            "https://one.test/a2a",
            "https://one.test/rest",
            "https://one.test/a2a",
            "https://one.test/rest",
        ]
        assert urls[1] == [
            "https://two.test/a2a",
            "https://two.test/rest",
            "https://two.test/a2a",
            "https://two.test/rest",
        ]
        assert urls[2] == urls[0]
    finally:
        await service.aclose()


async def test_native_app_shutdown_closes_the_a2a_service() -> None:
    """Deliver queued webhooks, close the owned client, and release replay buffers on app shutdown."""
    from tests.unit._wire import WireResponse, WireServer
    from vertebra.agent.a2a.models import A2ASendOptions, PushNotificationConfig

    async with WireServer(lambda _: WireResponse(status=204)) as server:
        app = Vertebra()
        plugin = AgentPlugin(AgentPluginConfig(mcp=None, a2a=A2AConfig(allow_insecure_webhooks=True)))
        plugin.mount_native(app)
        service = plugin.a2a_service
        assert service is not None
        config = PushNotificationConfig(url=f"{server.url}/hook")
        task = await service.send_message(
            Message(message_id="hooked", role="user", parts=(TextPart(text="x"),)),
            options=A2ASendOptions(push_notification_config=config),
        )
        await app.shutdown()
        await server.wait_disconnect()
    assert len(server.requests) == 2
    assert service.stream_broker.replay_after_checked(task.task_id, "evt-1") is None


async def test_native_mount_registers_one_shutdown_hook(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject a second mount on one app and still close the A2A service once on shutdown."""
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, a2a=A2AConfig()))
    service = plugin.a2a_service
    assert service is not None
    closes: list[None] = []
    close = service.aclose

    async def counting_close() -> None:
        closes.append(None)
        await close()

    monkeypatch.setattr(service, "aclose", counting_close)
    app = Vertebra()
    plugin.mount_native(app)
    with pytest.raises(ImproperConfigurationError, match="Handler already registered"):
        plugin.mount_native(app)
    await app.shutdown()
    assert closes == [None]


def test_litestar_mount_dispatches_with_normalized_headers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve a Litestar A2A request through `dispatch` with lowercase headers."""
    testing = pytest.importorskip("litestar.testing")

    def forbidden(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("The Litestar endpoint used the public normalizing entry")

    monkeypatch.setattr(A2AHttpHandler, "handle_request", forbidden)
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(agent_card=AgentCard(name="Litestar")),
            a2a_bindings=A2ABindingsConfig(http_json_path="/rest"),
        )
    )
    with testing.create_test_client(route_handlers=[], plugins=[plugin]) as client:
        response = client.post("/rest/message:send", content=encode_json_bytes(message), headers={"A2A-Version": "1.0"})
        assert response.status_code == 200
        assert response.json()["task"]["status"]["state"] == "TASK_STATE_COMPLETED"


@pytest.mark.parametrize("body", [b"{not json", b"", b"[1,"], ids=["garbled", "empty", "truncated"])
async def test_malformed_rpc_body_returns_a_parse_error_response(body: bytes) -> None:
    """Answer a JSON-RPC body that is not JSON with a -32700 error and a null id."""
    service = A2AService()
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        status, response_headers, payload = await handler.handle_request("POST", "/a2a", headers, body)
        assert status == 200 and response_headers["Content-Type"] == "application/json"
        assert isinstance(payload, bytes)
        assert decode_json(payload) == {
            "jsonrpc": "2.0",
            "id": None,
            "error": {"code": -32700, "message": "Invalid JSON payload"},
        }
    finally:
        await service.aclose()


_GRPC_PREFIX = "/lf.a2a.v1.A2AService/"


def _grpc_plugin(**bindings: Any) -> Any:

    return AgentPlugin(
        AgentPluginConfig(
            mcp=None, a2a=A2AConfig(agent_card=AgentCard(name="Grpc")), a2a_bindings=A2ABindingsConfig(**bindings)
        )
    )


async def test_grpc_ingress_mounts_service_routes() -> None:
    """``grpc_ingress`` mounts all eleven A2A gRPC methods as native ``POST`` routes."""
    plugin = _grpc_plugin(grpc_ingress=True)
    app = Vertebra()
    plugin.mount_native(app)
    try:
        grpc_routes = [route for route in app.routes if route.path.startswith(_GRPC_PREFIX)]
        assert len(grpc_routes) == 11
        assert {route.method for route in grpc_routes} == {"POST"}
        assert _GRPC_PREFIX + "SubscribeToTask" in {route.path for route in grpc_routes}
    finally:
        await app.shutdown()


async def test_grpc_ingress_off_registers_no_grpc_routes() -> None:
    """Without ``grpc_ingress`` no gRPC route exists and the route module is never imported."""
    import subprocess
    import sys

    plugin = _grpc_plugin()
    app = Vertebra()
    plugin.mount_native(app)
    try:
        assert not any(route.path.startswith(_GRPC_PREFIX) for route in app.routes)
    finally:
        await app.shutdown()
    script = (
        "import sys\n"
        "from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, AgentCard\n"
        "from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig\n"
        "from vertebra.framework import Vertebra\n"
        "plugin = AgentPlugin(AgentPluginConfig(mcp=None, a2a=A2AConfig(agent_card=AgentCard(name='x')),"
        " a2a_bindings=A2ABindingsConfig()))\n"
        "plugin.mount_native(Vertebra())\n"
        "print('vertebra.agent.a2a.grpc_routes' in sys.modules)\n"
    )
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True, timeout=60)
    assert result.stdout.strip().splitlines()[-1] == "False"


@pytest.mark.parametrize(
    ("bindings", "expected"),
    [
        ({"grpc_ingress": True}, "agent.test:8443"),
        ({"grpc_ingress": True, "grpc_target": "grpc.example.com:443"}, "grpc.example.com:443"),
        ({"grpc_target": "grpc.example.com:443"}, "grpc.example.com:443"),
        ({}, None),
    ],
    ids=["ingress-authority", "ingress-configured-target", "external-target", "no-grpc"],
)
async def test_card_advertises_grpc_interface(bindings: dict[str, Any], expected: str | None) -> None:
    """The GRPC interface uses ``grpc_target`` when set, else the request authority with ``grpc_ingress``."""
    service = A2AService(A2AConfig(agent_card=AgentCard(name="Grpc")))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(**bindings))
        request_headers = {"host": "agent.test:8443", "x-forwarded-proto": "https", "a2a-version": "1.0"}
        status, _, payload = await handler.handle_request("GET", "/.well-known/agent-card.json", request_headers, b"")
        assert status == 200 and isinstance(payload, bytes)
        card = ParseDict(decode_json(payload), proto.AgentCard(), ignore_unknown_fields=True)
        grpc_urls = [item.url for item in card.supported_interfaces if item.protocol_binding == "GRPC"]
        assert grpc_urls == ([] if expected is None else [expected])
    finally:
        await service.aclose()


def test_litestar_mount_rejects_grpc_ingress() -> None:
    """The Litestar mount has no native route table, so ``grpc_ingress`` fails and names the alternative."""
    testing = pytest.importorskip("litestar.testing")
    plugin = _grpc_plugin(grpc_ingress=True)
    with (
        pytest.raises(ValueError, match="register_a2a_grpc"),
        testing.create_test_client(route_handlers=[], plugins=[plugin]),
    ):
        pass


async def test_grpc_require_auth_needs_identity_source() -> None:
    """``grpc_require_auth`` without an identity source fails at mount."""
    plugin = _grpc_plugin(grpc_ingress=True, grpc_require_auth=True)
    app = Vertebra()
    try:
        with pytest.raises(ValueError, match="identity source"):
            plugin.mount_native(app)
    finally:
        await app.shutdown()


async def test_v1_streams_attach_to_the_hub_with_snapshot_prelude_and_rpc_envelope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a native mount with the hub ready, v1.0 streams return a marker and each event is one hub publish."""
    from vertebra.agent.a2a.models import Artifact

    init_transport()
    sse_capture()
    monkeypatch.setattr(streaming, "hub_transport_ready", lambda: True)
    gate = asyncio.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await gate.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(A2AConfig(path="/rpc"), executor=execute)
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        service.mark_native_mount()
        service.set_wire_encoder("1.0", handler._stream_payload)
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))
        status, _, body = await handler.handle_request(
            "POST", "/rpc", headers, rpc("SendStreamingMessage", message), alice
        )
        assert status == 200 and type(body) is TopicSubscription
        assert body.replay == "retained" and body.resume_seq == 1
        prelude = decode_json(body.prelude.removeprefix(b"data: ").strip())
        assert prelude["id"] == "req" and prelude["result"]["task"]["status"]["state"] == "TASK_STATE_WORKING"
        task_id = prelude["result"]["task"]["id"]

        status, _, sub = await handler.handle_request(
            "POST", "/rpc", headers, rpc("SubscribeToTask", {"id": task_id}), alice
        )
        assert type(sub) is TopicSubscription and sub.resume_seq == 0 and sub.topic != body.topic
        sse_captured()
        gate.set()
        frames: list[dict[str, Any]] = []
        async with asyncio.timeout(5):
            while sum(frame["op"] == "terminal" for frame in frames) < 2:
                frames += sse_captured()
                await asyncio.sleep(0.01)
        terminals = [frame for frame in frames if frame["op"] == "terminal"]
        assert {frame["topic"] for frame in terminals} == {body.topic, sub.topic}
        assert all(not frame["assign_id"] and frame["event"] == "" for frame in terminals)
        assert terminals[0]["data"] == terminals[1]["data"]
        assert b"jsonrpc" not in terminals[0]["data"]
        assert decode_json(terminals[0]["data"])["statusUpdate"]["status"]["state"] == "TASK_STATE_COMPLETED"
    finally:
        sse_capture(False)
        await service.aclose()


async def test_v1_hub_streams_never_leak_topics_on_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """A subscribe to a finished task opens no hub stream, and a failure after opening one closes it."""
    init_transport()
    sse_capture()
    monkeypatch.setattr(streaming, "hub_transport_ready", lambda: True)
    service = A2AService(A2AConfig(path="/rpc"))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        service.mark_native_mount()
        service.set_wire_encoder("1.0", handler._stream_payload)
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))
        _, _, payload = await handler.handle_request("POST", "/rpc", headers, rpc("SendMessage", message), alice)
        task_id = decode_json(cast("bytes", payload))["result"]["task"]["id"]
        sse_captured()
        _, _, payload = await handler.handle_request(
            "POST", "/rpc", headers, rpc("SubscribeToTask", {"id": task_id}), alice
        )
        assert isinstance(payload, bytes) and b"error" in payload
        assert service._wire_streams == {}
        assert [frame["op"] for frame in sse_captured()] == []

        def broken_attach(*_: object, **__: object) -> object:
            raise RuntimeError("attach failed")

        monkeypatch.setattr(service, "attach_wire_stream", broken_attach)
        streaming_message = {**message, "message": {**message["message"], "messageId": "m-leak"}}
        await handler.handle_request("POST", "/rpc", headers, rpc("SendStreamingMessage", streaming_message), alice)
        assert service._wire_streams == {}
        ops = [frame["op"] for frame in sse_captured()]
        assert ops.count("configure") == ops.count("close") == 1
    finally:
        sse_capture(False)
        await service.aclose()


@pytest.mark.parametrize("grpc_ingress", [False, True], ids=["http-only", "with-grpc"])
async def test_a2a_native_mount_via_vertebra_plugins_publishes_card_and_registers_single_shutdown(
    monkeypatch: pytest.MonkeyPatch,
    grpc_ingress: bool,
) -> None:
    """Mounting AgentPlugin via Vertebra(plugins=...) mounts A2A routes, discovery card, and one shutdown hook."""
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(
                path="/rpc",
                agent_card_path="/card",
                base_url="https://agent.example",
                agent_card=AgentCard(name="PluginMounted"),
            ),
            a2a_bindings=A2ABindingsConfig(http_json_path="/rest", grpc_ingress=grpc_ingress),
        )
    )
    service = plugin.a2a_service
    assert service is not None
    closes: list[None] = []
    original_close = service.aclose

    async def counting_close() -> None:
        closes.append(None)
        await original_close()

    monkeypatch.setattr(service, "aclose", counting_close)
    app = Vertebra(plugins=[plugin])
    try:
        assert app.plugins.get(AgentPlugin) is plugin
        assert app.state["a2a_service"] is service
        indexed = {(info.method, info.path) for info in app.handler_index.values()}
        assert ("GET", "/card") in indexed
        assert ("POST", "/rpc") in indexed
        assert ("POST", "/rest/message:send") in indexed

        published = {document.path: document for document in app.discovery_documents}
        assert "/card" in published
        assert dict(published["/card"].headers)["A2A-Version"] == "1.0"

        grpc_routes = [route for route in app.routes if route.path.startswith(_GRPC_PREFIX)]
        assert len(grpc_routes) == (11 if grpc_ingress else 0)

        with pytest.raises(ImproperConfigurationError, match="Handler already registered"):
            plugin.mount_native(app)
    finally:
        await app.shutdown()

    assert closes == [None]


@pytest.mark.parametrize("enable_rest", [True, False])
async def test_a2a_enable_rest_toggle_controls_routes_and_card_interfaces(enable_rest: bool) -> None:
    """enable_rest=False omits HTTP+JSON routes and interfaces even when http_json_path is set."""
    service = A2AService(
        A2AConfig(
            path="/rpc",
            agent_card_path="/card",
            enable_rest=enable_rest,
            agent_card=AgentCard(name="RestToggle"),
        )
    )
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        bindings = handler.route_bindings()
        rest_bindings = [route for route in bindings if route[1].startswith("/rest")]
        assert ("POST", "/rpc") in bindings
        if enable_rest:
            assert ("POST", "/rest/message:send") in bindings
        else:
            assert rest_bindings == []

        status, _, payload = await handler.handle_request("GET", "/card", headers, b"")
        assert status == 200 and isinstance(payload, bytes)
        card_document = decode_json(payload)
        card = ParseDict(card_document, proto.AgentCard(), ignore_unknown_fields=True)
        expected_interfaces = [("JSONRPC", "1.0", "http://agent.test/rpc")]
        if enable_rest:
            expected_interfaces.append(("HTTP+JSON", "1.0", "http://agent.test/rest"))
        expected_interfaces.append(("JSONRPC", "0.3.0", "http://agent.test/rpc"))
        if enable_rest:
            expected_interfaces.append(("HTTP+JSON", "0.3.0", "http://agent.test/rest"))
        assert [
            (item.protocol_binding, item.protocol_version, item.url) for item in card.supported_interfaces
        ] == expected_interfaces

        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))
        rpc_status, _, rpc_payload = await handler.handle_request(
            "POST", "/rpc", headers, rpc("SendMessage", message), alice
        )
        assert rpc_status == 200 and isinstance(rpc_payload, bytes)
        task_id = ParseDict(decode_json(rpc_payload)["result"], proto.SendMessageResponse()).task.id

        rest_send_status, _, _ = await handler.handle_request(
            "POST", "/rest/message:send", headers, encode_json_bytes(message), alice
        )
        rest_get_status, _, _ = await handler.handle_request("GET", f"/rest/tasks/{task_id}", headers, b"", alice)
        expected_rest_status = 200 if enable_rest else 404
        assert rest_send_status == expected_rest_status
        assert rest_get_status == expected_rest_status
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    ("scope_paths", "token_audience", "expect_authenticated"),
    [
        ({"raw_path": b"/rpc", "path": "/rpc"}, "https://svc.example.com/rpc", True),
        ({"raw_path": b"", "path": "/rpc"}, "https://svc.example.com/rpc", True),
        ({"path": "/rpc"}, "https://svc.example.com/rpc", True),
        ({"raw_path": b"/rpc/a%20b", "path": "/rpc/a b"}, "https://svc.example.com/rpc/a%20b", True),
        ({"raw_path": b"/rpc/a%20b", "path": "/rpc/a b"}, "https://svc.example.com/rpc/a b", False),
        ({"raw_path": b"/rpc", "path": "/rpc"}, "https://svc.example.com/other", False),
        ({"raw_path": b"", "path": ""}, "https://svc.example.com/rpc", False),
    ],
)
async def test_a2a_request_context_forwards_raw_path_for_iap_audience(
    scope_paths: dict[str, Any],
    token_audience: str,
    expect_authenticated: bool,
) -> None:
    """A2AHttpHandler.request_context forwards non-empty raw_path (falling back on empty bytes) to IAP."""
    key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    public_jwk["kid"] = "iap-a2a-1"
    now = int(time.time())
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": token_audience,
            "sub": "accounts.google.com:77",
            "email": "a2a@example.com",
            "iat": now - 10,
            "exp": now + 300,
        },
        key,
        algorithm="ES256",
        headers={"kid": "iap-a2a-1"},
    )
    iap_source = IapIdentitySource(
        audience=RequestPathAudience("https://svc.example.com"),
        jwks={"keys": [public_jwk]},
    )
    service = A2AService(A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="IapA2A")))
    try:
        handler = A2AHttpHandler(service)
        scope: dict[str, Any] = {"type": "http", "client": ("10.0.0.5", 9000), **scope_paths}
        ctx = await handler.request_context(scope, {IAP_ASSERTION_HEADER: token}, iap_source)
        if expect_authenticated:
            assert ctx.identity.user_id == "accounts.google.com:77"
            assert ctx.identity.email == "a2a@example.com"
            assert ctx.identity.auth_scheme == "iap"
        else:
            assert ctx.identity.user_id is None
            assert ctx.identity.auth_scheme == "anonymous"
    finally:
        await service.aclose()


async def test_v03_routes_notification_id_null_tenant_precedence_multi_version_and_ambient_context() -> None:
    """Verify v0.3 routes handle notifications, null IDs, payload tenant precedence, 0.3 lists, and ambient ctx."""
    from vertebra.agent.core.context import bind_agent_context, reset_agent_context

    service = A2AService(A2AConfig(path="/rpc", tenant_header="X-A2A-Tenant"))
    try:
        handler = A2AHttpHandler(
            service,
            bindings=A2ABindingsConfig(http_json_path="/rest", v03_path="/v03"),
        )
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="tenant-a", auth_scheme="jwt"))
        v03_msg = {"message": {"role": "user", "messageId": "r-v03", "parts": [{"kind": "text", "text": "hi"}]}}
        v03_rest_msg = {"request": {"role": "ROLE_USER", "messageId": "rest-v03", "content": [{"text": "hi"}]}}

        for route_path, req_headers in (
            ("/v03", {"host": "agent.test"}),
            ("/rpc", {"host": "agent.test", "a2a-version": "0.3"}),
        ):
            status, meta, payload = await handler.handle_request(
                "POST",
                route_path,
                req_headers,
                encode_json_bytes({"jsonrpc": "2.0", "method": "message/send", "params": v03_msg}),
                alice,
            )
            assert (status, payload) == (204, b"")
            assert meta["A2A-Version"] == "0.3"

            status, meta, payload = await handler.handle_request(
                "POST",
                route_path,
                req_headers,
                encode_json_bytes({"jsonrpc": "2.0", "id": None, "method": "message/send", "params": v03_msg}),
                alice,
            )
            assert status == 200 and isinstance(payload, bytes)
            assert b'"id":null' in payload
            assert decode_json(payload)["id"] is None

            conflict_headers = {**req_headers, "x-a2a-tenant": "tenant-a"}
            conflict_params = {**v03_msg, "tenant": "tenant-b"}
            status, _, payload = await handler.handle_request(
                "POST",
                route_path,
                conflict_headers,
                rpc("message/send", conflict_params),
                alice,
            )
            assert status == 200 and isinstance(payload, bytes)
            assert decode_json(payload)["error"]["code"] == -32602

        token = bind_agent_context(alice)
        try:
            status, meta, payload = await handler.handle_request(
                "POST",
                "/rest/v1/message:send",
                {"host": "agent.test", "a2a-version": "0.3, 0.3.0"},
                encode_json_bytes(v03_rest_msg),
                None,
            )
            assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
            task_id = decode_json(payload)["task"]["id"]

            for route_path, req_headers in (
                ("/v03", {"host": "agent.test", "a2a-version": "0.3"}),
                ("/rpc", {"host": "agent.test", "a2a-version": "0.3"}),
            ):
                status, meta, payload = await handler.handle_request(
                    "POST", route_path, req_headers, rpc("tasks/get", {"id": task_id}), None
                )
                assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
                assert decode_json(payload)["result"]["id"] == task_id
        finally:
            reset_agent_context(token)
    finally:
        await service.aclose()


async def test_native_mount_extract_headers_preserves_duplicate_iap_assertion() -> None:
    """Keep duplicate security headers in LoweredHeaders.duplicates when extracting native Request headers."""
    from vertebra._vertebra import Request

    key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    public_jwk["kid"] = "iap-dup-1"
    now = int(time.time())
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": "https://svc.example.com/rpc",
            "sub": "accounts.google.com:99",
            "email": "dup@example.com",
            "iat": now - 10,
            "exp": now + 300,
        },
        key,
        algorithm="ES256",
        headers={"kid": "iap-dup-1"},
    )
    iap_source = IapIdentitySource(
        audience=RequestPathAudience("https://svc.example.com"),
        jwks={"keys": [public_jwk]},
    )
    service = A2AService(A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="DupIap")))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        app = _EndpointCapture()
        handler.mount(cast("Vertebra", app), identity_source=iap_source)
        matched_single = app.table.match_with_params("POST", "/rpc")
        assert matched_single is not None
        binding_single, params_single = matched_single
        req_single = Request.from_parts(
            "POST",
            "/rpc",
            rpc("SendMessage", message),
            headers=[
                ("host", "agent.test"),
                ("a2a-version", "1.0"),
                (IAP_ASSERTION_HEADER, token),
            ],
            path_params=params_single,
        )
        status_single, _, body_single = await binding_single.handler(req_single)
        assert status_single == 200 and isinstance(body_single, bytes)
        task_id = decode_json(body_single)["result"]["task"]["id"]

        matched_dup = app.table.match_with_params("GET", f"/rest/tasks/{task_id}")
        assert matched_dup is not None
        binding_dup, params_dup = matched_dup
        req_dup = Request.from_parts(
            "GET",
            f"/rest/tasks/{task_id}",
            b"",
            headers=[
                ("host", "agent.test"),
                ("a2a-version", "1.0"),
                ("a2a-extensions", "https://example.test/ext-1"),
                ("a2a-extensions", "https://example.test/ext-2"),
                (IAP_ASSERTION_HEADER, token),
                (IAP_ASSERTION_HEADER, token),
            ],
            path_params=params_dup,
        )
        status_dup, _, _ = await binding_dup.handler(req_dup)
        assert status_dup == 404
    finally:
        await service.aclose()


def test_a2a_config_validates_tenant_header_token() -> None:
    """A2AConfig defaults tenant_header to X-A2A-Tenant, allows None, and accepts valid tokens."""
    default_cfg = A2AConfig()
    assert default_cfg.tenant_header == "X-A2A-Tenant"
    assert default_cfg.agent_card_route_opt == {}

    disabled_cfg = A2AConfig(tenant_header=None)
    assert disabled_cfg.tenant_header is None

    custom_cfg = A2AConfig(tenant_header="X-Custom_Tenant.1")
    assert custom_cfg.tenant_header == "X-Custom_Tenant.1"


@pytest.mark.parametrize(
    "invalid",
    ["", "   ", "X-A2A-Tenant ", " X-A2A-Tenant", "X A2A", "X-Tenant:1", "X-Tenant\r\nBad", "X-Ü"],
)
def test_a2a_config_rejects_invalid_tenant_header_token(invalid: str) -> None:
    """A2AConfig rejects invalid tenant_header tokens with ValueError."""
    with pytest.raises(ValueError, match="tenant_header"):
        A2AConfig(tenant_header=invalid)


async def test_a2a_tenant_header_fallback_precedence_and_fail_closed_auth() -> None:
    """Enforce path > payload > header precedence and fail-closed authorize_tenant across JSON-RPC and HTTP+JSON."""
    allowed_pairs = {("alice", "red"), ("alice", "green")}

    async def authorize_tenant(ctx: AgentContext, tenant: str) -> bool:
        return (ctx.identity.user_id, tenant) in allowed_pairs

    service = A2AService(A2AConfig(path="/rpc", agent_card=AgentCard(name="TenantAgent")))
    try:
        handler = A2AHttpHandler(
            service,
            bindings=A2ABindingsConfig(http_json_path="/rest", authorize_tenant=authorize_tenant),
        )
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))

        status, _, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**headers, "X-A2A-Tenant": "  green  "},
            rpc("SendMessage", message),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        rpc_resp = decode_json(payload)
        assert "result" in rpc_resp
        green_task = ParseDict(rpc_resp["result"], proto.SendMessageResponse()).task

        status, _, payload = await handler.handle_request(
            "GET",
            f"/rest/tasks/{green_task.id}",
            {**headers, "x-a2a-tenant": "green"},
            b"",
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        assert ParseDict(decode_json(payload), proto.Task()).id == green_task.id

        status, _, payload = await handler.handle_request(
            "GET",
            f"/rest/tasks/{green_task.id}",
            {**headers, "x-a2a-tenant": "red"},
            b"",
            alice,
        )
        assert status == 404

        status, _, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**headers, "X-A2A-Tenant": "blue"},
            rpc("SendMessage", {**message, "tenant": "green"}),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        assert "result" in decode_json(payload)

        status, _, payload = await handler.handle_request(
            "GET",
            "/rest/green/tasks",
            {**headers, "X-A2A-Tenant": "blue"},
            b"",
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        listed_ids = [t.id for t in ParseDict(decode_json(payload), proto.ListTasksResponse()).tasks]
        assert green_task.id in listed_ids

        status, _, payload = await handler.handle_request(
            "POST",
            "/rest/red/message:send",
            {**headers, "X-A2A-Tenant": "green"},
            encode_json_bytes({**message, "tenant": "green"}),
            alice,
        )
        assert status == 400 and isinstance(payload, bytes)
        assert "Conflicting tenant selectors" in decode_json(payload)["error"]["message"]

        status, _, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**headers, "X-A2A-Tenant": "blue"},
            rpc("SendMessage", message),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32602

        status, _, payload = await handler.handle_request(
            "GET",
            "/rest/tasks",
            {**headers, "X-A2A-Tenant": "green"},
            b"",
            None,
        )
        assert status == 400 and isinstance(payload, bytes)
        assert "Tenant is unavailable" in decode_json(payload)["error"]["message"]
    finally:
        await service.aclose()


async def test_a2a_tenant_header_disabled_when_none_and_supports_custom_header_name() -> None:
    """Setting tenant_header=None disables fallback completely; custom names match case-insensitively."""
    disabled_service = A2AService(A2AConfig(path="/rpc", tenant_header=None))
    custom_service = A2AService(A2AConfig(path="/rpc", tenant_header="X-Org-Tenant"))
    try:
        disabled_handler = A2AHttpHandler(disabled_service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        custom_handler = A2AHttpHandler(custom_service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))

        status, _, payload = await disabled_handler.handle_request(
            "POST",
            "/rpc",
            {**headers, "X-A2A-Tenant": "forbidden-tenant"},
            rpc("SendMessage", message),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        assert "result" in decode_json(payload)

        status, _, payload = await custom_handler.handle_request(
            "GET",
            "/rest/tasks",
            {**headers, "x-org-tenant": "blue"},
            b"",
            alice,
        )
        assert status == 400 and isinstance(payload, bytes)
        assert "Tenant is unavailable" in decode_json(payload)["error"]["message"]

        status, _, payload = await custom_handler.handle_request(
            "GET",
            "/rest/tasks",
            {**headers, "X-ORG-TENANT": "red"},
            b"",
            alice,
        )
        assert status == 200
    finally:
        await disabled_service.aclose()
        await custom_service.aclose()


async def test_native_a2a_mount_applies_agent_card_route_opt_without_hardcoding_csrf() -> None:
    """A2AHttpHandler.mount applies agent_card_route_opt strictly on the Agent Card route."""
    default_service = A2AService(A2AConfig(agent_card=AgentCard(name="DefaultOpt")))
    custom_service = A2AService(
        A2AConfig(
            agent_card=AgentCard(name="CustomOpt"),
            agent_card_route_opt={"exclude_from_auth": True, "card_scope": "public"},
        )
    )
    try:
        default_app = Vertebra()
        A2AHttpHandler(default_service, bindings=A2ABindingsConfig()).mount(default_app)
        default_card_routes = [r for r in default_app.routes if r.path == "/.well-known/agent-card.json"]
        assert default_card_routes
        for route in default_card_routes:
            assert "exclude_from_csrf" not in route.opt
            assert route.opt == {}

        custom_app = Vertebra()
        A2AHttpHandler(custom_service, bindings=A2ABindingsConfig()).mount(custom_app)
        custom_card_routes = [r for r in custom_app.routes if r.path == "/.well-known/agent-card.json"]
        assert custom_card_routes
        for route in custom_card_routes:
            assert route.opt == {"exclude_from_auth": True, "card_scope": "public"}
        rpc_routes = [r for r in custom_app.routes if r.path == "/a2a"]
        assert rpc_routes
        for route in rpc_routes:
            assert "card_scope" not in route.opt
            assert "exclude_from_auth" not in route.opt
    finally:
        await default_service.aclose()
        await custom_service.aclose()


async def test_a2a_tenant_header_fallback_and_auth_on_v03_rpc_and_rest() -> None:
    """Apply X-A2A-Tenant fallback and authorize_tenant identically on A2A 0.3 JSON-RPC and REST."""
    allowed_pairs = {("alice", "red"), ("alice", "green")}

    async def authorize_tenant(ctx: AgentContext, tenant: str) -> bool:
        return (ctx.identity.user_id, tenant) in allowed_pairs

    service = A2AService(A2AConfig(path="/rpc", agent_card=AgentCard(name="TenantV03")))
    try:
        handler = A2AHttpHandler(
            service,
            bindings=A2ABindingsConfig(http_json_path="/rest", authorize_tenant=authorize_tenant),
        )
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))
        v03_headers = {"host": "agent.test", "a2a-version": "0.3"}
        v03_msg = {"message": {"role": "user", "messageId": "m-v03", "parts": [{"kind": "text", "text": "hello"}]}}
        v03_rest_msg = {"request": {"role": "ROLE_USER", "messageId": "m-v03-rest", "content": [{"text": "hello"}]}}

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**v03_headers, "X-A2A-Tenant": "green"},
            rpc("message/send", v03_msg),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rpc_task_id = decode_json(payload)["result"]["id"]

        status, meta, payload = await handler.handle_request(
            "GET",
            f"/rest/v1/tasks/{rpc_task_id}",
            {**v03_headers, "x-a2a-tenant": "green"},
            b"",
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["id"] == rpc_task_id

        status, meta, _ = await handler.handle_request(
            "GET",
            f"/rest/v1/tasks/{rpc_task_id}",
            {**v03_headers, "x-a2a-tenant": "red"},
            b"",
            alice,
        )
        assert status == 404 and meta["A2A-Version"] == "0.3"

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**v03_headers, "X-A2A-Tenant": "blue"},
            rpc("message/send", v03_msg),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32602

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rest/v1/message:send",
            {**v03_headers, "X-A2A-Tenant": "green"},
            encode_json_bytes(v03_rest_msg),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rest_task_id = decode_json(payload)["task"]["id"]
        status, meta, _ = await handler.handle_request(
            "GET",
            f"/rest/v1/tasks/{rest_task_id}",
            {**v03_headers, "X-A2A-Tenant": "green"},
            b"",
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3"

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rest/v1/message:send",
            {**v03_headers, "X-A2A-Tenant": "blue"},
            encode_json_bytes(v03_rest_msg),
            alice,
        )
        assert status == 400 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
    finally:
        await service.aclose()


async def test_a2a_agent_card_matches_weak_current_etag(monkeypatch: pytest.MonkeyPatch) -> None:
    """A2A agent card returns 304 when current ETag is weak and If-None-Match carries the matching strong tag."""
    service = A2AService(A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="WeakTag")))
    try:
        handler = A2AHttpHandler(service)
        monkeypatch.setattr(A2AHttpHandler, "_card_etag", staticmethod(lambda _body: 'W/"abc"'))
        status, meta, payload = await handler.handle_request(
            "GET",
            "/card",
            {"host": "agent.test", "if-none-match": '"abc"'},
            b"",
        )
        assert status == 304
        assert meta["ETag"] == 'W/"abc"'
        assert payload == b""
    finally:
        await service.aclose()
