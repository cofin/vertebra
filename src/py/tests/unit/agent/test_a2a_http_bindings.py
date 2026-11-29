"""Exercise native A2A HTTP wire contracts using official protobuf types."""

import asyncio
from collections.abc import AsyncIterable, Mapping
from typing import Any

import pytest
from a2a.types import a2a_pb2 as proto
from google.protobuf.json_format import ParseDict

from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, A2AHttpHandler, A2AService, AgentCard
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.framework import App
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.serializers import decode_json, encode_json_bytes

headers = {"host": "agent.test", "a2a-version": "1.0.1"}
message = {"message": {"role": "ROLE_USER", "messageId": "m1", "parts": [{"text": "hello"}]}}


def rpc(method: str, params: Mapping[str, object]) -> bytes:
    """Build an A2A 1.0 JSON-RPC request."""
    return encode_json_bytes({"jsonrpc": "2.0", "id": "req", "method": method, "params": dict(params)})


@pytest.mark.anyio
@pytest.mark.parametrize("binding", ["JSONRPC", "HTTP+JSON"])
async def test_official_http_operations_keep_the_remote_trace(binding: str) -> None:
    """Correlate task spans and isolate telemetry from the stream consumer's context."""
    trace = TraceContext.generate()
    request_headers = {**headers, "traceparent": trace.format()}
    service = A2AService(A2AConfig(path="/rpc"))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        for operation, path in (("SendMessage", "/message:send"), ("SendStreamingMessage", "/message:stream")):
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

                assert len(await asyncio.create_task(consume(response))) >= 2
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


@pytest.mark.anyio
async def test_official_http_contract_and_caller_scope() -> None:
    """Round-trip between official JSON-RPC and REST with the same caller scope."""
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
        card = ParseDict(card_document, proto.AgentCard())
        assert [(item.protocol_binding, item.url) for item in card.supported_interfaces] == [
            ("JSONRPC", "http://agent.test/rpc"),
            ("HTTP+JSON", "http://agent.test/rest"),
        ]
        assert (await handler.handle_request("GET", "/card", {**headers, "if-none-match": metadata["ETag"]}, b""))[
            0
        ] == 304
        status, metadata, payload = await handler.handle_request(
            "POST", "/rpc", headers, rpc("SendMessage", message), alice
        )
        assert status == 200 and metadata["Content-Type"] == "application/json" and isinstance(payload, bytes)
        response = decode_json(payload)
        assert response["jsonrpc"] == "2.0" and response["id"] == "req"
        task = ParseDict(response["result"], proto.SendMessageResponse()).task
        assert task.status.state == proto.TASK_STATE_COMPLETED

        status, metadata, payload = await handler.handle_request(
            "GET", f"/rest/tasks/{task.id}?historyLength=1", headers, b"", alice
        )
        assert status == 200 and metadata["Content-Type"] == "application/a2a+json" and isinstance(payload, bytes)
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
        assert decode_json(payload)["error"]["details"][0]["reason"] == "TASK_NOT_FOUND"

        status, _, payload = await handler.handle_request("POST", "/rpc", headers, rpc("message/send", message))
        assert status == 200 and isinstance(payload, bytes) and decode_json(payload)["error"]["code"] == -32601
        v03 = {"message": {"role": "user", "messageId": "v03", "parts": [{"kind": "text", "text": "hello"}]}}
        status, _, payload = await handler.handle_request("POST", "/v03", {}, rpc("message/send", v03))
        assert status == 200 and isinstance(payload, bytes) and "result" in decode_json(payload)
    finally:
        await service.aclose()


@pytest.mark.anyio
async def test_v03_path_must_differ_from_the_jsonrpc_path() -> None:
    """Reject bindings that mount the 0.3 route on the A2A 1.0 JSON-RPC path."""
    service = A2AService(A2AConfig(path="/rpc"))
    try:
        with pytest.raises(ValueError, match=r"0\.3 path"):
            A2AHttpHandler(service, bindings=A2ABindingsConfig(v03_path="/rpc"))
    finally:
        await service.aclose()


@pytest.mark.anyio
async def test_http_sse_wraps_results_and_validates_before_streaming() -> None:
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
        for path, body in (
            ("/a2a", rpc("SendStreamingMessage", message)),
            (
                "/rest/message:stream",
                encode_json_bytes({**message, "message": {**message["message"], "messageId": "m2"}}),
            ),
        ):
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
            assert (
                ParseDict(frames[-1], proto.StreamResponse()).status_update.status.state == proto.TASK_STATE_COMPLETED
            )
    finally:
        await service.aclose()


@pytest.mark.anyio
async def test_native_plugin_dispatches_task_actions_with_trusted_identity() -> None:
    """Resolve both principals at registered native routes and reject an unrelated tenant."""
    from vertebra._vertebra import Request
    from vertebra.agent.core.identity import IdentityRequest
    from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
    from vertebra.framework import App
    from vertebra.server._dispatch import compile_handler_spec
    from vertebra.server._routing import RouterTable

    class TestIdentitySource:
        def resolve(self, request: IdentityRequest) -> CallerIdentity | None:
            raise AssertionError("Native routing must use the asynchronous identity resolver")

        async def resolve_async(self, request: IdentityRequest) -> CallerIdentity | None:
            principal = request.headers.get("authorization")
            return CallerIdentity(user_id=principal, tenant_id="red", auth_scheme="jwt") if principal else None

    app = App()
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
    table = RouterTable()
    for entry in app.handler_index.values():
        table.add_route(entry.method, entry.path, app._handlers[entry.handler_id], handler_id=entry.handler_id)

    async def dispatch(method: str, path: str, principal: str, body: bytes = b"") -> tuple[int, dict[str, Any]]:
        binding = table.match(method, path)
        assert binding is not None
        request = Request.from_parts(
            method,
            path,
            body,
            handler_id=binding.handler_id,
            headers=list({**headers, "Authorization": principal}.items()),
        )
        response_status, _, content = await compile_handler_spec(binding.handler).invoker(request)
        assert isinstance(content, bytes)
        return response_status, decode_json(content)

    try:
        status, card = await dispatch("GET", "/.well-known/agent-card.json", "alice")
        assert status == 200
        assert [interface["protocolBinding"] for interface in card["supportedInterfaces"]] == ["JSONRPC", "HTTP+JSON"]
        status, response = await dispatch(
            "POST", "/rest/red/message:send", "alice", encode_json_bytes({**message, "futureField": "opaque"})
        )
        assert status == 200
        task_id = ParseDict(response, proto.SendMessageResponse()).task.id
        assert (await dispatch("GET", f"/rest/red/tasks/{task_id}", "alice"))[0] == 200
        assert (await dispatch("GET", f"/rest/red/tasks/{task_id}", "bob"))[0] == 404
        assert (await dispatch("GET", f"/rest/blue/tasks/{task_id}", "alice"))[0] == 400
        status, response = await dispatch("POST", f"/rest/red/tasks/{task_id}:cancel", "alice")
        assert status == 400 and response["error"]["details"][0]["reason"] == "TASK_NOT_CANCELABLE"
        for verb, path, reason in (
            ("POST", f"/rest/red/tasks/{task_id}:subscribe", "UNSUPPORTED_OPERATION"),
            ("GET", f"/rest/red/tasks/{task_id}/pushNotificationConfigs", "PUSH_NOTIFICATION_NOT_SUPPORTED"),
            ("GET", "/rest/red/extendedAgentCard", "UNSUPPORTED_OPERATION"),
        ):
            status, response = await dispatch(verb, path, "alice")
            assert status == 400 and response["error"]["details"][0]["reason"] == reason
    finally:
        await service.aclose()


@pytest.mark.anyio
async def test_native_primed_stream_closes_if_client_disconnects_before_first_frame() -> None:
    """Release the subscription even if the HTTP response body is never iterated."""
    import anyio

    from vertebra.agent.a2a import Artifact, Message, TaskStatus

    gate = anyio.Event()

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
        await asyncio.ensure_future(payload.aclose())
        assert service.stream_broker.active_stream_ids() == ()
        span = next(
            span for span in service.telemetry.span_exporter.get_spans() if span.name == "a2a.rpc.SendStreamingMessage"
        )
        assert span.status_code == 499 and span.trace_id == trace.trace_id
    finally:
        gate.set()
        await service.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize("v03_only", [False, True])
async def test_native_plugin_defaults_to_official_jsonrpc_with_explicit_v03_selection(v03_only: bool) -> None:
    """Expose the advertised JSON-RPC endpoint with either conventional URL spelling."""
    from vertebra._vertebra import Request
    from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
    from vertebra.framework import App
    from vertebra.server._dispatch import compile_handler_spec

    guard_paths: list[str] = []

    def record_guard(request: Request) -> None:
        guard_paths.append(request.path)

    app = App(guards=[record_guard])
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
        assert guard_paths == (["/a2a"] if v03_only else ["/a2a", "/a2a/"])
    finally:
        await service.aclose()


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_fixed_origin_card_is_published_on_mount() -> None:
    """A card with a configured base URL is published with the route's body, ETag, and version header."""
    service = A2AService(
        A2AConfig(
            path="/rpc", agent_card_path="/card", base_url="https://agent.example", agent_card=AgentCard(name="X")
        )
    )
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig())
        app = App()
        handler.mount(app)
        published = {document.path: document for document in app.discovery_documents}
        document = published["/card"]
        assert dict(document.headers)["A2A-Version"] == "1.0"
        status, metadata, payload = await handler.handle_request("GET", "/card", {}, b"")
        assert (status, payload, metadata["ETag"]) == (200, document.body, document.etag)
        assert document.preflight_headers == ()
    finally:
        await service.aclose()


@pytest.mark.anyio
async def test_dynamic_origin_card_is_not_published() -> None:
    """A card whose URLs follow request headers stays on the Python route."""
    service = A2AService(A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="X")))
    try:
        handler = A2AHttpHandler(service, bindings=A2ABindingsConfig())
        app = App()
        handler.mount(app)
        assert "/card" not in {document.path for document in app.discovery_documents}
    finally:
        await service.aclose()
