"""Run the official gRPC stub against the Vertebra request handler over a real socket."""

import asyncio
import importlib.util
import tomllib
from collections.abc import Callable
from contextlib import aclosing
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import grpc
import pytest
from a2a.types import a2a_pb2 as proto
from a2a.types.a2a_pb2_grpc import A2AServiceStub

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.grpc import register_a2a_grpc
from vertebra.agent.a2a.grpc_routes import call_context, call_metadata
from vertebra.agent.a2a.models import Artifact, Message, TaskStatus
from vertebra.agent.a2a.sdk import A2ARequestHandler
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.a2a.signing import create_a2a_card_signer
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import CallableIdentitySource, IdentityRequest
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import MissingDependencyError
from vertebra.utils import module_loader
from vertebra.utils.concurrency import TaskGroup


async def test_official_grpc_peer_uses_same_service_and_identity() -> None:
    """Scope unary and streaming operations using trusted caller identity."""
    alice = CallerIdentity(user_id="alice", tenant_id="stock", auth_scheme="connection")
    bob = CallerIdentity(user_id="bob", tenant_id="stock", auth_scheme="connection")
    finish = asyncio.Event()

    def resolve(request: IdentityRequest) -> CallerIdentity | None:
        assert request.peer == "127.0.0.1"
        return {"alice": alice, "bob": bob}.get(request.headers.get("x-fixture-caller", ""))

    async def execute(
        message: Message, context_id: str | None, task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        if message.message_id == "subscribe":
            await finish.wait()
        return TaskStatus(state="completed"), ()

    async with aclosing(A2AService(executor=execute)) as service:
        server = grpc.aio.server()
        register_a2a_grpc(
            server,
            A2ARequestHandler(service),
            identity_source=CallableIdentitySource(resolver=resolve),
            require_auth=True,
        )
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
                create_stub: Callable[[grpc.aio.Channel], Any] = A2AServiceStub
                stub = create_stub(channel)
                trace = TraceContext.generate()
                authorization = (("a2a-version", "1.0"), ("x-fixture-caller", "alice"), ("traceparent", trace.format()))
                sender = proto.SendMessageRequest(
                    tenant="stock",
                    message=proto.Message(message_id="one", role=proto.ROLE_USER, parts=[proto.Part(text="hello")]),
                )
                sent = await stub.SendMessage(sender, metadata=authorization, timeout=3)
                assert sent.task.status.state == proto.TASK_STATE_COMPLETED
                assert (
                    service.get_task(sent.task.id, AgentContext(identity=alice), tenant="stock").task_id == sent.task.id
                )
                query = proto.GetTaskRequest(id=sent.task.id, tenant="stock")
                fetched = await stub.GetTask(query, metadata=authorization, timeout=3)
                assert fetched.id == sent.task.id

                denied = (("a2a-version", "1.0"), ("x-fixture-caller", "bob"))
                with pytest.raises(grpc.aio.AioRpcError) as error:
                    await stub.GetTask(query, metadata=denied, timeout=3)
                assert error.value.code() is grpc.StatusCode.NOT_FOUND

                with pytest.raises(grpc.aio.AioRpcError) as error:
                    await stub.GetTask(query, metadata=(("a2a-version", "1.0"),), timeout=3)
                assert error.value.code() is grpc.StatusCode.UNAUTHENTICATED

                with pytest.raises(grpc.aio.AioRpcError) as error:
                    await stub.GetTask(query, metadata=(("a2a-version", "1.1"),), timeout=3)
                assert error.value.code() is grpc.StatusCode.FAILED_PRECONDITION

                sender.message.message_id = "two"
                stream = stub.SendStreamingMessage(sender, metadata=authorization, timeout=3)
                events = [event async for event in stream]
                assert events[0].WhichOneof("payload") == "task"
                assert events[-1].status_update.status.state == proto.TASK_STATE_COMPLETED
                spans = service.telemetry.span_exporter.drain_spans()
                for operation in ("SendMessage", "SendStreamingMessage"):
                    rpc_span = next(span for span in spans if span.name == f"a2a.rpc.{operation}")
                    assert rpc_span.trace_id == trace.trace_id and rpc_span.parent_span_id == trace.span_id
                    assert any(
                        span.name == "a2a.task.transition"
                        and span.trace_id == trace.trace_id
                        and span.parent_span_id == rpc_span.span_id
                        for span in spans
                    )

                sender.message.message_id = "subscribe"
                sender.configuration.return_immediately = True
                started = await stub.SendMessage(sender, metadata=authorization, timeout=3)
                stream = stub.SubscribeToTask(
                    proto.SubscribeToTaskRequest(id=started.task.id, tenant="stock"),
                    metadata=authorization,
                    timeout=3,
                )
                updates = aiter(stream)
                assert (await anext(updates)).task.id == started.task.id
                finish.set()
                assert (await anext(updates)).status_update.status.state == proto.TASK_STATE_COMPLETED
                with pytest.raises(StopAsyncIteration):
                    await anext(updates)
        finally:
            await server.stop(grace=0)


class _Frames:
    """Embedded stream sink keyed by request id."""

    def __init__(self) -> None:
        self.by_request: dict[int, list[tuple[int, dict[bytes, bytes], bytes]]] = {}

    def __call__(self, req_id: int, _status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
        self.by_request.setdefault(req_id, []).append((flags, dict(headers), body))
        return True

    def messages(self, req_id: int) -> list[bytes]:
        return [body[5:] for _flags, _headers, body in self.by_request[req_id] if body]

    def trailers(self, req_id: int) -> dict[bytes, bytes]:
        from vertebra._vertebra import STREAM_FLAG_TRAILERS

        return next(headers for flags, headers, _ in reversed(self.by_request[req_id]) if flags & STREAM_FLAG_TRAILERS)


class _NativeGrpc:
    """Call native A2A gRPC routes in-process with ``Request.from_parts``."""

    def __init__(self, routes: dict[str, Any], frames: _Frames) -> None:
        self.routes = routes
        self.frames = frames
        self.next_id = 9000

    async def call(
        self, method: str, message: Any, metadata: tuple[tuple[str, str], ...]
    ) -> tuple[list[bytes], dict[bytes, bytes]]:
        from vertebra._vertebra import Request

        self.next_id += 1
        body = message.SerializeToString()
        framed = b"\x00" + len(body).to_bytes(4, "big") + body
        headers = [("content-type", "application/grpc"), *metadata]
        request = Request.from_parts("POST", f"/lf.a2a.v1.A2AService/{method}", framed, self.next_id, 1, headers)
        await self.routes[method](request)
        return self.frames.messages(self.next_id), self.frames.trailers(self.next_id)


@pytest.fixture
async def native_grpc() -> Any:
    """Mount the native A2A gRPC routes on a real ``Vertebra`` over a real ``A2AService``."""
    from vertebra._vertebra import _set_stream_sink, init_transport
    from vertebra.agent.a2a.grpc_routes import mount_a2a_grpc
    from vertebra.framework.app import Vertebra

    alice = CallerIdentity(user_id="alice", tenant_id="stock", auth_scheme="connection")
    bob = CallerIdentity(user_id="bob", tenant_id="stock", auth_scheme="connection")
    gate = asyncio.Event()

    def resolve(request: IdentityRequest) -> CallerIdentity | None:
        return {"alice": alice, "bob": bob}.get(request.headers.get("x-fixture-caller", ""))

    async def execute(
        message: Message, context_id: str | None, task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        if message.message_id.startswith("gated"):
            await gate.wait()
        return TaskStatus(state="completed"), ()

    init_transport()
    frames = _Frames()
    _set_stream_sink(frames)
    async with aclosing(A2AService(A2AConfig(allow_insecure_webhooks=True), executor=execute)) as service:
        app = Vertebra()
        mount_a2a_grpc(
            app, A2ARequestHandler(service), identity_source=CallableIdentitySource(resolver=resolve), require_auth=True
        )
        routes = {route.path.rpartition("/")[2]: route.handler for route in app.routes}
        yield SimpleNamespace(client=_NativeGrpc(routes, frames), app=app, service=service, gate=gate)
    _set_stream_sink(None)


_ALICE = (("a2a-version", "1.0"), ("x-fixture-caller", "alice"))


def _send(message_id: str, *, immediate: bool = False) -> proto.SendMessageRequest:
    request = proto.SendMessageRequest(
        tenant="stock",
        message=proto.Message(message_id=message_id, role=proto.ROLE_USER, parts=[proto.Part(text="hello")]),
    )
    if immediate:
        request.configuration.return_immediately = True
    return request


def _status(trailers: dict[bytes, bytes]) -> int:
    return int(trailers[b"grpc-status"])


async def test_mount_registers_every_service_method(native_grpc: Any) -> None:
    """Every ``lf.a2a.v1.A2AService`` method is a ``POST`` route tagged ``grpc``."""
    service = proto.DESCRIPTOR.services_by_name["A2AService"]
    expected = {f"/{service.full_name}/{method.name}" for method in service.methods}
    routes = [route for route in native_grpc.app.routes if route.path.startswith("/lf.a2a.v1.A2AService/")]
    assert {route.path for route in routes} == expected
    assert len(routes) == 11
    assert all(route.method == "POST" and route.tags == ("grpc",) for route in routes)


@pytest.mark.parametrize(
    ("pairs", "headers", "version", "extensions"),
    [
        ([("a2a-version", "1.0"), ("x-a", "1")], {"a2a-version": "1.0", "x-a": "1"}, "1.0", ()),
        ([("x-a", "1"), ("x-a", "2")], {"x-a": ""}, "", ()),
        ([("a2a-version", "1.0"), ("a2a-version", "1.0")], {"a2a-version": ""}, "", ()),
        (
            [("a2a-extensions", "urn:a"), ("a2a-extensions", "urn:b"), ("x-bin", b"\x00")],
            {"a2a-extensions": ""},
            "",
            ("urn:a", "urn:b"),
        ),
        (
            [
                ("a2a-extensions", "https://ext.a"),
                ("x-a2a-extensions", "https://ext.b"),
                ("x-a2a-extensions", "https://ext.c"),
                ("x-a2a-extensions-bin", b"\x00"),
                ("x-a2a-extensions", b"\x01"),
            ],
            {"a2a-extensions": "https://ext.a", "x-a2a-extensions": ""},
            "",
            ("https://ext.a", "https://ext.b", "https://ext.c"),
        ),
    ],
)
def test_call_metadata_matches_grpcio_builder_rules(
    pairs: list[tuple[str, Any]], headers: dict[str, str], version: str, extensions: tuple[str, ...]
) -> None:
    """Duplicate keys and versions become ``""``; extensions are collected; binary values are skipped."""
    metadata = call_metadata(pairs)
    assert (metadata.headers, metadata.version, metadata.extensions) == (headers, version, extensions)


@pytest.mark.parametrize(
    ("pairs", "expected"),
    [
        (
            [("a2a-extensions", "https://ext.a"), ("x-a2a-extensions", "https://ext.b, https://ext.c")],
            {"https://ext.a", "https://ext.b", "https://ext.c"},
        ),
        (
            [
                ("a2a-extensions", "https://ext.a"),
                ("x-a2a-extensions", "https://ext.b"),
                ("x-a2a-extensions-bin", b"\x00"),
                ("x-a2a-extensions", b"\x01"),
            ],
            {"https://ext.a", "https://ext.b"},
        ),
    ],
)
def test_call_context_collects_legacy_and_current_extensions(
    pairs: list[tuple[str, str | bytes]], expected: set[str]
) -> None:
    """Both ``a2a-extensions`` and ``x-a2a-extensions`` populate ``requested_extensions``."""

    async def load_context() -> AgentContext:
        return AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="stock", auth_scheme="connection"))

    context = call_context(call_metadata(pairs), load_context)
    assert context.requested_extensions == expected


def test_create_a2a_card_signer_hint_pins_a2a_sdk_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing ``a2a.utils.signing`` raises a hint pinning ``a2a-sdk[signing]>=1.4.1``."""
    original_import_optional = module_loader.import_optional

    def hide_signing(module_name: str) -> Any | None:
        if module_name == "a2a.utils.signing":
            return None
        return original_import_optional(module_name)

    monkeypatch.setattr(module_loader, "import_optional", hide_signing)
    with pytest.raises(MissingDependencyError) as exc_info:
        create_a2a_card_signer(b"test-token-placeholder", algorithm="HS256", key_id="k1")
    assert "a2a-sdk[signing]>=1.4.1" in exc_info.value.hint


@pytest.mark.parametrize("missing_module", ["google.rpc.status_pb2", "google.rpc.error_details_pb2"])
def test_grpc_routes_protobuf_hint_pins_a2a_sdk_floor(monkeypatch: pytest.MonkeyPatch, missing_module: str) -> None:
    """Missing A2A gRPC protobuf modules raise a hint pinning ``a2a-sdk[signing]>=1.4.1``."""
    original_import_optional = module_loader.import_optional

    def hide_module(module_name: str) -> Any | None:
        if module_name == missing_module:
            return None
        return original_import_optional(module_name)

    monkeypatch.setattr(module_loader, "import_optional", hide_module)
    module_path = Path(__file__).resolve().parents[4] / "vertebra" / "agent" / "a2a" / "grpc_routes.py"
    spec = importlib.util.spec_from_file_location("_a2a_grpc_routes_probe", module_path)
    assert spec is not None and spec.loader is not None
    probe = importlib.util.module_from_spec(spec)
    with pytest.raises(MissingDependencyError) as exc_info:
        spec.loader.exec_module(probe)
    assert "a2a-sdk[signing]>=1.4.1" in exc_info.value.hint


def test_pyproject_pins_a2a_sdk_signing_floor() -> None:
    """``test-protocols`` requires ``a2a-sdk[signing]>=1.4.1`` without git pins."""
    pyproject_path = Path(__file__).resolve().parents[6] / "pyproject.toml"
    with pyproject_path.open("rb") as handle:
        manifest = tomllib.load(handle)
    test_protocols = manifest["dependency-groups"]["test-protocols"]
    assert "a2a-sdk[signing]>=1.4.1" in test_protocols
    assert not any("git+" in dep for dep in test_protocols)


async def test_native_send_message_and_get_task_share_identity_scope(native_grpc: Any) -> None:
    """Alice reads her task; Bob gets 5; anonymous gets 16; version 1.1 gets 9."""
    client = native_grpc.client
    messages, trailers = await client.call("SendMessage", _send("one"), _ALICE)
    assert _status(trailers) == 0
    sent = proto.SendMessageResponse.FromString(messages[0])
    assert sent.task.status.state == proto.TASK_STATE_COMPLETED
    query = proto.GetTaskRequest(id=sent.task.id, tenant="stock")
    messages, trailers = await client.call("GetTask", query, _ALICE)
    assert proto.Task.FromString(messages[0]).id == sent.task.id
    cases = [
        ((("a2a-version", "1.0"), ("x-fixture-caller", "bob")), 5),
        ((("a2a-version", "1.0"),), 16),
        ((("a2a-version", "1.1"), ("x-fixture-caller", "alice")), 9),
    ]
    for metadata, expected in cases:
        messages, trailers = await client.call("GetTask", query, metadata)
        assert (messages, _status(trailers)) == ([], expected)


async def test_native_error_carries_error_info_details(native_grpc: Any) -> None:
    """Mapped errors carry ``google.rpc.Status`` with ``ErrorInfo`` in the A2A domain."""
    import base64

    from google.rpc import error_details_pb2, status_pb2

    _, trailers = await native_grpc.client.call("GetTask", proto.GetTaskRequest(id="missing", tenant="stock"), _ALICE)
    assert _status(trailers) == 5
    encoded = trailers[b"grpc-status-details-bin"]
    status = status_pb2.Status.FromString(base64.b64decode(encoded + b"=" * (-len(encoded) % 4)))
    assert status.code == 5
    info = error_details_pb2.ErrorInfo()
    assert status.details[0].Unpack(info)
    assert info.domain == "a2a-protocol.org"
    assert info.reason


async def test_native_streaming_message_emits_task_then_completion(native_grpc: Any) -> None:
    """``SendStreamingMessage`` starts with the task, ends with completion, then OK trailers."""
    messages, trailers = await native_grpc.client.call("SendStreamingMessage", _send("two"), _ALICE)
    events = [proto.StreamResponse.FromString(message) for message in messages]
    assert events[0].WhichOneof("payload") == "task"
    assert events[-1].status_update.status.state == proto.TASK_STATE_COMPLETED
    assert _status(trailers) == 0


async def test_native_subscribe_follows_task_to_completion(native_grpc: Any) -> None:
    """``SubscribeToTask`` sends the snapshot, waits for the executor, then completes."""
    client = native_grpc.client
    messages, _ = await client.call("SendMessage", _send("gated-1", immediate=True), _ALICE)
    task_id = proto.SendMessageResponse.FromString(messages[0]).task.id

    async def release() -> None:
        await asyncio.sleep(0.05)
        native_grpc.gate.set()

    async with TaskGroup() as group:
        group.start_soon(release)
        messages, trailers = await client.call(
            "SubscribeToTask", proto.SubscribeToTaskRequest(id=task_id, tenant="stock"), _ALICE
        )
    events = [proto.StreamResponse.FromString(message) for message in messages]
    assert events[0].task.id == task_id
    assert events[-1].status_update.status.state == proto.TASK_STATE_COMPLETED
    assert _status(trailers) == 0


async def test_native_push_config_methods_round_trip(native_grpc: Any) -> None:
    """Create, get, list, and delete a push config; delete answers an empty message."""
    client = native_grpc.client
    messages, _ = await client.call("SendMessage", _send("three"), _ALICE)
    task_id = proto.SendMessageResponse.FromString(messages[0]).task.id
    config = proto.TaskPushNotificationConfig(task_id=task_id, id="hook", tenant="stock", url="http://127.0.0.1/hook")
    messages, trailers = await client.call("CreateTaskPushNotificationConfig", config, _ALICE)
    assert (_status(trailers), proto.TaskPushNotificationConfig.FromString(messages[0]).id) == (0, "hook")
    selector = {"task_id": task_id, "id": "hook", "tenant": "stock"}
    messages, _ = await client.call(
        "GetTaskPushNotificationConfig", proto.GetTaskPushNotificationConfigRequest(**selector), _ALICE
    )
    assert proto.TaskPushNotificationConfig.FromString(messages[0]).url == "http://127.0.0.1/hook"
    messages, _ = await client.call(
        "ListTaskPushNotificationConfigs",
        proto.ListTaskPushNotificationConfigsRequest(task_id=task_id, tenant="stock"),
        _ALICE,
    )
    assert [item.id for item in proto.ListTaskPushNotificationConfigsResponse.FromString(messages[0]).configs] == [
        "hook"
    ]
    messages, trailers = await client.call(
        "DeleteTaskPushNotificationConfig", proto.DeleteTaskPushNotificationConfigRequest(**selector), _ALICE
    )
    assert (messages, _status(trailers)) == ([b""], 0)
    _, trailers = await client.call(
        "GetTaskPushNotificationConfig", proto.GetTaskPushNotificationConfigRequest(**selector), _ALICE
    )
    assert _status(trailers) == 5


async def test_native_extended_card_requires_capability(native_grpc: Any) -> None:
    """``GetExtendedAgentCard`` answers status 9 when no extended card is configured."""
    _, trailers = await native_grpc.client.call("GetExtendedAgentCard", proto.GetExtendedAgentCardRequest(), _ALICE)
    assert _status(trailers) == 9


async def test_native_rpc_spans_join_caller_trace(native_grpc: Any) -> None:
    """The ``a2a.rpc.SendMessage`` span joins the caller's ``traceparent``."""
    trace = TraceContext.generate()
    await native_grpc.client.call("SendMessage", _send("four"), (*_ALICE, ("traceparent", trace.format())))
    spans = native_grpc.service.telemetry.span_exporter.drain_spans()
    rpc_span = next(span for span in spans if span.name == "a2a.rpc.SendMessage")
    assert rpc_span.trace_id == trace.trace_id
    assert rpc_span.parent_span_id == trace.span_id
