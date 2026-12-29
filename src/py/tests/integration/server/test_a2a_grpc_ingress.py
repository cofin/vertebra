"""Run the official A2A gRPC stub against ``grpc_ingress`` on a live vertebra-server over h2c."""

import asyncio
import base64
import contextlib
import http.client
import struct
import textwrap
import time
import urllib.error
import urllib.request
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any

import grpc
import jwt as pyjwt
import pytest
from a2a.types import a2a_pb2 as proto
from a2a.types.a2a_pb2_grpc import A2AServiceStub
from cryptography.hazmat.primitives.asymmetric import rsa
from google.protobuf import empty_pb2, wrappers_pb2
from jwt.algorithms import RSAAlgorithm

from tests.integration.server.conftest import LiveServerHandle, launch_vertebra_server
from vertebra.extensions.grpc.framing import WebTextDecoder, decode_lpm_frames, encode_lpm_frame
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

health_pb2: Any = ensure_module("grpc_health.v1.health_pb2", package="grpcio-health-checking")
health_pb2_grpc: Any = ensure_module("grpc_health.v1.health_pb2_grpc", package="grpcio-health-checking")
reflection_pb2: Any = ensure_module("grpc_reflection.v1alpha.reflection_pb2", package="grpcio-reflection")
reflection_pb2_grpc: Any = ensure_module("grpc_reflection.v1alpha.reflection_pb2_grpc", package="grpcio-reflection")

_A2A_GRPC_APP_MODULE = textwrap.dedent(
    """\
    import asyncio
    import threading

    from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, AgentCard
    from vertebra.agent.a2a.models import Artifact, Message, TaskStatus, TextPart
    from vertebra.agent.a2a.sdk import A2ARequestHandler
    from vertebra.agent.core.context import CallerIdentity
    from vertebra.agent.core.identity import CallableIdentitySource, IdentityRequest
    from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
    from vertebra.framework.app import Vertebra


    class _CrossThreadGate:
        def __init__(self) -> None:
            self._lock = threading.Lock()
            self._is_set = False
            self._waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []

        async def wait(self) -> None:
            loop = asyncio.get_running_loop()
            event = asyncio.Event()
            with self._lock:
                if self._is_set:
                    return
                self._waiters.append((loop, event))
            await event.wait()

        def set(self) -> None:
            with self._lock:
                self._is_set = True
                waiters = list(self._waiters)
                self._waiters.clear()
            for loop, event in waiters:
                loop.call_soon_threadsafe(event.set)


    _GATES_LOCK = threading.Lock()
    _GATES: dict[str, _CrossThreadGate] = {}
    _ACTIVE_LOCK = threading.Lock()
    _ACTIVE = [0]


    def _gate_for(key: str) -> _CrossThreadGate:
        with _GATES_LOCK:
            return _GATES.setdefault(key, _CrossThreadGate())


    async def execute(message: Message, context_id: str | None, task_id: str) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        scenario = message.message_id
        if scenario.startswith("gated-"):
            await _gate_for(scenario.removeprefix("gated-")).wait()
        if scenario.startswith("burst-"):
            count = int(scenario.split("-")[1])
            return TaskStatus(state="completed"), tuple(
                Artifact(artifact_id=f"{task_id}-{index}", parts=(TextPart(text="x"),)) for index in range(count)
            )
        return TaskStatus(state="completed"), ()


    _ORIGINAL_SUBSCRIBE = A2ARequestHandler.on_subscribe_to_task


    async def _counted_subscribe(self, params, context):
        with _ACTIVE_LOCK:
            _ACTIVE[0] += 1
        try:
            async for event in _ORIGINAL_SUBSCRIBE(self, params, context):
                yield event
        finally:
            with _ACTIVE_LOCK:
                _ACTIVE[0] -= 1


    A2ARequestHandler.on_subscribe_to_task = _counted_subscribe

    _CALLERS = {
        "alice": CallerIdentity(user_id="alice", tenant_id="stock", auth_scheme="connection"),
        "bob": CallerIdentity(user_id="bob", tenant_id="stock", auth_scheme="connection"),
    }


    def resolve(request: IdentityRequest) -> CallerIdentity | None:
        return _CALLERS.get(request.headers.get("x-fixture-caller", ""))


    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(agent_card=AgentCard(name="grpc-ingress"), allow_insecure_webhooks=True),
            a2a_bindings=A2ABindingsConfig(grpc_ingress=True, grpc_require_auth=True, http_json_path="/a2a/http"),
            identity_source=CallableIdentitySource(resolver=resolve),
        )
    )
    plugin.a2a_service.executor = execute
    app = Vertebra()


    @app.get("/health")
    def health() -> bytes:
        return b"ok"


    @app.post("/gate/open")
    async def open_gate(id: str = "default") -> bytes:
        _gate_for(id).set()
        return b"opened"


    @app.get("/subscriptions")
    def subscriptions() -> bytes:
        with _ACTIVE_LOCK:
            return str(_ACTIVE[0]).encode()


    plugin.mount_native(app)
    """
)

_ALICE = (("a2a-version", "1.0"), ("x-fixture-caller", "alice"))
_TIMEOUT = 5


@pytest.fixture(scope="module", params=["embedded", "shm"])
def live_a2a_grpc_server(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[LiveServerHandle]:
    """Serve the A2A ingress fixture app over h2c in embedded and SHM topologies."""
    with launch_vertebra_server(
        _A2A_GRPC_APP_MODULE, str(request.param), tmp_path_factory, extra_env={"VERTEBRA_H2C": "1"}
    ) as handle:
        yield handle


@pytest.fixture
async def stub(live_a2a_grpc_server: LiveServerHandle) -> AsyncIterator[Any]:
    """Open a grpc.aio channel and the official ``A2AServiceStub``."""
    target = f"{live_a2a_grpc_server.host}:{live_a2a_grpc_server.port}"
    async with grpc.aio.insecure_channel(target) as channel:
        create_stub: Callable[[grpc.aio.Channel], Any] = A2AServiceStub
        yield create_stub(channel)


def _http(server: LiveServerHandle, method: str, path: str) -> bytes:
    request = urllib.request.Request(f"http://{server.host}:{server.port}{path}", method=method, data=b"")
    with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
        body: bytes = response.read()
        return body


def _send(message_id: str, *, immediate: bool = False) -> proto.SendMessageRequest:
    request = proto.SendMessageRequest(
        tenant="stock",
        message=proto.Message(message_id=message_id, role=proto.ROLE_USER, parts=[proto.Part(text="hello")]),
    )
    if immediate:
        request.configuration.return_immediately = True
    return request


def _unique(prefix: str, server: LiveServerHandle) -> str:
    return f"{prefix}-{server.topology}-{time.monotonic_ns()}"


async def _code(call: Any) -> grpc.StatusCode:
    with pytest.raises(grpc.aio.AioRpcError) as error:
        await call
    code: grpc.StatusCode = error.value.code()
    return code


async def test_ingress_unary_send_and_get_task(stub: Any) -> None:
    """``SendMessage`` completes a task and ``GetTask`` returns it with OK trailers."""
    call = stub.SendMessage(_send("plain-1"), metadata=_ALICE, timeout=_TIMEOUT)
    sent = await call
    assert sent.task.status.state == proto.TASK_STATE_COMPLETED
    assert await call.code() == grpc.StatusCode.OK
    fetched = await stub.GetTask(
        proto.GetTaskRequest(id=sent.task.id, tenant="stock"), metadata=_ALICE, timeout=_TIMEOUT
    )
    assert fetched.id == sent.task.id


async def test_http_json_routes_read_router_matched_path_params(
    stub: Any, live_a2a_grpc_server: LiveServerHandle
) -> None:
    """HTTP+JSON task routes resolve the tenant and task id the ingress router captured, in both topologies."""
    sent = await stub.SendMessage(_send("plain-rest"), metadata=_ALICE, timeout=_TIMEOUT)
    task_id = sent.task.id
    base = f"http://{live_a2a_grpc_server.host}:{live_a2a_grpc_server.port}/a2a/http"

    def get(path: str) -> tuple[int, bytes]:
        request = urllib.request.Request(base + path, headers=dict(_ALICE))
        try:
            with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()

    for path in (f"/stock/tasks/{task_id}", f"/stock/tasks/{task_id.replace('-', '%2D')}"):
        status, body = await asyncio.to_thread(get, path)
        assert status == 200, (path, body)
        assert decode_json(body)["id"] == task_id
    status, _ = await asyncio.to_thread(get, f"/stock/tasks/{task_id}:archive")
    assert status == 404


async def test_ingress_scopes_tasks_to_caller(stub: Any) -> None:
    """Bob gets ``NOT_FOUND``, no caller gets ``UNAUTHENTICATED``, version 1.1 gets ``FAILED_PRECONDITION``."""
    sent = await stub.SendMessage(_send("plain-2"), metadata=_ALICE, timeout=_TIMEOUT)
    query = proto.GetTaskRequest(id=sent.task.id, tenant="stock")
    bob = (("a2a-version", "1.0"), ("x-fixture-caller", "bob"))
    assert await _code(stub.GetTask(query, metadata=bob, timeout=_TIMEOUT)) == grpc.StatusCode.NOT_FOUND
    anonymous = (("a2a-version", "1.0"),)
    assert await _code(stub.GetTask(query, metadata=anonymous, timeout=_TIMEOUT)) == grpc.StatusCode.UNAUTHENTICATED
    future = (("a2a-version", "1.1"), ("x-fixture-caller", "alice"))
    assert await _code(stub.GetTask(query, metadata=future, timeout=_TIMEOUT)) == grpc.StatusCode.FAILED_PRECONDITION


async def test_ingress_error_exposes_rich_status(stub: Any) -> None:
    """The ``NOT_FOUND`` trailers carry ``google.rpc.Status`` with ``ErrorInfo`` in the A2A domain."""
    from google.rpc import error_details_pb2, status_pb2

    with pytest.raises(grpc.aio.AioRpcError) as error:
        await stub.GetTask(proto.GetTaskRequest(id="missing", tenant="stock"), metadata=_ALICE, timeout=_TIMEOUT)
    assert error.value.code() == grpc.StatusCode.NOT_FOUND
    trailing = dict(error.value.trailing_metadata() or ())
    raw = trailing["grpc-status-details-bin"]
    status = status_pb2.Status.FromString(raw if isinstance(raw, bytes) else base64.b64decode(raw + "=="))
    info = error_details_pb2.ErrorInfo()
    assert status.details[0].Unpack(info)
    assert info.domain == "a2a-protocol.org"


async def test_ingress_streaming_message_ends_with_ok_trailers(stub: Any) -> None:
    """``SendStreamingMessage`` starts with the task and ends with completion and OK trailers."""
    stream = stub.SendStreamingMessage(_send("plain-3"), metadata=_ALICE, timeout=_TIMEOUT)
    events = [event async for event in stream]
    assert events[0].WhichOneof("payload") == "task"
    assert events[-1].status_update.status.state == proto.TASK_STATE_COMPLETED
    assert await stream.code() == grpc.StatusCode.OK


async def test_ingress_subscribe_delivers_before_and_after_gate(
    stub: Any, live_a2a_grpc_server: LiveServerHandle
) -> None:
    """The snapshot arrives while the gate is closed and completion after it opens."""
    key = _unique("sub", live_a2a_grpc_server)
    started = await stub.SendMessage(_send(f"gated-{key}", immediate=True), metadata=_ALICE, timeout=_TIMEOUT)
    stream = stub.SubscribeToTask(
        proto.SubscribeToTaskRequest(id=started.task.id, tenant="stock"), metadata=_ALICE, timeout=_TIMEOUT
    )
    updates = aiter(stream)
    assert (await anext(updates)).task.id == started.task.id
    await asyncio.to_thread(_http, live_a2a_grpc_server, "POST", f"/gate/open?id={key}")
    assert (await anext(updates)).status_update.status.state == proto.TASK_STATE_COMPLETED
    with pytest.raises(StopAsyncIteration):
        await anext(updates)


async def test_ingress_deadline_returns_deadline_exceeded(stub: Any, live_a2a_grpc_server: LiveServerHandle) -> None:
    """A subscription that outlives its deadline ends with ``DEADLINE_EXCEEDED``."""
    key = _unique("deadline", live_a2a_grpc_server)
    started = await stub.SendMessage(_send(f"gated-{key}", immediate=True), metadata=_ALICE, timeout=_TIMEOUT)
    stream = stub.SubscribeToTask(
        proto.SubscribeToTaskRequest(id=started.task.id, tenant="stock"), metadata=_ALICE, timeout=0.3
    )
    with pytest.raises(grpc.aio.AioRpcError) as error:
        async for _ in stream:
            pass
    assert error.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED
    await asyncio.to_thread(_http, live_a2a_grpc_server, "POST", f"/gate/open?id={key}")


async def test_ingress_cancel_releases_subscription(stub: Any, live_a2a_grpc_server: LiveServerHandle) -> None:
    """A cancelled ``SubscribeToTask`` releases its server-side subscription within two seconds."""
    key = _unique("cancel", live_a2a_grpc_server)
    started = await stub.SendMessage(_send(f"gated-{key}", immediate=True), metadata=_ALICE, timeout=_TIMEOUT)
    stream = stub.SubscribeToTask(
        proto.SubscribeToTaskRequest(id=started.task.id, tenant="stock"), metadata=_ALICE, timeout=_TIMEOUT
    )
    assert (await anext(aiter(stream))).task.id == started.task.id
    assert await asyncio.to_thread(_http, live_a2a_grpc_server, "GET", "/subscriptions") == b"1"
    stream.cancel()
    deadline = time.monotonic() + 2.0
    active = b"1"
    while time.monotonic() < deadline:
        active = await asyncio.to_thread(_http, live_a2a_grpc_server, "GET", "/subscriptions")
        if active == b"0":
            break
        await asyncio.sleep(0.05)
    assert active == b"0"
    await asyncio.to_thread(_http, live_a2a_grpc_server, "POST", f"/gate/open?id={key}")


async def test_ingress_push_config_and_extended_card_methods(stub: Any) -> None:
    """Push-config methods round trip and ``GetExtendedAgentCard`` answers ``FAILED_PRECONDITION``."""
    sent = await stub.SendMessage(_send("plain-4"), metadata=_ALICE, timeout=_TIMEOUT)
    task_id = sent.task.id
    config = proto.TaskPushNotificationConfig(task_id=task_id, id="hook", tenant="stock", url="http://127.0.0.1/hook")
    created = await stub.CreateTaskPushNotificationConfig(config, metadata=_ALICE, timeout=_TIMEOUT)
    assert created.id == "hook"
    selector = {"task_id": task_id, "id": "hook", "tenant": "stock"}
    got = await stub.GetTaskPushNotificationConfig(
        proto.GetTaskPushNotificationConfigRequest(**selector), metadata=_ALICE, timeout=_TIMEOUT
    )
    assert got.url == "http://127.0.0.1/hook"
    listed = await stub.ListTaskPushNotificationConfigs(
        proto.ListTaskPushNotificationConfigsRequest(task_id=task_id, tenant="stock"), metadata=_ALICE, timeout=_TIMEOUT
    )
    assert [item.id for item in listed.configs] == ["hook"]
    deleted = await stub.DeleteTaskPushNotificationConfig(
        proto.DeleteTaskPushNotificationConfigRequest(**selector), metadata=_ALICE, timeout=_TIMEOUT
    )
    assert deleted == empty_pb2.Empty()
    card = stub.GetExtendedAgentCard(proto.GetExtendedAgentCardRequest(), metadata=_ALICE, timeout=_TIMEOUT)
    assert await _code(card) == grpc.StatusCode.FAILED_PRECONDITION


async def test_ingress_list_and_cancel_task(stub: Any, live_a2a_grpc_server: LiveServerHandle) -> None:
    """``ListTasks`` pages the caller's tasks and ``CancelTask`` cancels a gated task."""
    key = _unique("cancel-task", live_a2a_grpc_server)
    started = await stub.SendMessage(_send(f"gated-{key}", immediate=True), metadata=_ALICE, timeout=_TIMEOUT)
    page = await stub.ListTasks(
        proto.ListTasksRequest(tenant="stock", page_size=100), metadata=_ALICE, timeout=_TIMEOUT
    )
    assert started.task.id in {task.id for task in page.tasks}
    canceled = await stub.CancelTask(
        proto.CancelTaskRequest(id=started.task.id, tenant="stock"), metadata=_ALICE, timeout=_TIMEOUT
    )
    assert canceled.status.state == proto.TASK_STATE_CANCELED
    await asyncio.to_thread(_http, live_a2a_grpc_server, "POST", f"/gate/open?id={key}")


_GRPC_ROUTES_APP_MODULE = textwrap.dedent(
    """\
    import asyncio
    import threading

    from google.protobuf.wrappers_pb2 import StringValue

    from vertebra.extensions.grpc import GrpcError, GrpcStatus
    from vertebra.extensions.grpc.routes import grpc_stream_route, grpc_unary_route
    from vertebra.framework.app import Vertebra

    _ACTIVE_LOCK = threading.Lock()
    _ACTIVE = [0]
    app = Vertebra()


    @app.get("/health")
    def health() -> bytes:
        return b"ok"


    @app.get("/streams")
    def streams() -> bytes:
        with _ACTIVE_LOCK:
            return str(_ACTIVE[0]).encode()


    async def say(message, request):
        if message.value == "missing":
            raise GrpcError(GrpcStatus.NOT_FOUND, "no such value", status_details=b"detail")
        return StringValue(value=message.value.upper()).SerializeToString()


    async def ticks(message, request):
        with _ACTIVE_LOCK:
            _ACTIVE[0] += 1
        try:
            if message.value == "hold-before-first":
                await asyncio.Event().wait()
            for index in range(3):
                yield StringValue(value=f"{message.value}-{index}").SerializeToString()
            if message.value == "hold":
                await asyncio.Event().wait()
        finally:
            with _ACTIVE_LOCK:
                _ACTIVE[0] -= 1


    app.add_route(grpc_unary_route("/echo.Echo/Say", StringValue, say))
    app.add_route(grpc_stream_route("/echo.Echo/Ticks", StringValue, ticks, close_poll_seconds=0.2))
    """
)


@pytest.fixture(scope="module", params=["embedded", "shm"])
def live_grpc_routes_server(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[LiveServerHandle]:
    """Serve native gRPC route helpers over h2c in embedded and SHM topologies."""
    with launch_vertebra_server(
        _GRPC_ROUTES_APP_MODULE, str(request.param), tmp_path_factory, extra_env={"VERTEBRA_H2C": "1"}
    ) as handle:
        yield handle


@pytest.fixture
async def echo_channel(live_grpc_routes_server: LiveServerHandle) -> AsyncIterator[Any]:
    """Open a grpc.aio channel to the native route fixture app."""
    target = f"{live_grpc_routes_server.host}:{live_grpc_routes_server.port}"
    async with grpc.aio.insecure_channel(target) as channel:
        yield channel


def _string_value_calls(channel: Any) -> tuple[Any, Any]:
    from google.protobuf.wrappers_pb2 import StringValue

    say = channel.unary_unary(
        "/echo.Echo/Say", request_serializer=StringValue.SerializeToString, response_deserializer=StringValue.FromString
    )
    ticks = channel.unary_stream(
        "/echo.Echo/Ticks",
        request_serializer=StringValue.SerializeToString,
        response_deserializer=StringValue.FromString,
    )
    return say, ticks


async def test_native_route_unary_and_error_trailers(echo_channel: Any) -> None:
    """A native unary route answers with OK trailers, and ``GrpcError`` reaches the client with details."""
    from google.protobuf.wrappers_pb2 import StringValue

    say, _ = _string_value_calls(echo_channel)
    call = say(StringValue(value="hi"), timeout=_TIMEOUT)
    assert (await call).value == "HI"
    assert await call.code() == grpc.StatusCode.OK
    with pytest.raises(grpc.aio.AioRpcError) as error:
        await say(StringValue(value="missing"), timeout=_TIMEOUT)
    assert error.value.code() == grpc.StatusCode.NOT_FOUND
    assert error.value.details() == "no such value"
    assert dict(error.value.trailing_metadata() or ())["grpc-status-details-bin"] == b"detail"


async def test_native_route_stream_ends_with_ok_trailers(echo_channel: Any) -> None:
    """A native streaming route delivers every message, then OK trailers."""
    from google.protobuf.wrappers_pb2 import StringValue

    _, ticks = _string_value_calls(echo_channel)
    stream = ticks(StringValue(value="n"), timeout=_TIMEOUT)
    assert [item.value async for item in stream] == ["n-0", "n-1", "n-2"]
    assert await stream.code() == grpc.StatusCode.OK


async def test_native_route_deadline_and_client_cancel(
    echo_channel: Any, live_grpc_routes_server: LiveServerHandle
) -> None:
    """A deadline ends a held stream with ``DEADLINE_EXCEEDED``; a cancelled stream releases its source within two seconds."""
    from google.protobuf.wrappers_pb2 import StringValue

    _, ticks = _string_value_calls(echo_channel)
    with pytest.raises(grpc.aio.AioRpcError) as error:
        async for _ in ticks(StringValue(value="hold"), timeout=0.5):
            pass
    assert error.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED

    stream = ticks(StringValue(value="hold"), timeout=30)
    updates = aiter(stream)
    assert (await anext(updates)).value == "hold-0"
    deadline = time.monotonic() + 2.0
    while await asyncio.to_thread(_http, live_grpc_routes_server, "GET", "/streams") != b"1":
        assert time.monotonic() < deadline
        await asyncio.sleep(0.05)
    stream.cancel()
    deadline = time.monotonic() + 2.0
    active = b"1"
    while time.monotonic() < deadline:
        active = await asyncio.to_thread(_http, live_grpc_routes_server, "GET", "/streams")
        if active == b"0":
            break
        await asyncio.sleep(0.05)
    assert active == b"0"


async def test_native_route_pre_first_yield_client_cancel(
    echo_channel: Any, live_grpc_routes_server: LiveServerHandle
) -> None:
    """Cancelling a native stream before its first yielded item releases the server handler in both topologies."""
    from google.protobuf.wrappers_pb2 import StringValue

    _, ticks = _string_value_calls(echo_channel)
    stream = ticks(StringValue(value="hold-before-first"), timeout=30)
    reader = asyncio.create_task(anext(aiter(stream)))
    deadline = time.monotonic() + 2.0
    while await asyncio.to_thread(_http, live_grpc_routes_server, "GET", "/streams") != b"1":
        assert time.monotonic() < deadline
        await asyncio.sleep(0.05)

    stream.cancel()
    with contextlib.suppress(asyncio.CancelledError, grpc.aio.AioRpcError, StopAsyncIteration):
        await asyncio.wait_for(reader, 2.0)

    deadline = time.monotonic() + 3.0
    active = b"1"
    while time.monotonic() < deadline:
        active = await asyncio.to_thread(_http, live_grpc_routes_server, "GET", "/streams")
        if active == b"0":
            break
        await asyncio.sleep(0.05)
    assert active == b"0"


_MOUNTED_GRPC_PLUGIN_APP_MODULE = textwrap.dedent(
    """\
    import os
    from collections.abc import AsyncIterator
    from typing import Any

    import msgspec
    from google.protobuf.wrappers_pb2 import StringValue

    from vertebra._vertebra import HttpResponse
    from vertebra.extensions.grpc import GrpcPlugin, grpc_method
    from vertebra.extensions.grpc.routes import grpc_unary_route
    from vertebra.framework.app import Vertebra
    from vertebra.framework.security import JWKSConfig, JWKSVerifier


    class WireReq(msgspec.Struct, gc=False):
        message: str
        count: int = 1


    class WireResp(msgspec.Struct, gc=False):
        reply: str
        count: int


    class _StaticJwksClient:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        async def request(self, _method: str, _url: str, **_kwargs: Any) -> HttpResponse:
            return HttpResponse(200, content=self._payload)

        async def get(self, _url: str, **_kwargs: Any) -> HttpResponse:
            return HttpResponse(200, content=self._payload)

        def close(self) -> None:
            return None

        async def aclose(self) -> None:
            return None


    @grpc_method(service="WireService", package="vertebra.wire")
    async def json_echo(req: WireReq) -> WireResp:
        return WireResp(reply=f"json:{req.message}", count=req.count * 2)


    @grpc_method(service="WireService", package="vertebra.wire")
    async def proto_echo(req: StringValue) -> StringValue:
        return StringValue(value=f"proto:{req.value}")


    @grpc_method(service="WireService", package="vertebra.wire")
    async def upload_stream(stream: AsyncIterator[WireReq]) -> WireResp:
        parts: list[str] = []
        total = 0
        async for item in stream:
            parts.append(item.message)
            total += item.count
        return WireResp(reply=",".join(parts), count=total)


    async def native_say(message: StringValue, _request: Any) -> bytes:
        return bytes(StringValue(value=f"native:{message.value}").SerializeToString())


    jwks_payload = os.environ["VERTEBRA_TEST_WIRE_JWKS"].encode("utf-8")
    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.test/.well-known/jwks.json",
            issuer="https://idp.example.test",
            audience="wire-grpc",
        ),
        async_client=_StaticJwksClient(jwks_payload),
    )
    plugin = GrpcPlugin(
        handlers=[json_echo, proto_echo, upload_stream],
        routes=[grpc_unary_route("/native.Wire/Say", StringValue, native_say)],
        mount_prefix="/grpc",
        jwks=verifier,
        auth_required=True,
        health=True,
        reflection=True,
    )
    app = Vertebra(plugins=[plugin])


    @app.get("/health")
    def health() -> bytes:
        return b"ok"


    app.mount("/", plugin.registry.handle_asgi, protocol="asgi")
    """
)


def _decode_web_response(raw_body: bytes, *, text: bool) -> tuple[list[bytes], list[dict[bytes, bytes]]]:
    wire = raw_body
    if text:
        decoder = WebTextDecoder()
        wire = decoder.feed(raw_body)
        decoder.finish()
    data_frames: list[bytes] = []
    trailer_frames: list[dict[bytes, bytes]] = []
    offset = 0
    total = len(wire)
    while offset < total:
        flag, length = struct.unpack_from(">BI", wire, offset)
        offset += 5
        payload = wire[offset : offset + length]
        offset += length
        assert len(payload) == length
        if flag == 0x80:
            parsed: dict[bytes, bytes] = {}
            for line in payload.split(b"\r\n"):
                if line:
                    name, value = line.split(b": ", 1)
                    parsed[name] = value
            trailer_frames.append(parsed)
            assert offset == total
        else:
            data_frames.extend(decode_lpm_frames(struct.pack(">BI", flag, length) + payload, max_message_bytes=None))
    return data_frames, trailer_frames


def _post_web(
    server: LiveServerHandle,
    path: str,
    *,
    content_type: str,
    chunks: list[bytes],
    bearer_token: str | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection(server.host, server.port, timeout=_TIMEOUT)
    try:
        headers: dict[str, str] = {"Content-Type": content_type}
        if bearer_token is not None:
            headers["Authorization"] = f"Bearer {bearer_token}"
        if len(chunks) > 1:
            headers["Transfer-Encoding"] = "chunked"
            conn.putrequest("POST", path)
            for key, value in headers.items():
                conn.putheader(key, value)
            conn.endheaders()
            for part in chunks:
                conn.send(f"{len(part):x}\r\n".encode("ascii") + part + b"\r\n")
            conn.send(b"0\r\n\r\n")
        else:
            body = chunks[0] if chunks else b""
            conn.request("POST", path, body=body, headers=headers)
        resp = conn.getresponse()
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_headers, resp.read()
    finally:
        conn.close()


@pytest.fixture(scope="module", params=["embedded", "shm"])
def live_mounted_grpc_server(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[LiveServerHandle, str]]:
    """Serve mounted GrpcPlugin across HTTP/1.1 gRPC-Web and h2c in embedded and SHM topologies."""
    rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_doc = decode_json(RSAAlgorithm.to_jwk(rsa_priv.public_key()).encode("utf-8"))
    jwk_doc["kid"] = "wire-rsa-1"
    jwk_doc["alg"] = "RS256"
    jwk_doc["use"] = "sig"
    jwks_json = encode_json_bytes({"keys": [jwk_doc]}).decode("utf-8")
    token = pyjwt.encode(
        {
            "sub": "wire-user",
            "tenant_id": "wire-tenant",
            "iss": "https://idp.example.test",
            "aud": "wire-grpc",
            "exp": int(time.time()) + 600,
        },
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "wire-rsa-1"},
    )
    with launch_vertebra_server(
        _MOUNTED_GRPC_PLUGIN_APP_MODULE,
        str(request.param),
        tmp_path_factory,
        extra_env={"VERTEBRA_H2C": "1", "VERTEBRA_TEST_WIRE_JWKS": jwks_json},
    ) as handle:
        yield handle, token


async def test_mounted_grpc_web_split_text_json_and_binary_proto_roundtrip(
    live_mounted_grpc_server: tuple[LiveServerHandle, str],
) -> None:
    """Mounted GrpcPlugin serves split chunked text JSON and binary Protobuf on prefixed and relative paths."""
    server, token = live_mounted_grpc_server

    json_lpm = encode_lpm_frame(encode_json_bytes({"message": "split-hello", "count": 3}))
    b64_concat = base64.b64encode(json_lpm[:7]) + base64.b64encode(json_lpm[7:])
    status, headers, raw_body = await asyncio.to_thread(
        _post_web,
        server,
        "/grpc/vertebra.wire.WireService/JsonEcho",
        content_type="application/grpc-web-text+json; charset=utf-8",
        chunks=[b64_concat[:3], b64_concat[3:11], b64_concat[11:]],
        bearer_token=token,
    )
    assert status == 200
    assert headers["content-type"] == "application/grpc-web-text+json"
    data_frames, trailers = _decode_web_response(raw_body, text=True)
    assert len(trailers) == 1
    assert trailers[0][b"grpc-status"] == b"0"
    assert decode_json(data_frames[0]) == {"reply": "json:split-hello", "count": 6}

    for path, value in (
        ("/grpc/vertebra.wire.WireService/ProtoEcho", "bin-prefixed"),
        ("/vertebra.wire.WireService/ProtoEcho", "bin-relative"),
    ):
        pb_lpm = encode_lpm_frame(wrappers_pb2.StringValue(value=value).SerializeToString())
        pb_status, pb_headers, pb_body = await asyncio.to_thread(
            _post_web,
            server,
            path,
            content_type="application/grpc-web+proto",
            chunks=[pb_lpm],
            bearer_token=token,
        )
        assert pb_status == 200
        assert pb_headers["content-type"] == "application/grpc-web+proto"
        pb_frames, pb_trailers = _decode_web_response(pb_body, text=False)
        assert len(pb_trailers) == 1
        assert pb_trailers[0][b"grpc-status"] == b"0"
        assert wrappers_pb2.StringValue.FromString(pb_frames[0]).value == f"proto:{value}"


async def test_mounted_grpc_native_h2c_and_discovery_interop(
    live_mounted_grpc_server: tuple[LiveServerHandle, str],
) -> None:
    """Mounted GrpcPlugin serves prefixed, relative, native, health, and reflection calls over h2c."""
    server, token = live_mounted_grpc_server
    auth_meta = (("authorization", f"Bearer {token}"),)
    target = f"{server.host}:{server.port}"
    async with grpc.aio.insecure_channel(target) as channel:
        for path, value, expected in (
            ("/grpc/vertebra.wire.WireService/ProtoEcho", "h2c-prefixed", "proto:h2c-prefixed"),
            ("/vertebra.wire.WireService/ProtoEcho", "h2c-relative", "proto:h2c-relative"),
            ("/native.Wire/Say", "hi", "native:hi"),
        ):
            rpc = channel.unary_unary(
                path,
                request_serializer=wrappers_pb2.StringValue.SerializeToString,
                response_deserializer=wrappers_pb2.StringValue.FromString,
            )
            call = rpc(wrappers_pb2.StringValue(value=value), metadata=auth_meta, timeout=_TIMEOUT)
            reply = await call
            assert reply.value == expected
            assert await call.code() == grpc.StatusCode.OK

        health_stub = health_pb2_grpc.HealthStub(channel)
        health_resp = await health_stub.Check(
            health_pb2.HealthCheckRequest(service="vertebra.wire.WireService"),
            metadata=auth_meta,
            timeout=_TIMEOUT,
        )
        assert health_resp.status == health_pb2.HealthCheckResponse.SERVING

        refl_stub = reflection_pb2_grpc.ServerReflectionStub(channel)
        refl_stream = refl_stub.ServerReflectionInfo(
            iter([reflection_pb2.ServerReflectionRequest(host="localhost", list_services="")]),
            metadata=auth_meta,
            timeout=_TIMEOUT,
        )
        refl_items = [item async for item in refl_stream]
        assert await refl_stream.code() == grpc.StatusCode.OK
        names = {svc.name for svc in refl_items[0].list_services_response.service}
        assert "vertebra.wire.WireService" in names
        assert "grpc.health.v1.Health" in names


async def test_mounted_grpc_unknown_method_unsupported_web_stream_and_unauthenticated_parity(
    live_mounted_grpc_server: tuple[LiveServerHandle, str],
) -> None:
    """Unknown methods and unsupported Web streams return UNIMPLEMENTED; unauthenticated known/unknown match identically."""
    server, token = live_mounted_grpc_server
    dummy_proto = encode_lpm_frame(wrappers_pb2.StringValue(value="x").SerializeToString())

    unk_status, _, unk_body = await asyncio.to_thread(
        _post_web,
        server,
        "/grpc/vertebra.wire.WireService/DoesNotExist",
        content_type="application/grpc-web+proto",
        chunks=[dummy_proto],
        bearer_token=token,
    )
    assert unk_status == 200
    unk_data, unk_trailers = _decode_web_response(unk_body, text=False)
    assert unk_data == []
    assert len(unk_trailers) == 1
    assert unk_trailers[0][b"grpc-status"] == b"12"

    stream_status, _, stream_body = await asyncio.to_thread(
        _post_web,
        server,
        "/grpc/vertebra.wire.WireService/UploadStream",
        content_type="application/grpc-web+json",
        chunks=[encode_lpm_frame(encode_json_bytes({"message": "a", "count": 1}))],
        bearer_token=token,
    )
    assert stream_status == 200
    stream_data, stream_trailers = _decode_web_response(stream_body, text=False)
    assert stream_data == []
    assert len(stream_trailers) == 1
    assert stream_trailers[0][b"grpc-status"] == b"12"

    known_unauth_status, _, known_unauth_body = await asyncio.to_thread(
        _post_web,
        server,
        "/grpc/vertebra.wire.WireService/ProtoEcho",
        content_type="application/grpc-web+proto",
        chunks=[dummy_proto],
        bearer_token=None,
    )
    unknown_unauth_status, _, unknown_unauth_body = await asyncio.to_thread(
        _post_web,
        server,
        "/grpc/vertebra.wire.WireService/DoesNotExist",
        content_type="application/grpc-web+proto",
        chunks=[dummy_proto],
        bearer_token=None,
    )
    assert known_unauth_status == 200
    assert unknown_unauth_status == 200
    _, known_unauth_trailers = _decode_web_response(known_unauth_body, text=False)
    _, unknown_unauth_trailers = _decode_web_response(unknown_unauth_body, text=False)
    assert len(known_unauth_trailers) == 1
    assert len(unknown_unauth_trailers) == 1
    assert known_unauth_trailers[0][b"grpc-status"] == b"16"
    assert unknown_unauth_trailers[0][b"grpc-status"] == b"16"
    assert known_unauth_trailers[0][b"grpc-message"] == unknown_unauth_trailers[0][b"grpc-message"]

    target = f"{server.host}:{server.port}"
    async with grpc.aio.insecure_channel(target) as channel:
        known_rpc = channel.unary_unary(
            "/grpc/vertebra.wire.WireService/ProtoEcho",
            request_serializer=wrappers_pb2.StringValue.SerializeToString,
            response_deserializer=wrappers_pb2.StringValue.FromString,
        )
        unknown_rpc = channel.unary_unary(
            "/grpc/vertebra.wire.WireService/DoesNotExist",
            request_serializer=wrappers_pb2.StringValue.SerializeToString,
            response_deserializer=wrappers_pb2.StringValue.FromString,
        )
        with pytest.raises(grpc.aio.AioRpcError) as known_err:
            await known_rpc(wrappers_pb2.StringValue(value="x"), timeout=_TIMEOUT)
        with pytest.raises(grpc.aio.AioRpcError) as unknown_err:
            await unknown_rpc(wrappers_pb2.StringValue(value="x"), timeout=_TIMEOUT)
        assert known_err.value.code() == grpc.StatusCode.UNAUTHENTICATED
        assert unknown_err.value.code() == grpc.StatusCode.UNAUTHENTICATED
        assert known_err.value.details() == unknown_err.value.details()

        with pytest.raises(grpc.aio.AioRpcError) as authed_unknown_err:
            await unknown_rpc(
                wrappers_pb2.StringValue(value="x"),
                metadata=(("authorization", f"Bearer {token}"),),
                timeout=_TIMEOUT,
            )
        assert authed_unknown_err.value.code() == grpc.StatusCode.UNIMPLEMENTED
