"""Run the official A2A gRPC stub against ``grpc_ingress`` on a live vertebra-server over h2c."""

import asyncio
import base64
import textwrap
import time
import urllib.error
import urllib.request
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any

import grpc
import pytest
from a2a.types import a2a_pb2 as proto
from a2a.types.a2a_pb2_grpc import A2AServiceStub
from google.protobuf import empty_pb2

from tests.integration.server.conftest import LiveServerHandle, launch_vertebra_server
from vertebra.utils.serializers import decode_json

pytestmark = pytest.mark.anyio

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
    from vertebra.framework._app import Vertebra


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
def anyio_backend() -> str:
    """Run the grpc.aio client on asyncio."""
    return "asyncio"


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
    from vertebra.framework._app import Vertebra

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
            for index in range(3):
                yield StringValue(value=f"{message.value}-{index}").SerializeToString()
            if message.value == "hold":
                await asyncio.sleep(60)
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
