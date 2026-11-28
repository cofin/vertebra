"""Run the official gRPC stub against the Vertebra request handler over a real socket."""

from collections.abc import Callable
from contextlib import aclosing
from typing import Any

import anyio
import grpc
import pytest
from a2a.types import a2a_pb2 as proto
from a2a.types.a2a_pb2_grpc import A2AServiceStub

from vertebra.agent.a2a.grpc import register_a2a_grpc
from vertebra.agent.a2a.models import Artifact, Message, TaskStatus
from vertebra.agent.a2a.sdk import A2ARequestHandler
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import CallableIdentitySource, IdentityRequest


@pytest.mark.anyio
async def test_official_grpc_peer_uses_same_service_and_identity() -> None:
    """Scope unary and streaming operations using trusted caller identity."""
    alice = CallerIdentity(user_id="alice", tenant_id="stock", auth_scheme="connection")
    bob = CallerIdentity(user_id="bob", tenant_id="stock", auth_scheme="connection")
    finish = anyio.Event()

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
                authorization = (("a2a-version", "1.0"), ("x-fixture-caller", "alice"))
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

                sender.message.message_id = "subscribe"
                sender.configuration.return_immediately = True
                started = await stub.SendMessage(sender, metadata=authorization, timeout=3)
                stream = stub.SubscribeToTask(
                    proto.SubscribeToTaskRequest(id=started.task.id, tenant="stock"),
                    metadata=authorization,
                    timeout=3,
                )
                assert (await stream.read()).task.id == started.task.id
                finish.set()
                assert (await stream.read()).status_update.status.state == proto.TASK_STATE_COMPLETED
                assert await stream.read() is grpc.aio.EOF
        finally:
            await server.stop(grace=0)
