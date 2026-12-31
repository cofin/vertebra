"""Serve one task service over native Vertebra HTTP and the official A2A gRPC listener."""

import asyncio
import os
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import grpc

from vertebra._vertebra import HttpResponse
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.grpc_routes import register_a2a_grpc
from vertebra.agent.a2a.models import (
    AgentCard,
    Artifact,
    DataPart,
    FileContent,
    FilePart,
    Message,
    Part,
    TaskStatus,
    TextPart,
)
from vertebra.agent.a2a.push import PushNotificationDispatcher
from vertebra.agent.a2a.routes import A2AHttpHandler
from vertebra.agent.a2a.sdk import A2ABindingsConfig
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.core.context import AgentContext
from vertebra.framework import Vertebra


class _AcceptingWebhooks:
    """In-process webhook requester that accepts every delivery without network I/O."""

    async def request(self, method: str, url: str, **_: Any) -> HttpResponse:
        """Return ``204 No Content``."""
        return HttpResponse(204)


async def execute(message: Message, context_id: str | None, task_id: str) -> tuple[TaskStatus, tuple[Artifact, ...]]:
    """Produce the data types exercised by the official conformance suite."""
    scenario = message.message_id
    if scenario.startswith("test-resubscribe-message-id"):
        await asyncio.sleep(0.2)
    if scenario.startswith("tck-input-required"):
        return TaskStatus(state="input-required"), ()
    if scenario.startswith("tck-reject-task"):
        return TaskStatus(state="rejected"), ()

    output: Part | None = None
    if scenario.startswith("tck-artifact-file-url"):
        output = FilePart(
            file=FileContent(uri="https://example.com/output.txt", mime_type="text/plain", filename="output.txt"),
        )
    elif scenario.startswith(("tck-artifact-file", "tck-stream-artifact-file")):
        output = FilePart(file=FileContent(data="dGNr", mime_type="text/plain", filename="output.txt"))
    elif scenario.startswith("tck-artifact-data"):
        output = DataPart(data={"key": "value", "count": 42})
    elif scenario.startswith("tck-artifact-text"):
        output = TextPart(text="Generated text content")
    elif scenario.startswith("tck-stream-artifact-text"):
        output = TextPart(text="Streamed text content")
    elif scenario.startswith("tck-stream-ordering"):
        output = TextPart(text="Ordered output")
    artifacts = (Artifact(artifact_id=f"{task_id}-artifact", parts=(output,)),) if output is not None else ()
    reply = Message(
        message_id=f"{task_id}-reply",
        role="agent",
        parts=(TextPart(text="Hello from the conformance fixture"),),
        task_id=task_id,
        context_id=context_id,
    )
    return TaskStatus(state="completed", message=reply, timestamp=datetime.now(UTC).isoformat()), artifacts


async def respond(message: Message, context: AgentContext) -> Message | None:
    """Exercise standalone Message replies through each binding."""
    if not message.message_id.startswith("tck-message-response"):
        return None
    return Message(
        message_id=f"{message.message_id}-reply",
        role="agent",
        parts=(TextPart(text="Direct message response"),),
        context_id=message.context_id,
    )


_grpc_target = os.getenv("VERTEBRA_A2A_TEST_GRPC", "127.0.0.1:9998")
_public_origin = os.getenv("VERTEBRA_A2A_TEST_ORIGIN", "http://127.0.0.1:9999")
app = Vertebra()
service = A2AService(
    A2AConfig(
        base_url=_public_origin,
        agent_card=AgentCard(
            name="Vertebra A2A conformance fixture",
            description="Exercise the protocol against a shared task service.",
            default_input_modes=("text/plain",),
            default_output_modes=("text/plain",),
        ),
    ),
    executor=execute,
    message_responder=respond,
    push_dispatcher=PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=_AcceptingWebhooks()),
)
http = A2AHttpHandler(
    service,
    bindings=A2ABindingsConfig(http_json_path="/a2a/http", grpc_target=_grpc_target),
)
http.mount(app)


async def listener_lifespan(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """Run the gRPC listener on the native serving loop for the conformance fixture."""
    if scope["type"] != "lifespan":
        await send({"type": "http.response.start", "status": 404, "headers": []})
        await send({"type": "http.response.body", "body": b""})
        return
    if (await receive())["type"] != "lifespan.startup":
        return
    handler = http.request_handler
    assert handler is not None
    server = grpc.aio.server()
    try:
        register_a2a_grpc(server, handler)
        server.add_insecure_port(_grpc_target)
        await server.start()
        await send({"type": "lifespan.startup.complete"})
        await receive()
    finally:
        await server.stop(grace=1)
        await service.aclose()
    await send({"type": "lifespan.shutdown.complete"})


app.mount("/_a2a_fixture_lifespan", listener_lifespan, protocol="asgi")
