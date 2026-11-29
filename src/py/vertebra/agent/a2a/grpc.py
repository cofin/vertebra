"""Register the official A2A gRPC service against Vertebra's task lifecycle."""

from collections.abc import Awaitable, Callable
from typing import cast
from urllib.parse import unquote

import anyio
import grpc
from a2a.extensions.common import get_requested_extensions
from a2a.server.context import ServerCallContext
from a2a.server.request_handlers.grpc_handler import GrpcHandler, GrpcServerCallContextBuilder
from a2a.types.a2a_pb2_grpc import add_A2AServiceServicer_to_server

from vertebra.agent.a2a.sdk import AGENT_CONTEXT_LOADER, TRANSPORT, A2ARequestHandler
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import IdentityRequest, IdentitySource

__all__ = ("register_a2a_grpc",)


class _ContextBuilder(GrpcServerCallContextBuilder):
    """Resolve application credentials asynchronously before accessing an A2A task."""

    def __init__(self, identity_source: IdentitySource | None, require_auth: bool) -> None:
        self._identity_source = identity_source
        self._require_auth = require_auth

    def build(self, context: grpc.aio.ServicerContext) -> ServerCallContext:
        version: list[str] = []
        extensions: list[str] = []
        headers: dict[str, str] = {}
        for key, value in context.invocation_metadata() or ():
            if not isinstance(value, str):
                continue
            if key == "a2a-version":
                version.append(value)
            elif key == "a2a-extensions":
                extensions.append(value)
            headers[key] = value if key not in headers else ""
        peer = context.peer()
        family, _, address = peer.partition(":")
        source_ip = unquote(address.rpartition(":")[0]).strip("[]") if family in {"ipv4", "ipv6"} else None

        async def load_context() -> AgentContext:
            identity: CallerIdentity | None = None
            if self._identity_source is not None:
                request = IdentityRequest(headers=headers, peer=source_ip)
                resolve_async = getattr(self._identity_source, "resolve_async", None)
                if callable(resolve_async):
                    resolve = cast("Callable[[IdentityRequest], Awaitable[CallerIdentity | None]]", resolve_async)
                    identity = await resolve(request)
                else:
                    identity = await anyio.to_thread.run_sync(self._identity_source.resolve, request)
            if self._require_auth and (identity is None or not identity.is_authenticated):
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Valid credentials are required")
            return AgentContext(identity=identity)

        return ServerCallContext(
            state={
                "headers": {
                    "a2a-version": version[0] if len(version) == 1 else "",
                    "traceparent": headers.get("traceparent", ""),
                },
                AGENT_CONTEXT_LOADER: load_context,
                TRANSPORT: "grpc",
            },
            requested_extensions=get_requested_extensions(extensions),
        )


def register_a2a_grpc(
    server: grpc.aio.Server,
    handler: A2ARequestHandler,
    *,
    identity_source: IdentitySource | None = None,
    require_auth: bool = False,
) -> None:
    """Register A2A 1.0 on a caller-managed gRPC server before it starts."""
    if require_auth and identity_source is None:
        raise ValueError("Authenticated A2A gRPC requires an identity source")
    register: Callable[[GrpcHandler, grpc.aio.Server], None] = add_A2AServiceServicer_to_server
    register(GrpcHandler(handler, _ContextBuilder(identity_source, require_auth)), server)
