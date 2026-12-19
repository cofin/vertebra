"""Register the official A2A gRPC service against Vertebra's task lifecycle."""

from typing import TYPE_CHECKING
from urllib.parse import unquote

import grpc
from a2a.server.context import ServerCallContext
from a2a.server.request_handlers.grpc_handler import GrpcHandler, GrpcServerCallContextBuilder
from a2a.types.a2a_pb2_grpc import add_A2AServiceServicer_to_server

from vertebra.agent.a2a.grpc_routes import call_context, call_metadata, resolve_caller
from vertebra.agent.a2a.sdk import A2ARequestHandler
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.identity import IdentitySource

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ("register_a2a_grpc",)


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


class _ContextBuilder(GrpcServerCallContextBuilder):
    """Resolve application credentials asynchronously before accessing an A2A task."""

    def __init__(self, identity_source: IdentitySource | None, require_auth: bool) -> None:
        self._identity_source = identity_source
        self._require_auth = require_auth

    def build(self, context: grpc.aio.ServicerContext) -> ServerCallContext:
        metadata = call_metadata(context.invocation_metadata() or ())
        peer = context.peer()
        family, _, address = peer.partition(":")
        source_ip = unquote(address.rpartition(":")[0]).strip("[]") if family in {"ipv4", "ipv6"} else None

        async def load_context() -> AgentContext:
            identity = await resolve_caller(self._identity_source, metadata.headers, source_ip)
            if self._require_auth and (identity is None or not identity.is_authenticated):
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Valid credentials are required")
            return AgentContext(identity=identity)

        return call_context(metadata, load_context)
