"""gRPC status codes, exceptions, invocation context, and method metadata."""

import enum
from typing import TYPE_CHECKING, Any, Protocol

import msgspec

from vertebra.utils.grpc import GrpcError, GrpcStatus

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.agent.core.context import AgentContext
    from vertebra.framework.security import AuthenticatedPrincipal

__all__ = (
    "GrpcContext",
    "GrpcDecoratedCallable",
    "GrpcError",
    "GrpcMethodKind",
    "GrpcMethodSpec",
    "GrpcStatus",
)


class GrpcContext(msgspec.Struct, frozen=True):
    """Invocation context carrying peer address, request metadata, optional deadline, and verified identity."""

    peer: str = ""
    metadata: dict[str, str] = msgspec.field(default_factory=dict)
    timeout_seconds: float | None = None
    agent_context: "AgentContext | None" = None
    principal: "AuthenticatedPrincipal | None" = None


class GrpcMethodKind(enum.Enum):
    """Streaming cardinality of a gRPC method."""

    UNARY = "unary"
    SERVER_STREAMING = "server_streaming"
    CLIENT_STREAMING = "client_streaming"
    BIDI_STREAMING = "bidi_streaming"


class GrpcMethodSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Introspected metadata for a decorated @grpc_method handler."""

    service: str
    package: str
    method_name: str
    full_path: str
    kind: GrpcMethodKind
    input_type: type[Any]
    output_type: type[Any]
    handler: "Callable[..., Any]"
    accepts_context: bool = False


class GrpcDecoratedCallable(Protocol):
    """Protocol for an async gRPC handler decorated with @grpc_method."""

    __grpc_method__: GrpcMethodSpec

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the underlying gRPC handler."""
        ...
