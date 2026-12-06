"""gRPC status codes, exceptions, invocation context, and method metadata."""

from __future__ import annotations

import enum
from typing import TYPE_CHECKING, Any, Protocol

import msgspec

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


class GrpcStatus(enum.IntEnum):
    """Canonical gRPC status codes (0..16) per the gRPC over HTTP/2 specification."""

    OK = 0
    CANCELLED = 1
    UNKNOWN = 2
    INVALID_ARGUMENT = 3
    DEADLINE_EXCEEDED = 4
    NOT_FOUND = 5
    ALREADY_EXISTS = 6
    PERMISSION_DENIED = 7
    RESOURCE_EXHAUSTED = 8
    FAILED_PRECONDITION = 9
    ABORTED = 10
    OUT_OF_RANGE = 11
    UNIMPLEMENTED = 12
    INTERNAL = 13
    UNAVAILABLE = 14
    DATA_LOSS = 15
    UNAUTHENTICATED = 16


class GrpcError(Exception):
    """Exception raised by gRPC handlers to abort an RPC with a specific GrpcStatus and message."""

    def __init__(self, status: GrpcStatus, details: str = "", *, status_details: bytes | None = None) -> None:
        """Record the status, its message, and an optional serialized ``google.rpc.Status``.

        Args:
            status: Status code sent in ``grpc-status``.
            details: Message sent in ``grpc-message``; defaults to the status name.
            status_details: Serialized ``google.rpc.Status`` sent in ``grpc-status-details-bin``.
        """
        super().__init__(details or status.name)
        self.status = status
        self.details = details or status.name
        self.status_details = status_details


class GrpcContext(msgspec.Struct, frozen=True, gc=False):
    """Invocation context carrying peer address, request metadata, optional deadline, and verified identity."""

    peer: str = ""
    metadata: dict[str, str] = msgspec.field(default_factory=dict)
    timeout_seconds: float | None = None
    agent_context: AgentContext | None = None
    principal: AuthenticatedPrincipal | None = None


class GrpcMethodKind(enum.Enum):
    """Streaming cardinality of a gRPC method."""

    UNARY = "unary"
    SERVER_STREAMING = "server_streaming"
    CLIENT_STREAMING = "client_streaming"
    BIDI_STREAMING = "bidi_streaming"


class GrpcMethodSpec(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Introspected metadata for a decorated @grpc_method handler."""

    service: str
    package: str
    method_name: str
    full_path: str
    kind: GrpcMethodKind
    input_type: type[Any]
    output_type: type[Any]
    handler: Callable[..., Any]
    accepts_context: bool = False


class GrpcDecoratedCallable(Protocol):
    """Protocol for an async gRPC handler decorated with @grpc_method."""

    __grpc_method__: GrpcMethodSpec

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the underlying gRPC handler."""
        ...
