"""gRPC status codes, exceptions, invocation context, and method metadata."""

import enum
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Protocol

import msgspec

from vertebra.utils.grpc import GrpcError, GrpcStatus, validate_outbound_metadata

if TYPE_CHECKING:
    from vertebra.agent.core.context import AgentContext
    from vertebra.framework.security import AuthenticatedPrincipal

__all__ = (
    "GrpcContext",
    "GrpcDecoratedCallable",
    "GrpcError",
    "GrpcInterceptor",
    "GrpcMethodKind",
    "GrpcMethodSpec",
    "GrpcStatus",
)


class GrpcContext(msgspec.Struct, frozen=True):
    """Invocation context carrying peer address, request/response metadata, deadline, and verified identity."""

    peer: str = ""
    metadata: dict[str, str] = msgspec.field(default_factory=dict)
    timeout_seconds: float | None = None
    agent_context: "AgentContext | None" = None
    principal: "AuthenticatedPrincipal | None" = None
    metadata_items: tuple[tuple[str, str | bytes], ...] = ()
    _initial_metadata: list[tuple[str, str | bytes]] = msgspec.field(default_factory=list)
    _trailing_metadata: list[tuple[str, str | bytes]] = msgspec.field(default_factory=list)
    _initial_sent: list[bool] = msgspec.field(default_factory=lambda: [False])

    def __post_init__(self) -> None:
        """Synchronize the last-value text metadata map when constructed only with ``metadata_items``."""
        if self.metadata_items and not self.metadata:
            for key, value in self.metadata_items:
                if isinstance(value, str):
                    self.metadata[key] = value

    @property
    def initial_metadata(self) -> tuple[tuple[str, str | bytes], ...]:
        """Ordered initial response metadata entries recorded for this call."""
        return tuple(self._initial_metadata)

    @property
    def trailing_metadata(self) -> tuple[tuple[str, str | bytes], ...]:
        """Ordered trailing response metadata entries recorded for this call."""
        return tuple(self._trailing_metadata)

    def get_all(self, name: str) -> tuple[str | bytes, ...]:
        """Return all inbound metadata values matching ``name`` in arrival order."""
        key = name.lower()
        if self.metadata_items:
            return tuple(value for item_key, value in self.metadata_items if item_key == key)
        if key in self.metadata:
            return (self.metadata[key],)
        return ()

    def add_initial_metadata(self, name: str, value: str | bytes) -> None:
        """Append one validated initial response metadata pair before headers are sent.

        Raises:
            RuntimeError: Response headers have already been sent.
            TypeError: ``name`` is not ``str`` or ``value`` is neither ``str`` nor ``bytes``.
            ValueError: ``name`` or ``value`` violates gRPC metadata rules.
        """
        if self._initial_sent[0]:
            msg = "initial metadata cannot be added after response headers have been sent"
            raise RuntimeError(msg)
        pair = validate_outbound_metadata(name, value)
        self._initial_metadata.append(pair)

    def add_trailing_metadata(self, name: str, value: str | bytes) -> None:
        """Append one validated trailing response metadata pair for this call.

        Raises:
            TypeError: ``name`` is not ``str`` or ``value`` is neither ``str`` nor ``bytes``.
            ValueError: ``name`` or ``value`` violates gRPC metadata rules.
        """
        pair = validate_outbound_metadata(name, value)
        self._trailing_metadata.append(pair)

    def _mark_initial_metadata_sent(self) -> None:
        """Freeze initial response metadata mutations once response headers are emitted."""
        self._initial_sent[0] = True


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
    handler: Callable[..., Any]
    accepts_context: bool = False


type GrpcInterceptor = Callable[[GrpcMethodSpec, GrpcContext, Callable[[], Awaitable[None]]], Awaitable[None]]


class GrpcDecoratedCallable(Protocol):
    """Protocol for an async gRPC handler decorated with @grpc_method."""

    __grpc_method__: GrpcMethodSpec

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the underlying gRPC handler."""
        ...
