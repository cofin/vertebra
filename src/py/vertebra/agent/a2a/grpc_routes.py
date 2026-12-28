"""Serve ``lf.a2a.v1.A2AService`` from native routes on the Vertebra ingress or grpcio.

Per call, Python decodes one protobuf request, calls one :class:`A2ARequestHandler`
method, and serializes the result. Rust frames messages and writes headers and trailers
through :class:`~vertebra._vertebra.GrpcResponseStream`. Metadata, identity, and status
rules match :func:`register_a2a_grpc`.
"""

from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import unquote

import msgspec
from a2a.auth.user import UnauthenticatedUser
from a2a.extensions.common import get_requested_extensions
from a2a.server.context import ServerCallContext
from a2a.types import a2a_pb2 as proto
from a2a.utils import errors
from a2a.utils.errors import A2A_ERROR_REASONS, A2AError
from a2a.utils.proto_utils import to_stream_response, validation_errors_to_bad_request
from google.protobuf import any_pb2, empty_pb2
from google.protobuf.message import Message as ProtobufMessage

from vertebra._vertebra import Request
from vertebra.agent.a2a.sdk import AGENT_CONTEXT_LOADER, TRANSPORT, A2ARequestHandler, WireEvent
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import IdentitySource, resolve_caller_identity
from vertebra.framework.routing.grpc import grpc_stream_route, grpc_unary_route
from vertebra.framework.routing.router import Route
from vertebra.utils.grpc import GrpcError, GrpcStatus
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    import grpc

    from vertebra.framework import Vertebra

__all__ = (
    "CallMetadata",
    "call_context",
    "call_metadata",
    "mount_a2a_grpc",
    "register_a2a_grpc",
    "resolve_caller",
)

SERVICE_PATH = "/lf.a2a.v1.A2AService/"
"""Path prefix shared by every A2A gRPC method."""


class CallMetadata(msgspec.Struct, frozen=True):
    """A2A facts read from gRPC metadata, shared by both gRPC bindings."""

    headers: dict[str, str]
    """Metadata keys mapped to their value, or ``""`` for a key sent more than once."""
    version: str
    """The single ``a2a-version`` value, or ``""`` when absent or repeated."""
    traceparent: str
    """The W3C ``traceparent`` value, or ``""``."""
    extensions: tuple[str, ...]
    """Every ``a2a-extensions`` and ``x-a2a-extensions`` value in arrival order."""


def call_metadata(pairs: Iterable[tuple[str, str | bytes]]) -> CallMetadata:
    """Read A2A metadata from gRPC ``(key, value)`` pairs; binary values are skipped.

    Args:
        pairs: Metadata pairs in arrival order with lowercase keys.

    Returns:
        The headers, version, traceparent, and requested extensions.
    """
    versions: list[str] = []
    extensions: list[str] = []
    headers: dict[str, str] = {}
    for key, value in pairs:
        if not isinstance(value, str):
            continue
        if key == "a2a-version":
            versions.append(value)
        elif key in ("a2a-extensions", "x-a2a-extensions"):
            extensions.append(value)
        headers[key] = value if key not in headers else ""
    return CallMetadata(
        headers=headers,
        version=versions[0] if len(versions) == 1 else "",
        traceparent=headers.get("traceparent", ""),
        extensions=tuple(extensions),
    )


def call_context(
    metadata: CallMetadata, load_context: Callable[[], Awaitable[AgentContext]], tenant: str = ""
) -> ServerCallContext:
    """Build the ``ServerCallContext`` both gRPC bindings pass to ``A2ARequestHandler``.

    Args:
        metadata: Metadata read with :func:`call_metadata`.
        load_context: Coroutine factory that resolves the caller's ``AgentContext``.
        tenant: The decoded request's ``tenant`` field.

    Returns:
        A context carrying the version and traceparent headers, the context loader, the
        ``grpc`` transport marker, the tenant, and the requested extensions.
    """
    return ServerCallContext.model_construct(
        state={
            "headers": {"a2a-version": metadata.version, "traceparent": metadata.traceparent},
            AGENT_CONTEXT_LOADER: load_context,
            TRANSPORT: "grpc",
        },
        user=UnauthenticatedUser(),
        tenant=tenant,
        requested_extensions=get_requested_extensions(list(metadata.extensions)) if metadata.extensions else set(),
    )


async def resolve_caller(
    identity_source: IdentitySource | None, headers: Mapping[str, str], peer: str | None
) -> CallerIdentity | None:
    """Resolve the caller through ``resolve_async`` or a worker thread.

    Args:
        identity_source: Application identity source, or ``None`` for anonymous calls.
        headers: Call metadata.
        peer: Client IP address, when known.

    Returns:
        The resolved identity, or ``None``.
    """
    return await resolve_caller_identity(identity_source, headers, peer)


def mount_a2a_grpc(
    app: "Vertebra",
    handler: A2ARequestHandler,
    *,
    identity_source: IdentitySource | None = None,
    require_auth: bool = False,
) -> None:
    """Register every ``lf.a2a.v1.A2AService`` method as a native ``POST`` route.

    The ingress serves the routes over HTTP/2, through TLS or ``VERTEBRA_H2C=1``.

    Args:
        app: Application whose route table receives the eleven methods.
        handler: A2A request handler backing the HTTP bindings.
        identity_source: Resolves the caller from metadata and peer address.
        require_auth: End unauthenticated calls with status ``16``.

    Raises:
        ValueError: ``require_auth`` is set without an identity source.
    """
    if require_auth and identity_source is None:
        raise ValueError("Authenticated A2A gRPC requires an identity source")
    for name, request_type, unary, stream in _routes(handler):
        path = SERVICE_PATH + name
        if unary is not None:
            app.add_route(_unary(path, request_type, unary, identity_source, require_auth))
        elif stream is not None:
            app.add_route(_stream(path, request_type, stream, identity_source, require_auth))


def register_a2a_grpc(
    server: "grpc.aio.Server",
    handler: A2ARequestHandler,
    *,
    identity_source: IdentitySource | None = None,
    require_auth: bool = False,
) -> None:
    """Register A2A 1.0 on a caller-managed gRPC server before it starts."""
    if require_auth and identity_source is None:
        raise ValueError("Authenticated A2A gRPC requires an identity source")
    grpc_mod = ensure_module("grpc", package="grpcio")
    grpc_handler_mod = ensure_module(
        "a2a.server.request_handlers.grpc_handler",
        package="a2a-sdk",
        install_package="a2a-sdk[signing]>=1.4.1",
    )
    a2a_grpc_pb2 = ensure_module(
        "a2a.types.a2a_pb2_grpc",
        package="a2a-sdk",
        install_package="a2a-sdk[signing]>=1.4.1",
    )

    def _build_context(_self: Any, context: Any) -> ServerCallContext:
        metadata = call_metadata(context.invocation_metadata() or ())
        peer = context.peer()
        family, _, address = peer.partition(":")
        source_ip = unquote(address.rpartition(":")[0]).strip("[]") if family in {"ipv4", "ipv6"} else None

        async def load_context() -> AgentContext:
            identity = await resolve_caller(identity_source, metadata.headers, source_ip)
            if require_auth and (identity is None or not identity.is_authenticated):
                await context.abort(grpc_mod.StatusCode.UNAUTHENTICATED, "Valid credentials are required")
            return AgentContext(identity=identity)

        return call_context(metadata, load_context)

    builder_cls = type(
        "_ContextBuilder",
        (grpc_handler_mod.GrpcServerCallContextBuilder,),
        {"build": _build_context},
    )
    register: Callable[[Any, Any], None] = a2a_grpc_pb2.add_A2AServiceServicer_to_server
    register(grpc_handler_mod.GrpcHandler(handler, builder_cls()), server)


_ERROR_DOMAIN = "a2a-protocol.org"
_status_pb2 = ensure_module("google.rpc.status_pb2", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1")
_error_details_pb2 = ensure_module(
    "google.rpc.error_details_pb2", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"
)
_STREAM_CLOSE_POLL_SECONDS = 0.5
_STATUS_CODES: dict[type[A2AError], GrpcStatus] = {
    errors.InvalidRequestError: GrpcStatus.INVALID_ARGUMENT,
    errors.InvalidParamsError: GrpcStatus.INVALID_ARGUMENT,
    errors.ContentTypeNotSupportedError: GrpcStatus.INVALID_ARGUMENT,
    errors.MethodNotFoundError: GrpcStatus.NOT_FOUND,
    errors.TaskNotFoundError: GrpcStatus.NOT_FOUND,
    errors.TaskNotCancelableError: GrpcStatus.FAILED_PRECONDITION,
    errors.PushNotificationNotSupportedError: GrpcStatus.FAILED_PRECONDITION,
    errors.UnsupportedOperationError: GrpcStatus.FAILED_PRECONDITION,
    errors.ExtendedAgentCardNotConfiguredError: GrpcStatus.FAILED_PRECONDITION,
    errors.ExtensionSupportRequiredError: GrpcStatus.FAILED_PRECONDITION,
    errors.VersionNotSupportedError: GrpcStatus.FAILED_PRECONDITION,
    errors.InternalError: GrpcStatus.INTERNAL,
    errors.InvalidAgentResponseError: GrpcStatus.INTERNAL,
}

type _UnaryInvoke = Callable[[Any, ServerCallContext], Awaitable[ProtobufMessage]]
type _StreamInvoke = Callable[[Any, ServerCallContext], AsyncGenerator[WireEvent]]


def _peer(request: Request) -> str | None:
    client = cast("Mapping[str, Any]", request.asgi_scope()).get("client")
    return str(client[0]) if client else None


def _call_context(
    request: Request, tenant: str, identity_source: IdentitySource | None, require_auth: bool
) -> ServerCallContext:
    metadata = call_metadata(request.headers.items())

    async def load_context() -> AgentContext:
        peer = _peer(request) if identity_source is not None else None
        identity = await resolve_caller(identity_source, metadata.headers, peer)
        if require_auth and (identity is None or not identity.is_authenticated):
            raise GrpcError(GrpcStatus.UNAUTHENTICATED, "Valid credentials are required")
        return AgentContext(identity=identity)

    return call_context(metadata, load_context, tenant)


def _status_error(error: A2AError) -> GrpcError:
    """Map an A2A error to a gRPC status with ``google.rpc.Status`` details."""
    code = _STATUS_CODES.get(type(error))
    if code is None:
        return GrpcError(GrpcStatus.UNKNOWN, f"Unknown error type: {error}")
    message = str(getattr(error, "message", None) or error)
    status = _status_pb2.Status(code=int(code), message=message)
    info = any_pb2.Any()
    info.Pack(
        _error_details_pb2.ErrorInfo(reason=A2A_ERROR_REASONS.get(type(error), "UNKNOWN_ERROR"), domain=_ERROR_DOMAIN)
    )
    status.details.append(info)
    data = getattr(error, "data", None)
    if isinstance(error, errors.InvalidParamsError) and isinstance(data, Mapping) and data.get("errors"):
        violations = any_pb2.Any()
        violations.Pack(validation_errors_to_bad_request(data["errors"]))
        status.details.append(violations)
    return GrpcError(code, message, status_details=status.SerializeToString())


def _unary(
    path: str,
    request_type: type[ProtobufMessage],
    invoke: _UnaryInvoke,
    identity_source: IdentitySource | None,
    require_auth: bool,
) -> Route:
    async def call(message: Any, request: Request) -> bytes:
        context = _call_context(request, getattr(message, "tenant", ""), identity_source, require_auth)
        try:
            result = await invoke(message, context)
        except A2AError as error:
            raise _status_error(error) from None
        payload: bytes = result.SerializeToString()
        return payload

    return grpc_unary_route(path, request_type, call)


def _stream(
    path: str,
    request_type: type[ProtobufMessage],
    invoke: _StreamInvoke,
    identity_source: IdentitySource | None,
    require_auth: bool,
) -> Route:
    async def call(message: Any, request: Request) -> AsyncIterator[bytes]:
        context = _call_context(request, getattr(message, "tenant", ""), identity_source, require_auth)
        events = invoke(message, context)
        try:
            async for event in events:
                yield to_stream_response(event).SerializeToString()
        except A2AError as error:
            raise _status_error(error) from None
        finally:
            await events.aclose()

    return grpc_stream_route(path, request_type, call, close_poll_seconds=_STREAM_CLOSE_POLL_SECONDS)


def _routes(
    handler: A2ARequestHandler,
) -> tuple[tuple[str, type[ProtobufMessage], _UnaryInvoke | None, _StreamInvoke | None], ...]:
    async def send_message(message: proto.SendMessageRequest, context: ServerCallContext) -> ProtobufMessage:
        result = await handler.on_message_send(message, context)
        if isinstance(result, proto.Task):
            return proto.SendMessageResponse(task=result)
        return proto.SendMessageResponse(message=result)

    async def delete_push_config(
        message: proto.DeleteTaskPushNotificationConfigRequest, context: ServerCallContext
    ) -> ProtobufMessage:
        await handler.on_delete_task_push_notification_config(message, context)
        return empty_pb2.Empty()

    return (
        ("SendMessage", proto.SendMessageRequest, send_message, None),
        ("SendStreamingMessage", proto.SendMessageRequest, None, handler.on_message_send_stream),
        ("GetTask", proto.GetTaskRequest, handler.on_get_task, None),
        ("ListTasks", proto.ListTasksRequest, handler.on_list_tasks, None),
        ("CancelTask", proto.CancelTaskRequest, handler.on_cancel_task, None),
        ("SubscribeToTask", proto.SubscribeToTaskRequest, None, handler.on_subscribe_to_task),
        (
            "CreateTaskPushNotificationConfig",
            proto.TaskPushNotificationConfig,
            handler.on_create_task_push_notification_config,
            None,
        ),
        (
            "GetTaskPushNotificationConfig",
            proto.GetTaskPushNotificationConfigRequest,
            handler.on_get_task_push_notification_config,
            None,
        ),
        (
            "ListTaskPushNotificationConfigs",
            proto.ListTaskPushNotificationConfigsRequest,
            handler.on_list_task_push_notification_configs,
            None,
        ),
        ("GetExtendedAgentCard", proto.GetExtendedAgentCardRequest, handler.on_get_extended_agent_card, None),
        ("DeleteTaskPushNotificationConfig", proto.DeleteTaskPushNotificationConfigRequest, delete_push_config, None),
    )
