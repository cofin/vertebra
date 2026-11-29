"""A2A Protobuf types at the boundary of the Vertebra task service."""

import asyncio
import base64
import binascii
import re
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, aclosing, contextmanager, suppress
from typing import TYPE_CHECKING, Any, cast

import anyio
import msgspec
from a2a.server.context import ServerCallContext
from a2a.server.request_handlers.request_handler import RequestHandler
from a2a.types import a2a_pb2 as proto
from a2a.utils import errors
from a2a.utils.proto_utils import to_stream_response, validate_proto_required_fields
from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.message import Message as ProtobufMessage
from google.protobuf.struct_pb2 import Struct, Value

from vertebra.agent.a2a import models
from vertebra.agent.a2a.service import (
    CONTENT_TYPE_NOT_SUPPORTED,
    EXTENDED_CARD_NOT_CONFIGURED,
    PUSH_NOTIFICATION_NOT_SUPPORTED,
    TASK_NOT_CANCELABLE,
    TASK_NOT_FOUND,
    UNSUPPORTED_OPERATION,
    A2AService,
)
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.telemetry.otel import TraceContext

AGENT_CONTEXT = "vertebra.agent_context"
AGENT_CONTEXT_LOADER = "vertebra.agent_context_loader"
TRANSPORT = "vertebra.a2a_transport"
_VERSION = re.compile(r"1\.0(?:\.[0-9]+)?")
_STATES: dict[models.TaskState, proto.TaskState] = {
    "submitted": proto.TASK_STATE_SUBMITTED,
    "working": proto.TASK_STATE_WORKING,
    "input-required": proto.TASK_STATE_INPUT_REQUIRED,
    "auth-required": proto.TASK_STATE_AUTH_REQUIRED,
    "completed": proto.TASK_STATE_COMPLETED,
    "failed": proto.TASK_STATE_FAILED,
    "canceled": proto.TASK_STATE_CANCELED,
    "rejected": proto.TASK_STATE_REJECTED,
}
_STATE_NAMES: dict[proto.TaskState, models.TaskState] = {value: key for key, value in _STATES.items()}
_LEGACY_MEDIA_TYPES = {"text": "text/plain", "data": "application/json"}
_ERRORS: dict[int, type[errors.A2AError]] = {
    INVALID_PARAMS: errors.InvalidParamsError,
    TASK_NOT_FOUND: errors.TaskNotFoundError,
    TASK_NOT_CANCELABLE: errors.TaskNotCancelableError,
    PUSH_NOTIFICATION_NOT_SUPPORTED: errors.PushNotificationNotSupportedError,
    UNSUPPORTED_OPERATION: errors.UnsupportedOperationError,
    CONTENT_TYPE_NOT_SUPPORTED: errors.ContentTypeNotSupportedError,
    EXTENDED_CARD_NOT_CONFIGURED: errors.ExtendedAgentCardNotConfiguredError,
}

type TaskEvent = models.Task | models.TaskStatusUpdateEvent | models.TaskArtifactUpdateEvent
type WireEvent = proto.Message | proto.Task | proto.TaskStatusUpdateEvent | proto.TaskArtifactUpdateEvent
type InterfaceResolver = Callable[[Mapping[str, str]], Sequence[proto.AgentInterface]]
type TenantAuthorizer = Callable[[AgentContext, str], bool | Awaitable[bool]]


class A2ABindingsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configure native HTTP bindings and the shared A2A wire adapter."""

    http_json_path: str | None = None
    grpc_target: str | None = None
    legacy_path: str | None = None
    card_template: proto.AgentCard | None = None
    card_signer: Callable[[proto.AgentCard], proto.AgentCard] | None = None
    authorize_tenant: TenantAuthorizer | None = None


def _struct(value: Struct, present: bool) -> dict[str, Any] | None:
    return MessageToDict(value) if present else None


def _part_from_wire(part: proto.Part) -> models.Part:
    metadata = _struct(part.metadata, part.HasField("metadata"))
    filename = part.filename or None
    media_type = part.media_type or None
    match part.WhichOneof("content"):
        case "text":
            return models.TextPart(text=part.text, metadata=metadata, filename=filename, media_type=media_type)
        case "data":
            return models.DataPart(
                data=MessageToDict(part.data), metadata=metadata, filename=filename, media_type=media_type
            )
        case "raw" | "url":
            file = models.FileContent(
                data=base64.b64encode(part.raw).decode("ascii") if part.HasField("raw") else None,
                uri=part.url if part.HasField("url") else None,
                mime_type=media_type,
                filename=filename,
            )
            return models.FilePart(file=file, metadata=metadata, filename=filename, media_type=media_type)
        case _:
            raise errors.InvalidParamsError("A2A parts require text, data, raw bytes, or a URL")


def _part_to_wire(part: models.Part) -> proto.Part:
    result = proto.Part(filename=part.filename or "", media_type=part.media_type or "")
    if part.metadata is not None:
        result.metadata.CopyFrom(ParseDict(part.metadata, Struct()))
    if isinstance(part, models.TextPart):
        result.text = part.text
    elif isinstance(part, models.DataPart):
        result.data.CopyFrom(ParseDict(part.data, Value()))
    else:
        result.filename = part.filename or part.file.filename or ""
        result.media_type = part.media_type or part.file.mime_type or ""
        if part.file.data is not None:
            try:
                result.raw = base64.b64decode(part.file.data, validate=True)
            except binascii.Error:
                raise errors.InvalidAgentResponseError("A2A task contains invalid binary data") from None
        elif part.file.uri is not None:
            result.url = part.file.uri
        else:
            raise errors.InvalidAgentResponseError("A2A file needs bytes or a URL")
    return result


def _message_from_wire(message: proto.Message) -> models.Message:
    if message.role != proto.ROLE_USER or not message.parts:
        raise errors.InvalidParamsError("A2A send requires a user message with at least one part")
    return models.Message(
        message_id=message.message_id,
        role="user",
        parts=tuple(_part_from_wire(part) for part in message.parts),
        task_id=message.task_id or None,
        context_id=message.context_id or None,
        metadata=_struct(message.metadata, message.HasField("metadata")),
        extensions=tuple(message.extensions),
        reference_task_ids=tuple(message.reference_task_ids),
    )


def _message_to_wire(message: models.Message) -> proto.Message:
    result = proto.Message(
        message_id=message.message_id,
        role=proto.ROLE_USER if message.role == "user" else proto.ROLE_AGENT,
        parts=[_part_to_wire(part) for part in message.parts],
        task_id=message.task_id or "",
        context_id=message.context_id or "",
        extensions=message.extensions,
        reference_task_ids=message.reference_task_ids,
    )
    if message.metadata is not None:
        result.metadata.CopyFrom(ParseDict(message.metadata, Struct()))
    return result


def _artifact_to_wire(artifact: models.Artifact) -> proto.Artifact:
    result = proto.Artifact(
        artifact_id=artifact.artifact_id,
        name=artifact.name or "",
        description=artifact.description or "",
        parts=[_part_to_wire(part) for part in artifact.parts],
        extensions=artifact.extensions,
    )
    if artifact.metadata is not None:
        result.metadata.CopyFrom(ParseDict(artifact.metadata, Struct()))
    return result


def _status_to_wire(status: models.TaskStatus) -> proto.TaskStatus:
    result = proto.TaskStatus(state=_STATES[status.state])
    if status.message is not None:
        result.message.CopyFrom(_message_to_wire(status.message))
    if status.timestamp is not None:
        result.timestamp.FromJsonString(status.timestamp)
    return result


def _event_to_wire(event: TaskEvent) -> WireEvent:
    context_id = event.context_id or ""
    match event:
        case models.Task():
            result: WireEvent = proto.Task(
                id=event.task_id,
                context_id=context_id,
                status=_status_to_wire(event.status),
                artifacts=[_artifact_to_wire(artifact) for artifact in event.artifacts],
                history=[_message_to_wire(message) for message in event.history],
            )
        case models.TaskStatusUpdateEvent():
            result = proto.TaskStatusUpdateEvent(
                task_id=event.task_id,
                context_id=context_id,
                status=_status_to_wire(event.status),
            )
        case _:
            result = proto.TaskArtifactUpdateEvent(
                task_id=event.task_id,
                context_id=context_id,
                artifact=_artifact_to_wire(event.artifact),
                append=event.append,
                last_chunk=event.last_chunk,
            )
    if event.metadata is not None:
        result.metadata.CopyFrom(ParseDict(event.metadata, Struct()))
    return result


def _push_from_wire(config: proto.TaskPushNotificationConfig) -> models.PushNotificationConfig:
    auth = config.authentication
    return models.PushNotificationConfig(
        id=config.id or None,
        url=config.url,
        token=config.token or None,
        authentication=models.PushNotificationAuthenticationInfo(
            schemes=(auth.scheme,), credentials=auth.credentials or None
        )
        if config.HasField("authentication")
        else None,
    )


def _push_to_wire(config: models.TaskPushNotificationConfig, tenant: str) -> proto.TaskPushNotificationConfig:
    native = config.config
    result = proto.TaskPushNotificationConfig(
        id=native.id or "",
        task_id=config.task_id,
        tenant=tenant,
        url=native.url,
        token=native.token or "",
    )
    auth = native.authentication
    if auth is not None and auth.schemes:
        result.authentication.scheme = auth.schemes[0]
        if auth.credentials:
            result.authentication.credentials = auth.credentials
    return result


def _send_options(request: proto.SendMessageRequest) -> models.A2ASendOptions:
    config = request.configuration
    return models.A2ASendOptions(
        return_immediately=config.return_immediately,
        history_length=config.history_length if config.HasField("history_length") else None,
        accepted_output_modes=tuple(config.accepted_output_modes),
        push_notification_config=(
            _push_from_wire(config.task_push_notification_config)
            if config.HasField("task_push_notification_config")
            else None
        ),
        metadata=_struct(request.metadata, request.HasField("metadata")),
    )


@contextmanager
def _service_errors() -> Iterator[None]:
    try:
        yield
    except JSONRPCException as exc:
        error_type = _ERRORS.get(exc.error.code, errors.InternalError)
        message = exc.error.message if exc.error.code != -32000 and error_type is not errors.InternalError else None
        raise error_type(message) from None


def _media_types(modes: Sequence[str]) -> tuple[str, ...]:
    return tuple(_LEGACY_MEDIA_TYPES.get(mode, mode) for mode in modes)


def _effective_capabilities(service: A2AService, options: A2ABindingsConfig) -> proto.AgentCapabilities:
    capabilities = proto.AgentCapabilities()
    if options.card_template is not None:
        capabilities.CopyFrom(options.card_template.capabilities)
    local_card = service.config.agent_card
    defaults = local_card.capabilities if local_card is not None else models.AgentCapabilities()
    capabilities.streaming = (
        service.config.enable_streaming
        and defaults.streaming
        and (not capabilities.HasField("streaming") or capabilities.streaming)
    )
    capabilities.push_notifications = (
        service.config.enable_push_notifications
        and defaults.push_notifications
        and (not capabilities.HasField("push_notifications") or capabilities.push_notifications)
    )
    capabilities.extended_agent_card = (
        service.config.extended_card is not None
        and defaults.extended_card
        and (not capabilities.HasField("extended_agent_card") or capabilities.extended_agent_card)
    )
    return capabilities


def build_agent_card(
    service: A2AService,
    options: A2ABindingsConfig,
    *,
    interfaces: Sequence[proto.AgentInterface],
    headers: Mapping[str, str] | None = None,
    extended: models.AgentCard | None = None,
) -> proto.AgentCard | None:
    """Publish capabilities and interfaces only after mounting the matching transports."""
    local_card = extended or service.resolve_agent_card(headers=headers)
    template = options.card_template
    if local_card is None and template is None:
        return None

    result = proto.AgentCard()
    if local_card is not None:
        data = local_card.to_dict()
        for field in ("supportedInterfaces", "capabilities", "signatures"):
            data.pop(field, None)
        ParseDict(data, result)
        result.version = local_card.version
        result.default_input_modes[:] = _media_types(local_card.default_input_modes)
        result.default_output_modes[:] = _media_types(local_card.default_output_modes)
    if template is not None:
        settings = proto.AgentCard()
        settings.CopyFrom(template)
        for field in ("supported_interfaces", "signatures", "skills"):
            settings.ClearField(field)
        if settings.default_input_modes:
            result.ClearField("default_input_modes")
        if settings.default_output_modes:
            result.ClearField("default_output_modes")
        result.MergeFrom(settings)
        known = {skill.id for skill in template.skills}
        projected = [skill for skill in result.skills if skill.id not in known]
        result.ClearField("skills")
        result.skills.extend((*template.skills, *projected))
    result.supported_interfaces.extend(interfaces)
    if not result.version:
        result.version = "1.0"
    result.capabilities.CopyFrom(_effective_capabilities(service, options))
    if options.card_signer is not None:
        result = options.card_signer(result)
    return result


def serialize_push_event(event: models.TaskStatusUpdateEvent | models.TaskArtifactUpdateEvent) -> tuple[bytes, str]:
    """Deliver the same A2A event envelope used by the streaming bindings."""
    return encode_json_bytes(MessageToDict(to_stream_response(_event_to_wire(event)))), "application/a2a+json"


class A2ARequestHandler(RequestHandler):
    """Map all A2A operations to the caller-scoped Vertebra task service."""

    def __init__(
        self,
        service: A2AService,
        options: A2ABindingsConfig | None = None,
        *,
        resolve_interfaces: InterfaceResolver | None = None,
    ) -> None:
        service.require_atomic_task_store()
        self.service = service
        self.options = options or A2ABindingsConfig()
        self._resolve_interfaces = resolve_interfaces
        self._capabilities = _effective_capabilities(service, self.options)
        template = self.options.card_template
        local_card = service.config.agent_card
        input_modes: Sequence[str] = tuple(template.default_input_modes) if template is not None else ()
        if not input_modes and local_card is not None:
            input_modes = local_card.default_input_modes
        self._input_modes = frozenset(self._media_type(mode) for mode in _media_types(input_modes))
        service.push_dispatcher.event_serializer = serialize_push_event

    def card(self, headers: Mapping[str, str], *, extended: models.AgentCard | None = None) -> proto.AgentCard | None:
        """Return the official public or authorized extended card for configured interfaces."""
        interfaces = self._resolve_interfaces(headers) if self._resolve_interfaces is not None else ()
        return build_agent_card(self.service, self.options, interfaces=interfaces, headers=headers, extended=extended)

    def _observe_rpc(self, operation: str, context: ServerCallContext) -> AbstractContextManager["TraceContext"]:
        return self.service.telemetry.span_rpc("a2a", operation, headers=context.state.get("headers"))

    async def _observe_stream(
        self, operation: str, context: ServerCallContext, source: AsyncGenerator[WireEvent]
    ) -> AsyncGenerator[WireEvent]:
        """Keep the stream and its span in one task even when the transport changes consumers."""
        sender, receiver = anyio.create_memory_object_stream[WireEvent](0)

        async def produce() -> Exception | None:
            async with sender:
                try:
                    with self._observe_rpc(operation, context):
                        async with aclosing(source):
                            async for event in source:
                                await sender.send(event)
                except Exception as error:
                    return error
            return None

        producer = asyncio.create_task(produce())
        async with receiver:
            try:
                async for event in receiver:
                    yield event
                if (error := await producer) is not None:
                    raise error
            finally:
                if not producer.done():
                    producer.cancel()
                    with anyio.CancelScope(shield=True), suppress(asyncio.CancelledError):
                        await producer

    async def _context(self, request: ProtobufMessage, context: ServerCallContext) -> tuple[AgentContext, str]:
        headers = context.state.get("headers", {})
        version = headers.get("a2a-version") or headers.get("A2A-Version") or "0.3"
        if not isinstance(version, str) or _VERSION.fullmatch(version.strip()) is None:
            raise errors.VersionNotSupportedError("This interface supports A2A version 1.0")
        missing = {ext.uri for ext in self._capabilities.extensions if ext.required} - context.requested_extensions
        if missing:
            raise errors.ExtensionSupportRequiredError(data={"requiredExtensions": sorted(missing)})
        validate_proto_required_fields(request)
        identity = context.state.get(AGENT_CONTEXT)
        if identity is None and (load_context := context.state.get(AGENT_CONTEXT_LOADER)) is not None:
            identity = await load_context()
            context.state[AGENT_CONTEXT] = identity
        caller = identity if isinstance(identity, AgentContext) else AgentContext()
        field_tenant = str(getattr(request, "tenant", ""))
        if context.tenant and field_tenant and context.tenant != field_tenant:
            raise errors.InvalidParamsError("Conflicting tenant selectors")
        tenant = context.tenant or field_tenant
        if tenant and (not caller.identity.is_authenticated or tenant != caller.identity.tenant_id):
            authorizer = self.options.authorize_tenant
            if authorizer is None or not caller.identity.is_authenticated:
                raise errors.InvalidParamsError("Tenant is unavailable to this caller")
            allowed = authorizer(caller, tenant)
            if not (allowed if isinstance(allowed, bool) else await allowed):
                raise errors.InvalidParamsError("Tenant is unavailable to this caller")
        return caller, tenant

    @staticmethod
    def _media_type(value: str) -> str:
        return value.partition(";")[0].strip().lower()

    def _require_push(self) -> None:
        if not self._capabilities.push_notifications:
            raise errors.PushNotificationNotSupportedError

    def _incoming(self, params: proto.SendMessageRequest) -> tuple[models.Message, models.A2ASendOptions]:
        if self._input_modes:
            for part in params.message.parts:
                kind = self._media_type(part.media_type)
                general = kind.partition("/")[0] + "/*"
                if kind and not self._input_modes.intersection((kind, general, "*/*")):
                    raise errors.ContentTypeNotSupportedError
        options = _send_options(params)
        if options.push_notification_config is not None:
            self._require_push()
        return _message_from_wire(params.message), options

    async def on_message_send(
        self, params: proto.SendMessageRequest, context: ServerCallContext
    ) -> proto.Task | proto.Message:
        """Start or continue a task using the caller's authorization."""
        with self._observe_rpc("SendMessage", context):
            caller, tenant = await self._context(params, context)
            message, options = self._incoming(params)
            with _service_errors():
                reply = await self.service.respond_direct(message, caller, tenant=tenant, options=options)
                if reply is not None:
                    return _message_to_wire(reply)
                result = await self.service.send_message(message, caller, tenant=tenant, options=options)
            wire = _event_to_wire(result)
            assert isinstance(wire, proto.Task)
            return wire

    async def on_message_send_stream(
        self,
        params: proto.SendMessageRequest,
        context: ServerCallContext,
    ) -> AsyncGenerator[WireEvent]:
        """Send a message and stream official snapshots and updates."""
        events = self._message_send_stream(params, context)
        async with aclosing(self._observe_stream("SendStreamingMessage", context, events)) as stream:
            async for event in stream:
                yield event

    async def _message_send_stream(
        self, params: proto.SendMessageRequest, context: ServerCallContext
    ) -> AsyncGenerator[WireEvent]:
        caller, tenant = await self._context(params, context)
        if not self._capabilities.streaming:
            raise errors.UnsupportedOperationError("A2A streaming is disabled")
        message, options = self._incoming(params)
        with _service_errors():
            reply = await self.service.respond_direct(message, caller, tenant=tenant, options=options)
            if reply is not None:
                yield _message_to_wire(reply)
                return
            stream = self.service.send_streaming_message(message, caller, tenant=tenant, options=options)
            async with aclosing(stream):
                async for event in stream:
                    yield _event_to_wire(event)

    async def on_get_task(self, params: proto.GetTaskRequest, context: ServerCallContext) -> proto.Task:
        """Fetch a task and its requested history."""
        with self._observe_rpc("GetTask", context):
            caller, tenant = await self._context(params, context)
            with _service_errors():
                task = self.service.get_task(
                    params.id,
                    caller,
                    tenant=tenant,
                    history_length=params.history_length if params.HasField("history_length") else None,
                )
            wire = _event_to_wire(task)
            assert isinstance(wire, proto.Task)
            return wire

    async def on_list_tasks(
        self, params: proto.ListTasksRequest, context: ServerCallContext
    ) -> proto.ListTasksResponse:
        """Filter tasks within the caller's scope and return a server-issued page."""
        with self._observe_rpc("ListTasks", context):
            caller, tenant = await self._context(params, context)
            status = _STATE_NAMES.get(params.status)
            if status is None and params.status != proto.TASK_STATE_UNSPECIFIED:
                raise errors.InvalidParamsError("Unknown A2A task status")
            with _service_errors():
                page = self.service.list_tasks(
                    caller,
                    tenant=tenant,
                    context_id=params.context_id or None,
                    status=status,
                    page_size=params.page_size if params.HasField("page_size") else 50,
                    page_token=params.page_token or None,
                    history_length=params.history_length if params.HasField("history_length") else None,
                    include_artifacts=params.include_artifacts,
                    status_timestamp_after=params.status_timestamp_after.ToJsonString()
                    if params.HasField("status_timestamp_after")
                    else None,
                )
            return proto.ListTasksResponse(
                tasks=[cast("proto.Task", _event_to_wire(task)) for task in page.tasks],
                page_size=page.page_size,
                next_page_token=page.next_page_token or "",
                total_size=page.total_size,
            )

    async def on_cancel_task(self, params: proto.CancelTaskRequest, context: ServerCallContext) -> proto.Task:
        """Cancel a caller-owned task and return its persisted terminal state."""
        with self._observe_rpc("CancelTask", context):
            caller, tenant = await self._context(params, context)
            with _service_errors():
                task = await self.service.cancel_task(params.id, caller, tenant=tenant)
            wire = _event_to_wire(task)
            assert isinstance(wire, proto.Task)
            return wire

    async def on_subscribe_to_task(
        self,
        params: proto.SubscribeToTaskRequest,
        context: ServerCallContext,
    ) -> AsyncGenerator[WireEvent]:
        """Subscribe to a caller-owned task's remaining events."""
        events = self._subscribe_to_task(params, context)
        async with aclosing(self._observe_stream("SubscribeToTask", context, events)) as stream:
            async for event in stream:
                yield event

    async def _subscribe_to_task(
        self, params: proto.SubscribeToTaskRequest, context: ServerCallContext
    ) -> AsyncGenerator[WireEvent]:
        caller, tenant = await self._context(params, context)
        if not self._capabilities.streaming:
            raise errors.UnsupportedOperationError("A2A streaming is disabled")
        with _service_errors():
            async with aclosing(self.service.subscribe_to_task(params.id, caller, tenant=tenant)) as stream:
                async for event in stream:
                    yield _event_to_wire(event)

    async def on_create_task_push_notification_config(
        self,
        params: proto.TaskPushNotificationConfig,
        context: ServerCallContext,
    ) -> proto.TaskPushNotificationConfig:
        """Set up webhook delivery for a caller-owned task."""
        with self._observe_rpc("CreateTaskPushNotificationConfig", context):
            caller, tenant = await self._context(params, context)
            self._require_push()
            with _service_errors():
                config = await self.service.create_push_notification_config(
                    params.task_id,
                    _push_from_wire(params),
                    caller,
                    tenant=tenant,
                    config_id=params.id or None,
                )
            return _push_to_wire(config, tenant)

    async def on_get_task_push_notification_config(
        self,
        params: proto.GetTaskPushNotificationConfigRequest,
        context: ServerCallContext,
    ) -> proto.TaskPushNotificationConfig:
        """Get a caller-owned task's webhook configuration."""
        with self._observe_rpc("GetTaskPushNotificationConfig", context):
            caller, tenant = await self._context(params, context)
            self._require_push()
            with _service_errors():
                return _push_to_wire(
                    self.service.get_push_notification_config(params.task_id, params.id, caller, tenant=tenant), tenant
                )

    async def on_list_task_push_notification_configs(
        self,
        params: proto.ListTaskPushNotificationConfigsRequest,
        context: ServerCallContext,
    ) -> proto.ListTaskPushNotificationConfigsResponse:
        """List the available webhook configurations for the task."""
        with self._observe_rpc("ListTaskPushNotificationConfigs", context):
            caller, tenant = await self._context(params, context)
            self._require_push()
            with _service_errors():
                page = self.service.list_push_notification_configs(
                    params.task_id,
                    caller,
                    tenant=tenant,
                    page_size=params.page_size or 50,
                    page_token=params.page_token or None,
                )
            return proto.ListTaskPushNotificationConfigsResponse(
                configs=[_push_to_wire(config, tenant) for config in page.configs],
                next_page_token=page.next_page_token or "",
            )

    async def on_delete_task_push_notification_config(
        self,
        params: proto.DeleteTaskPushNotificationConfigRequest,
        context: ServerCallContext,
    ) -> None:
        """Remove an existing webhook configuration."""
        with self._observe_rpc("DeleteTaskPushNotificationConfig", context):
            caller, tenant = await self._context(params, context)
            self._require_push()
            with _service_errors():
                self.service.delete_push_notification_config(params.task_id, params.id, caller, tenant=tenant)

    async def on_get_extended_agent_card(
        self,
        params: proto.GetExtendedAgentCardRequest,
        context: ServerCallContext,
    ) -> proto.AgentCard:
        """Return a signed extended card only after the service authorizes the caller."""
        with self._observe_rpc("GetExtendedAgentCard", context):
            caller, _ = await self._context(params, context)
            if not self._capabilities.extended_agent_card:
                raise errors.UnsupportedOperationError("An extended A2A Agent Card is unavailable")
            headers = context.state.get("headers", {})
            with _service_errors():
                local = self.service.get_extended_agent_card(caller, headers=headers)
            result = self.card(headers, extended=local)
            if result is None:
                raise errors.ExtendedAgentCardNotConfiguredError
            return result
