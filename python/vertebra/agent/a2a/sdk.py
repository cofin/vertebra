"""A2A Protobuf types at the boundary of the Vertebra task service."""

import asyncio
import base64
import binascii
import contextvars
import re
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec
from a2a.server.context import ServerCallContext
from a2a.server.request_handlers.request_handler import RequestHandler
from a2a.types import a2a_pb2 as proto
from a2a.utils import errors
from a2a.utils.proto_utils import to_stream_response, validate_proto_required_fields
from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.struct_pb2 import Struct, Value

from vertebra.agent.a2a import models, wire
from vertebra.agent.a2a.service import (
    CONTENT_TYPE_NOT_SUPPORTED,
    EXTENDED_CARD_NOT_CONFIGURED,
    PUSH_NOTIFICATION_NOT_SUPPORTED,
    TASK_NOT_CANCELABLE,
    TASK_NOT_FOUND,
    UNSUPPORTED_OPERATION,
    A2AService,
)
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, CallerIdentity, LoweredHeaders
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.telemetry.otel import TraceContext

__all__ = (
    "AGENT_CONTEXT_LOADER",
    "PROTOCOL_VERSION",
    "TRANSPORT",
    "A2ABindingsConfig",
    "A2ACall",
    "A2AEventStream",
    "A2ARequestHandler",
    "WireEvent",
    "build_agent_card",
    "parse_a2a_version_header",
    "serialize_push_event",
)

AGENT_CONTEXT = "vertebra.agent_context"
AGENT_CONTEXT_LOADER = "vertebra.agent_context_loader"
PROTOCOL_VERSION = "vertebra.a2a_protocol_version"
TRANSPORT = "vertebra.a2a_transport"

type TaskEvent = models.Task | models.TaskStatusUpdateEvent | models.TaskArtifactUpdateEvent
type WireEvent = proto.Message | proto.Task | proto.TaskStatusUpdateEvent | proto.TaskArtifactUpdateEvent
type InterfaceResolver = Callable[[Mapping[str, str]], Sequence[proto.AgentInterface]]
type TenantAuthorizer = Callable[[AgentContext, str], bool | Awaitable[bool]]


class A2ABindingsConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configure native HTTP and gRPC bindings and the shared A2A wire adapter."""

    http_json_path: str | None = None
    """Mount prefix of the HTTP+JSON binding."""
    grpc_target: str | None = None
    """Authority the card advertises for gRPC. Without ``grpc_ingress`` the host serves it through ``register_a2a_grpc`` on its own ``grpc.aio.Server``."""
    grpc_ingress: bool = False
    """Serve ``lf.a2a.v1.A2AService`` from native routes on the Vertebra listener. The ingress needs HTTP/2, through TLS or ``VERTEBRA_H2C=1``."""
    grpc_require_auth: bool = False
    """End ingress gRPC calls without an authenticated identity with status ``16``; requires an identity source."""
    v03_path: str | None = None
    card_template: proto.AgentCard | None = None
    card_signer: Callable[[proto.AgentCard], proto.AgentCard] | None = None
    authorize_tenant: TenantAuthorizer | None = None
    enable_otel_plugin: bool = False
    """Instantiate an instance-scoped ``a2a.plugins.otel.OpenTelemetryPlugin`` wrapped in ``a2a.plugins.manager.sequential``."""
    otel_tracer_provider: Any | None = None
    """Optional OpenTelemetry ``TracerProvider`` forwarded to ``OpenTelemetryPlugin`` when enabled."""


class A2ACall(msgspec.Struct, frozen=True, kw_only=True):
    """Transport-neutral facts of one A2A request that the model operations authorize against."""

    headers: Mapping[str, str]
    transport: str
    context: AgentContext | None = None
    load_context: Callable[[], Awaitable[AgentContext]] | None = None
    tenant: str = ""
    requested_extensions: frozenset[str] = frozenset()
    protocol_version: Literal["1.0", "0.3"] = "1.0"


class _StreamPluginHook:
    """Dispatches stream events and final close notifications to an instance-scoped plugin manager."""

    __slots__ = ("_context", "_method", "_plugins", "_request", "_response_cls")

    def __init__(
        self,
        plugins: Any,
        method: str,
        request: Any,
        context: ServerCallContext,
        response_cls: Any,
    ) -> None:
        self._plugins = plugins
        self._method = method
        self._request = request
        self._context = context
        self._response_cls = response_cls

    async def next_event[T](self, call: Callable[[], Awaitable[T]]) -> T:
        return cast("T", await self._plugins.wrap_server_call(self._request, call))

    async def emit(self, event: models.Message | models.A2ATaskEvent) -> None:
        await self._plugins.after_handler_run(
            self._response_cls(
                self._method,
                event_or_message_to_wire(event),
                self._context,
                is_stream_event=True,
                is_final=False,
            )
        )

    async def finish(self, error: BaseException | None) -> None:
        await self._plugins.after_handler_run(
            self._response_cls(
                self._method,
                None,
                self._context,
                error=error,
                is_final=True,
            )
        )


class A2AEventStream(AsyncIterator[models.Message | models.A2ATaskEvent]):
    """Events of one streaming A2A operation, owning its RPC span.

    The span is entered in a setup task that runs in a copied `contextvars.Context`, and `aclose`
    exits it in that same `Context`, so any task may consume the stream. Callers close the stream
    in `finally`.
    """

    __slots__ = ("_closed", "_context", "_failure", "_finished", "_first", "_plugin_hook", "_source", "_span")

    def __init__(
        self,
        context: contextvars.Context,
        span: AbstractContextManager[Any],
        first: models.Message | models.A2ATaskEvent,
        source: AsyncGenerator[models.A2ATaskEvent] | None,
        *,
        plugin_hook: _StreamPluginHook | None = None,
    ) -> None:
        self._context = context
        self._span = span
        self._first: models.Message | models.A2ATaskEvent | None = first
        self._source = source
        self._plugin_hook = plugin_hook
        self._closed = False
        self._finished = False
        self._failure: BaseException | None = None

    @property
    def first_event(self) -> models.Message | models.A2ATaskEvent | None:
        """The buffered first event, or ``None`` once it was read."""
        return self._first

    def __aiter__(self) -> "A2AEventStream":
        return self

    async def __anext__(self) -> models.Message | models.A2ATaskEvent:
        """Return the buffered first event once, then the service's next event."""
        first = self._first
        if first is not None:
            self._first = None
            if self._plugin_hook is not None:
                await self._plugin_hook.emit(first)
            return first
        source = self._source
        if source is None or self._closed:
            self._finished = True
            raise StopAsyncIteration
        try:
            with _service_errors():
                if self._plugin_hook is not None:
                    event = await self._plugin_hook.next_event(lambda: anext(source))
                else:
                    event = await anext(source)
        except StopAsyncIteration:
            self._finished = True
            raise
        except BaseException as exc:
            self._failure = exc
            raise
        if self._plugin_hook is not None:
            await self._plugin_hook.emit(event)
        return event

    async def aclose(self) -> None:
        """Close the service generator, then exit the span with the stream's failure, if any."""
        if self._closed:
            return
        self._closed = True
        failure = self._failure
        if failure is None and not self._finished:
            failure = GeneratorExit()
        try:
            if self._source is not None:
                await self._source.aclose()
        finally:
            try:
                if self._plugin_hook is not None:
                    await self._plugin_hook.finish(self._failure)
            finally:
                self._context.run(
                    self._span.__exit__,
                    type(failure) if failure is not None else None,
                    failure,
                    failure.__traceback__ if failure is not None else None,
                )


class A2ARequestHandler(RequestHandler):
    """Map all A2A operations to the caller-scoped Vertebra task service.

    The model operations (`send`, `open_send_stream`, `task`, ...) are transport-neutral and run
    the version, extension, tenant, capability, and input-mode checks, the RPC span, and the
    service error mapping. The protobuf `on_*` methods validate, convert, and call them.
    """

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
        self._required_extensions = frozenset(ext.uri for ext in self._capabilities.extensions if ext.required)
        self._advertised_extensions: frozenset[str] = frozenset(
            ext.uri for ext in self._capabilities.extensions if ext.uri
        )
        self._plugins: Any | None = None
        self._server_request_cls: Any = None
        self._server_response_cls: Any = None
        if self.options.enable_otel_plugin:
            otel_mod = ensure_module(
                "a2a.plugins.otel",
                package="a2a-sdk",
                install_package="a2a-sdk[signing]>=1.4.1",
            )
            manager_mod = ensure_module(
                "a2a.plugins.manager",
                package="a2a-sdk",
                install_package="a2a-sdk[signing]>=1.4.1",
            )
            types_mod = ensure_module(
                "a2a.plugins.types",
                package="a2a-sdk",
                install_package="a2a-sdk[signing]>=1.4.1",
            )
            plugin = otel_mod.OpenTelemetryPlugin(tracer_provider=self.options.otel_tracer_provider)
            self._server_request_cls = types_mod.ServerRequest
            self._server_response_cls = types_mod.ServerResponse
            self._plugins = manager_mod.sequential(plugin)
        template = self.options.card_template
        local_card = service.config.agent_card
        input_modes: Sequence[str] = tuple(template.default_input_modes) if template is not None else ()
        if not input_modes and local_card is not None:
            input_modes = local_card.default_input_modes
        self._input_modes = frozenset(self._media_type(mode) for mode in _media_types(input_modes))
        service.push_dispatcher.event_serializer = serialize_push_event

    @property
    def advertised_extensions(self) -> frozenset[str]:
        """Extension URIs advertised by this handler's effective capabilities."""
        return self._advertised_extensions

    @property
    def plugins(self) -> Any | None:
        """Instance-scoped plugin manager when ``enable_otel_plugin`` is enabled, else ``None``."""
        return self._plugins

    def activated_extensions(self, requested: frozenset[str]) -> tuple[str, ...]:
        """Return sorted extension URIs both requested by the caller and advertised by this handler."""
        if not requested or not self._advertised_extensions:
            return ()
        return tuple(sorted(requested & self._advertised_extensions))

    def card(self, headers: Mapping[str, str], *, extended: models.AgentCard | None = None) -> proto.AgentCard | None:
        """Return the official public or authorized extended card for configured interfaces."""
        interfaces = self._resolve_interfaces(headers) if self._resolve_interfaces is not None else ()
        return build_agent_card(self.service, self.options, interfaces=interfaces, headers=headers, extended=extended)

    async def send(
        self,
        call: A2ACall,
        message: models.Message,
        options: models.A2ASendOptions,
        *,
        field_tenant: str = "",
    ) -> models.Task | models.Message:
        """Start or continue a task, or return a standalone reply, for the authorized caller."""

        async def run() -> models.Task | models.Message:
            caller, tenant = await self._authorize(call, field_tenant)
            self._accept(message, options)
            with _service_errors():
                reply = await self.service.respond_direct(message, caller, tenant=tenant, options=options)
                if reply is not None:
                    return reply
                return await self.service.send_message(message, caller, tenant=tenant, options=options)

        with self._observe_rpc("SendMessage", call):
            return await self._run_with_plugins(
                "send_message",
                call,
                field_tenant,
                lambda: proto.SendMessageRequest(message=message_to_wire(message), tenant=call.tenant or field_tenant),
                event_or_message_to_wire,
                run,
            )

    async def open_send_stream(
        self,
        call: A2ACall,
        message: models.Message,
        options: models.A2ASendOptions,
        *,
        field_tenant: str = "",
    ) -> A2AEventStream:
        """Send a message and return its stream; the first event is ready without suspending."""

        async def setup() -> tuple[models.Message | models.A2ATaskEvent, AsyncGenerator[models.A2ATaskEvent] | None]:
            caller, tenant = await self._authorize(call, field_tenant)
            self._require_streaming()
            self._accept(message, options)
            with _service_errors():
                reply = await self.service.respond_direct(message, caller, tenant=tenant, options=options)
                if reply is not None:
                    return reply, None
                return await self._first_event(
                    self.service.send_streaming_message(message, caller, tenant=tenant, options=options)
                )

        return await self._open_stream(
            "SendStreamingMessage",
            call,
            setup,
            plugin_method="send_message_streaming",
            field_tenant=field_tenant,
            build_payload=lambda: proto.SendMessageRequest(
                message=message_to_wire(message), tenant=call.tenant or field_tenant
            ),
        )

    async def open_task_stream(self, call: A2ACall, task_id: str, *, field_tenant: str = "") -> A2AEventStream:
        """Subscribe to a caller-owned task; the first event is its snapshot."""

        async def setup() -> tuple[models.Message | models.A2ATaskEvent, AsyncGenerator[models.A2ATaskEvent] | None]:
            caller, tenant = await self._authorize(call, field_tenant)
            self._require_streaming()
            with _service_errors():
                return await self._first_event(self.service.subscribe_to_task(task_id, caller, tenant=tenant))

        return await self._open_stream(
            "SubscribeToTask",
            call,
            setup,
            plugin_method="subscribe",
            field_tenant=field_tenant,
            build_payload=lambda: proto.SubscribeToTaskRequest(id=task_id, tenant=call.tenant or field_tenant),
        )

    async def task(
        self, call: A2ACall, task_id: str, *, history_length: int | None = None, field_tenant: str = ""
    ) -> models.Task:
        """Fetch a caller-owned task with the requested history."""

        async def run() -> models.Task:
            caller, tenant = await self._authorize(call, field_tenant)
            with _service_errors():
                return self.service.get_task(task_id, caller, tenant=tenant, history_length=history_length)

        with self._observe_rpc("GetTask", call):
            return await self._run_with_plugins(
                "get_task",
                call,
                field_tenant,
                lambda: proto.GetTaskRequest(id=task_id, tenant=call.tenant or field_tenant),
                _task_to_wire,
                run,
            )

    async def tasks(
        self,
        call: A2ACall,
        *,
        context_id: str | None,
        status: models.TaskState | None,
        page_size: int,
        page_token: str | None,
        history_length: int | None,
        include_artifacts: bool,
        status_timestamp_after: str | None,
        field_tenant: str = "",
    ) -> models.A2ATaskPage:
        """List the caller's tasks newest first and return a server-issued page."""

        async def run() -> models.A2ATaskPage:
            caller, tenant = await self._authorize(call, field_tenant)
            with _service_errors():
                return self.service.list_tasks(
                    caller,
                    tenant=tenant,
                    context_id=context_id,
                    status=status,
                    page_size=page_size,
                    page_token=page_token,
                    history_length=history_length,
                    include_artifacts=include_artifacts,
                    status_timestamp_after=status_timestamp_after,
                )

        with self._observe_rpc("ListTasks", call):
            return await self._run_with_plugins(
                "list_tasks",
                call,
                field_tenant,
                lambda: proto.ListTasksRequest(tenant=call.tenant or field_tenant),
                None,
                run,
            )

    async def cancel(self, call: A2ACall, task_id: str, *, field_tenant: str = "") -> models.Task:
        """Cancel a caller-owned task and return its persisted terminal state."""

        async def run() -> models.Task:
            caller, tenant = await self._authorize(call, field_tenant)
            with _service_errors():
                return await self.service.cancel_task(task_id, caller, tenant=tenant)

        with self._observe_rpc("CancelTask", call):
            return await self._run_with_plugins(
                "cancel_task",
                call,
                field_tenant,
                lambda: proto.CancelTaskRequest(id=task_id, tenant=call.tenant or field_tenant),
                _task_to_wire,
                run,
            )

    async def create_push_config(
        self,
        call: A2ACall,
        task_id: str,
        config: models.PushNotificationConfig,
        *,
        config_id: str | None = None,
        field_tenant: str = "",
    ) -> models.TaskPushNotificationConfig:
        """Register webhook delivery for a caller-owned task."""

        async def run() -> models.TaskPushNotificationConfig:
            caller, tenant = await self._authorize(call, field_tenant)
            self._require_push()
            with _service_errors():
                return await self.service.create_push_notification_config(
                    task_id, config, caller, tenant=tenant, config_id=config_id
                )

        with self._observe_rpc("CreateTaskPushNotificationConfig", call):
            return await self._run_with_plugins(
                "create_task_push_notification_config",
                call,
                field_tenant,
                lambda: proto.TaskPushNotificationConfig(
                    task_id=task_id, id=config_id or config.id or "", tenant=call.tenant or field_tenant
                ),
                lambda result: push_to_wire(result, call.tenant or field_tenant),
                run,
            )

    async def push_config(
        self, call: A2ACall, task_id: str, config_id: str, *, field_tenant: str = ""
    ) -> models.TaskPushNotificationConfig:
        """Return one webhook configuration of a caller-owned task without its credentials."""

        async def run() -> models.TaskPushNotificationConfig:
            caller, tenant = await self._authorize(call, field_tenant)
            self._require_push()
            with _service_errors():
                return self.service.get_push_notification_config(task_id, config_id, caller, tenant=tenant)

        with self._observe_rpc("GetTaskPushNotificationConfig", call):
            return await self._run_with_plugins(
                "get_task_push_notification_config",
                call,
                field_tenant,
                lambda: proto.GetTaskPushNotificationConfigRequest(
                    task_id=task_id, id=config_id, tenant=call.tenant or field_tenant
                ),
                lambda result: push_to_wire(result, call.tenant or field_tenant),
                run,
            )

    async def push_configs(
        self, call: A2ACall, task_id: str, *, page_size: int, page_token: str | None, field_tenant: str = ""
    ) -> models.A2APushConfigPage:
        """Page the webhook configurations of a caller-owned task."""

        async def run() -> models.A2APushConfigPage:
            caller, tenant = await self._authorize(call, field_tenant)
            self._require_push()
            with _service_errors():
                return self.service.list_push_notification_configs(
                    task_id, caller, tenant=tenant, page_size=page_size, page_token=page_token
                )

        with self._observe_rpc("ListTaskPushNotificationConfigs", call):
            return await self._run_with_plugins(
                "list_task_push_notification_configs",
                call,
                field_tenant,
                lambda: proto.ListTaskPushNotificationConfigsRequest(
                    task_id=task_id, tenant=call.tenant or field_tenant
                ),
                None,
                run,
            )

    async def delete_push_config(self, call: A2ACall, task_id: str, config_id: str, *, field_tenant: str = "") -> None:
        """Remove a webhook configuration from a caller-owned task."""

        async def run() -> None:
            caller, tenant = await self._authorize(call, field_tenant)
            self._require_push()
            with _service_errors():
                self.service.delete_push_notification_config(task_id, config_id, caller, tenant=tenant)

        with self._observe_rpc("DeleteTaskPushNotificationConfig", call):
            await self._run_with_plugins(
                "delete_task_push_notification_config",
                call,
                field_tenant,
                lambda: proto.DeleteTaskPushNotificationConfigRequest(
                    task_id=task_id, id=config_id, tenant=call.tenant or field_tenant
                ),
                None,
                run,
            )

    async def extended_card(self, call: A2ACall, *, field_tenant: str = "") -> proto.AgentCard:
        """Return the signed extended card after the service authorizes the caller."""

        async def run() -> proto.AgentCard:
            caller, _ = await self._authorize(call, field_tenant)
            if not self._capabilities.extended_agent_card:
                raise errors.UnsupportedOperationError("An extended A2A Agent Card is unavailable")
            with _service_errors():
                local = self.service.get_extended_agent_card(caller, headers=call.headers)
            result = self.card(call.headers, extended=local)
            if result is None:
                raise errors.ExtendedAgentCardNotConfiguredError
            return result

        with self._observe_rpc("GetExtendedAgentCard", call):
            return await self._run_with_plugins(
                "get_extended_agent_card",
                call,
                field_tenant,
                lambda: proto.GetExtendedAgentCardRequest(tenant=call.tenant or field_tenant),
                lambda result: result,
                run,
            )

    async def on_message_send(
        self, params: proto.SendMessageRequest, context: ServerCallContext
    ) -> proto.Task | proto.Message:
        """Start or continue a task using the caller's authorization."""
        validate_proto_required_fields(params)
        message, options = self._message_from_wire(params.message), self._send_options(params)
        result = await self.send(self._call_from_server_context(context), message, options, field_tenant=params.tenant)
        if isinstance(result, models.Message):
            return message_to_wire(result)
        return _task_to_wire(result)

    async def on_message_send_stream(
        self,
        params: proto.SendMessageRequest,
        context: ServerCallContext,
    ) -> AsyncGenerator[WireEvent]:
        """Send a message and stream official snapshots and updates."""
        validate_proto_required_fields(params)
        message, options = self._message_from_wire(params.message), self._send_options(params)
        stream = await self.open_send_stream(
            self._call_from_server_context(context), message, options, field_tenant=params.tenant
        )
        try:
            async for event in stream:
                yield event_or_message_to_wire(event)
        finally:
            await stream.aclose()

    async def on_get_task(self, params: proto.GetTaskRequest, context: ServerCallContext) -> proto.Task:
        """Fetch a task and its requested history."""
        validate_proto_required_fields(params)
        task = await self.task(
            self._call_from_server_context(context),
            params.id,
            history_length=params.history_length if params.HasField("history_length") else None,
            field_tenant=params.tenant,
        )
        return _task_to_wire(task)

    async def on_list_tasks(
        self, params: proto.ListTasksRequest, context: ServerCallContext
    ) -> proto.ListTasksResponse:
        """Filter tasks within the caller's scope and return a server-issued page."""
        validate_proto_required_fields(params)
        status = _STATE_NAMES.get(params.status)
        if status is None and params.status != proto.TASK_STATE_UNSPECIFIED:
            raise errors.InvalidParamsError("Unknown A2A task status")
        page = await self.tasks(
            self._call_from_server_context(context),
            context_id=params.context_id or None,
            status=status,
            page_size=params.page_size if params.HasField("page_size") else 50,
            page_token=params.page_token or None,
            history_length=params.history_length if params.HasField("history_length") else None,
            include_artifacts=params.include_artifacts,
            status_timestamp_after=params.status_timestamp_after.ToJsonString()
            if params.HasField("status_timestamp_after")
            else None,
            field_tenant=params.tenant,
        )
        return proto.ListTasksResponse(
            tasks=[_task_to_wire(task) for task in page.tasks],
            page_size=page.page_size,
            next_page_token=page.next_page_token or "",
            total_size=page.total_size,
        )

    async def on_cancel_task(self, params: proto.CancelTaskRequest, context: ServerCallContext) -> proto.Task:
        """Cancel a caller-owned task and return its persisted terminal state."""
        validate_proto_required_fields(params)
        task = await self.cancel(self._call_from_server_context(context), params.id, field_tenant=params.tenant)
        return _task_to_wire(task)

    async def on_subscribe_to_task(
        self,
        params: proto.SubscribeToTaskRequest,
        context: ServerCallContext,
    ) -> AsyncGenerator[WireEvent]:
        """Subscribe to a caller-owned task's remaining events."""
        validate_proto_required_fields(params)
        stream = await self.open_task_stream(
            self._call_from_server_context(context), params.id, field_tenant=params.tenant
        )
        try:
            async for event in stream:
                yield event_or_message_to_wire(event)
        finally:
            await stream.aclose()

    async def on_create_task_push_notification_config(
        self,
        params: proto.TaskPushNotificationConfig,
        context: ServerCallContext,
    ) -> proto.TaskPushNotificationConfig:
        """Set up webhook delivery for a caller-owned task."""
        validate_proto_required_fields(params)
        call = self._call_from_server_context(context)
        config = await self.create_push_config(
            call, params.task_id, self._push_from_wire(params), config_id=params.id or None, field_tenant=params.tenant
        )
        return push_to_wire(config, call.tenant or params.tenant)

    async def on_get_task_push_notification_config(
        self,
        params: proto.GetTaskPushNotificationConfigRequest,
        context: ServerCallContext,
    ) -> proto.TaskPushNotificationConfig:
        """Get a caller-owned task's webhook configuration."""
        validate_proto_required_fields(params)
        call = self._call_from_server_context(context)
        config = await self.push_config(call, params.task_id, params.id, field_tenant=params.tenant)
        return push_to_wire(config, call.tenant or params.tenant)

    async def on_list_task_push_notification_configs(
        self,
        params: proto.ListTaskPushNotificationConfigsRequest,
        context: ServerCallContext,
    ) -> proto.ListTaskPushNotificationConfigsResponse:
        """List the available webhook configurations for the task."""
        validate_proto_required_fields(params)
        call = self._call_from_server_context(context)
        page = await self.push_configs(
            call,
            params.task_id,
            page_size=params.page_size or 50,
            page_token=params.page_token or None,
            field_tenant=params.tenant,
        )
        tenant = call.tenant or params.tenant
        return proto.ListTaskPushNotificationConfigsResponse(
            configs=[push_to_wire(config, tenant) for config in page.configs],
            next_page_token=page.next_page_token or "",
        )

    async def on_delete_task_push_notification_config(
        self,
        params: proto.DeleteTaskPushNotificationConfigRequest,
        context: ServerCallContext,
    ) -> None:
        """Remove an existing webhook configuration."""
        validate_proto_required_fields(params)
        await self.delete_push_config(
            self._call_from_server_context(context), params.task_id, params.id, field_tenant=params.tenant
        )

    async def on_get_extended_agent_card(
        self,
        params: proto.GetExtendedAgentCardRequest,
        context: ServerCallContext,
    ) -> proto.AgentCard:
        """Return a signed extended card only after the service authorizes the caller."""
        validate_proto_required_fields(params)
        return await self.extended_card(self._call_from_server_context(context), field_tenant=params.tenant)

    def _observe_rpc(self, operation: str, call: A2ACall) -> AbstractContextManager["TraceContext"]:
        return self.service.telemetry.span_rpc("a2a", operation, headers=call.headers)

    def _server_request(
        self,
        method: str,
        payload: Any,
        call: A2ACall,
        field_tenant: str,
    ) -> tuple[Any, ServerCallContext]:
        otel_headers = {key.lower(): value for key, value in call.headers.items()}
        otel_headers.setdefault("a2a-version", call.protocol_version)
        server_ctx = ServerCallContext(
            state={"headers": otel_headers},
            tenant=call.tenant or field_tenant,
            requested_extensions=set(call.requested_extensions),
        )
        request = self._server_request_cls(method, payload, server_ctx, self.card(call.headers))
        return request, server_ctx

    async def _run_with_plugins[T](
        self,
        plugin_method: str,
        call: A2ACall,
        field_tenant: str,
        build_payload: Callable[[], Any] | None,
        to_wire: Callable[[T], Any] | None,
        operation: Callable[[], Awaitable[T]],
    ) -> T:
        plugins = self._plugins
        if plugins is None or not plugins.has_server_hooks:
            return await operation()
        payload = build_payload() if build_payload is not None else None
        request, server_ctx = self._server_request(plugin_method, payload, call, field_tenant)
        await plugins.before_handler_run(request)
        try:
            result = cast("T", await plugins.wrap_server_call(request, operation))
            wire_payload = to_wire(result) if to_wire is not None else None
        except BaseException as exc:
            await plugins.after_handler_run(
                self._server_response_cls(plugin_method, None, server_ctx, error=exc, is_final=True)
            )
            raise
        await plugins.after_handler_run(
            self._server_response_cls(plugin_method, wire_payload, server_ctx, is_final=True)
        )
        return result

    async def _authorize(self, call: A2ACall, field_tenant: str) -> tuple[AgentContext | None, str]:
        """Check version, extensions, and tenant; return the caller context, or None for an anonymous call."""
        self._validate_a2a_version_headers(call.headers, expected_version=call.protocol_version)
        missing = self._required_extensions - call.requested_extensions if self._required_extensions else None
        if missing:
            raise errors.ExtensionSupportRequiredError(data={"requiredExtensions": sorted(missing)})
        caller = call.context
        if caller is None and call.load_context is not None:
            caller = await call.load_context()
        if call.tenant and field_tenant and call.tenant != field_tenant:
            raise errors.InvalidParamsError("Conflicting tenant selectors")
        tenant = call.tenant or field_tenant
        identity = caller.identity if caller is not None else _ANONYMOUS
        if tenant and (not identity.is_authenticated or tenant != identity.tenant_id):
            authorizer = self.options.authorize_tenant
            if authorizer is None or caller is None or not identity.is_authenticated:
                raise errors.InvalidParamsError("Tenant is unavailable to this caller")
            if not await maybe_await(authorizer(caller, tenant)):
                raise errors.InvalidParamsError("Tenant is unavailable to this caller")
        return caller, tenant

    @staticmethod
    def _media_type(value: str) -> str:
        return value.partition(";")[0].strip().lower()

    def _require_push(self) -> None:
        if not self._capabilities.push_notifications:
            raise errors.PushNotificationNotSupportedError

    def _require_streaming(self) -> None:
        if not self._capabilities.streaming:
            raise errors.UnsupportedOperationError("A2A streaming is disabled")

    def _accept(self, message: models.Message, options: models.A2ASendOptions) -> None:
        if message.role != "user" or not message.parts:
            raise errors.InvalidParamsError("A2A send requires a user message with at least one part")
        if self._input_modes:
            for part in message.parts:
                kind = self._media_type(part.media_type or "")
                general = kind.partition("/")[0] + "/*"
                if kind and not self._input_modes.intersection((kind, general, "*/*")):
                    raise errors.ContentTypeNotSupportedError
        if options.push_notification_config is not None:
            self._require_push()

    async def _open_stream(
        self,
        operation: str,
        call: A2ACall,
        setup: "_StreamSetup",
        *,
        plugin_method: str,
        field_tenant: str,
        build_payload: Callable[[], Any] | None,
    ) -> A2AEventStream:
        context = contextvars.copy_context()
        span = self._observe_rpc(operation, call)
        plugins = self._plugins
        active_plugins = plugins if plugins is not None and plugins.has_server_hooks else None

        async def enter() -> tuple[
            models.Message | models.A2ATaskEvent,
            AsyncGenerator[models.A2ATaskEvent] | None,
            _StreamPluginHook | None,
        ]:
            span.__enter__()
            try:
                if active_plugins is not None:
                    payload = build_payload() if build_payload is not None else None
                    server_request, server_ctx = self._server_request(plugin_method, payload, call, field_tenant)
                    await active_plugins.before_handler_run(server_request)
                    try:
                        first, source = await active_plugins.wrap_server_call(server_request, setup)
                    except BaseException as exc:
                        await active_plugins.after_handler_run(
                            self._server_response_cls(plugin_method, None, server_ctx, error=exc, is_final=True)
                        )
                        raise
                    hook: _StreamPluginHook | None = _StreamPluginHook(
                        active_plugins, plugin_method, server_request, server_ctx, self._server_response_cls
                    )
                else:
                    first, source = await setup()
                    hook = None
            except BaseException as exc:
                span.__exit__(type(exc), exc, exc.__traceback__)
                raise
            else:
                return first, source, hook

        first, source, plugin_hook = await asyncio.get_running_loop().create_task(enter(), context=context)
        return A2AEventStream(context, span, first, source, plugin_hook=plugin_hook)

    @staticmethod
    async def _first_event(
        source: AsyncGenerator[models.A2ATaskEvent],
    ) -> tuple[models.A2ATaskEvent, AsyncGenerator[models.A2ATaskEvent]]:
        try:
            return await anext(source), source
        except BaseException:
            await source.aclose()
            raise

    @staticmethod
    def _validate_a2a_version_headers(
        headers: Mapping[str, str],
        *,
        expected_version: Literal["1.0", "0.3"] = "1.0",
    ) -> None:
        """Validate every ``A2A-Version`` header token and truncate reflected unsupported values."""
        resolved = parse_a2a_version_header(headers, allowed=(expected_version,))
        if resolved is None and expected_version != "0.3":
            raise errors.VersionNotSupportedError(
                f"Unsupported A2A version '0.3'; this interface supports A2A version {expected_version}"
            )

    @staticmethod
    def _struct(value: Struct, present: bool) -> dict[str, Any] | None:
        return MessageToDict(value) if present else None

    @staticmethod
    def _part_from_wire(part: proto.Part) -> models.Part:
        metadata = A2ARequestHandler._struct(part.metadata, part.HasField("metadata"))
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

    @staticmethod
    def _message_from_wire(message: proto.Message) -> models.Message:
        if message.role != proto.ROLE_USER or not message.parts:
            raise errors.InvalidParamsError("A2A send requires a user message with at least one part")
        return models.Message(
            message_id=message.message_id,
            role="user",
            parts=tuple(A2ARequestHandler._part_from_wire(part) for part in message.parts),
            task_id=message.task_id or None,
            context_id=message.context_id or None,
            metadata=A2ARequestHandler._struct(message.metadata, message.HasField("metadata")),
            extensions=tuple(message.extensions),
            reference_task_ids=tuple(message.reference_task_ids),
        )

    @staticmethod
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

    @staticmethod
    def _send_options(request: proto.SendMessageRequest) -> models.A2ASendOptions:
        config = request.configuration
        return models.A2ASendOptions(
            return_immediately=config.return_immediately,
            history_length=config.history_length if config.HasField("history_length") else None,
            accepted_output_modes=tuple(config.accepted_output_modes),
            push_notification_config=(
                A2ARequestHandler._push_from_wire(config.task_push_notification_config)
                if config.HasField("task_push_notification_config")
                else None
            ),
            metadata=A2ARequestHandler._struct(request.metadata, request.HasField("metadata")),
        )

    @staticmethod
    def _call_from_server_context(context: ServerCallContext) -> A2ACall:
        state = context.state
        identity = state.get(AGENT_CONTEXT)
        raw_ver = state.get(PROTOCOL_VERSION, "1.0")
        protocol_version: Literal["1.0", "0.3"] = "0.3" if raw_ver == "0.3" else "1.0"
        return A2ACall(
            headers=state.get("headers", {}),
            transport=str(state.get(TRANSPORT, "")),
            context=identity if isinstance(identity, AgentContext) else None,
            load_context=state.get(AGENT_CONTEXT_LOADER),
            tenant=context.tenant or "",
            requested_extensions=frozenset(context.requested_extensions),
            protocol_version=protocol_version,
        )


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
    try:
        return wire.encode_stream_event(event), "application/a2a+json"
    except wire.WireShapeError:
        return encode_json_bytes(MessageToDict(to_stream_response(event_to_wire(event)))), "application/a2a+json"


def message_to_wire(message: models.Message) -> proto.Message:
    """Convert a Vertebra A2A message into its protobuf wire representation."""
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


def event_to_wire(event: TaskEvent) -> WireEvent:
    """Convert a Vertebra A2A task or task update event into its protobuf wire form."""
    if isinstance(event, models.Task):
        return _task_to_wire(event)
    context_id = event.context_id or ""
    result: WireEvent
    if isinstance(event, models.TaskStatusUpdateEvent):
        result = proto.TaskStatusUpdateEvent(
            task_id=event.task_id,
            context_id=context_id,
            status=_status_to_wire(event.status),
        )
    else:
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


def push_to_wire(config: models.TaskPushNotificationConfig, tenant: str) -> proto.TaskPushNotificationConfig:
    """Convert a Vertebra push notification config into its protobuf wire representation."""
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


def parse_a2a_version_header(
    headers: Mapping[str, str],
    *,
    allowed: tuple[Literal["1.0", "0.3"], ...] = ("1.0",),
) -> Literal["1.0", "0.3"] | None:
    """Validate and classify the ``A2A-Version`` header across allowed protocol versions.

    Returns ``None`` when the header is absent or blank so callers apply their own default.
    """
    support_msg = (
        f"this interface supports A2A version {allowed[0]}"
        if len(allowed) == 1
        else f"supported A2A versions are {' and '.join(allowed)}"
    )
    if isinstance(headers, LoweredHeaders) and "a2a-version" in headers.duplicates:
        snippet = headers.get("a2a-version", "")[:_MAX_REFLECTED_VERSION_LENGTH]
        raise errors.VersionNotSupportedError(
            f"Unsupported or duplicate A2A-Version header ({snippet!r}); {support_msg}"
        )
    matching = [value for key, value in headers.items() if key.lower() == "a2a-version"]
    if len(matching) > 1:
        snippet = str(matching[0])[:_MAX_REFLECTED_VERSION_LENGTH]
        raise errors.VersionNotSupportedError(
            f"Unsupported or duplicate A2A-Version header ({snippet!r}); {support_msg}"
        )
    raw = matching[0] if matching else ""
    if not raw.strip():
        return None
    if len(allowed) == 1:
        version = allowed[0]
        if raw in (_ACCEPTED_V03_VERSIONS if version == "0.3" else _ACCEPTED_VERSIONS):
            return version
    elif raw in _ACCEPTED_VERSIONS:
        return "1.0"
    elif raw in _ACCEPTED_V03_VERSIONS:
        return "0.3"
    tokens = [part.strip() for part in raw.split(",")]
    if tokens:
        for version in allowed:
            pattern = _V03_VERSION if version == "0.3" else _VERSION
            if all(token and pattern.fullmatch(token) is not None for token in tokens):
                return version
    patterns = tuple(_V03_VERSION if version == "0.3" else _VERSION for version in allowed)
    bad = next(
        (token for token in tokens if not token or all(pattern.fullmatch(token) is None for pattern in patterns)),
        raw,
    )
    snippet = bad[:_MAX_REFLECTED_VERSION_LENGTH]
    raise errors.VersionNotSupportedError(f"Unsupported A2A version {snippet!r}; {support_msg}")


def event_or_message_to_wire(event: models.Message | models.A2ATaskEvent) -> WireEvent:
    """Convert a Vertebra A2A message or task event into its protobuf wire form."""
    return message_to_wire(event) if isinstance(event, models.Message) else event_to_wire(event)


_ANONYMOUS = CallerIdentity()
_ACCEPTED_VERSIONS = frozenset(("1.0", "1.0.0", "1.0.1"))
_ACCEPTED_V03_VERSIONS = frozenset(("0.3", "0.3.0"))
_VERSION = re.compile(r"1\.0(?:\.[0-9]+)?")
_V03_VERSION = re.compile(r"0\.3(?:\.[0-9]+)?")
_MAX_REFLECTED_VERSION_LENGTH = 64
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
_V03_MEDIA_TYPES = {"text": "text/plain", "data": "application/json"}
_ERRORS: dict[int, type[errors.A2AError]] = {
    INVALID_PARAMS: errors.InvalidParamsError,
    TASK_NOT_FOUND: errors.TaskNotFoundError,
    TASK_NOT_CANCELABLE: errors.TaskNotCancelableError,
    PUSH_NOTIFICATION_NOT_SUPPORTED: errors.PushNotificationNotSupportedError,
    UNSUPPORTED_OPERATION: errors.UnsupportedOperationError,
    CONTENT_TYPE_NOT_SUPPORTED: errors.ContentTypeNotSupportedError,
    EXTENDED_CARD_NOT_CONFIGURED: errors.ExtendedAgentCardNotConfiguredError,
}

type _StreamSetup = Callable[
    [],
    Awaitable[tuple[models.Message | models.A2ATaskEvent, AsyncGenerator[models.A2ATaskEvent] | None]],
]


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
        result.message.CopyFrom(message_to_wire(status.message))
    if status.timestamp is not None:
        result.timestamp.FromJsonString(status.timestamp)
    return result


def _task_to_wire(task: models.Task) -> proto.Task:
    result = proto.Task(
        id=task.task_id,
        context_id=task.context_id or "",
        status=_status_to_wire(task.status),
        artifacts=[_artifact_to_wire(artifact) for artifact in task.artifacts],
        history=[message_to_wire(message) for message in task.history],
    )
    if task.metadata is not None:
        result.metadata.CopyFrom(ParseDict(task.metadata, Struct()))
    return result


@contextmanager
def _service_errors() -> Generator[None]:
    try:
        yield
    except JSONRPCException as exc:
        error_type = _ERRORS.get(exc.error.code, errors.InternalError)
        message = exc.error.message if exc.error.code != -32000 and error_type is not errors.InternalError else None
        raise error_type(message) from None


def _media_types(modes: Sequence[str]) -> tuple[str, ...]:
    return tuple(_V03_MEDIA_TYPES.get(mode, mode) for mode in modes)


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
