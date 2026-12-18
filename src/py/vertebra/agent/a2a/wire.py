"""A2A 1.0 ProtoJSON structs and converters to and from the service models."""

import base64
import binascii
import math
import re
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

import msgspec
from msgspec import UNSET, UnsetType

from vertebra.agent.a2a import models
from vertebra.agent.a2a.policy import FileUriPolicy
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "ArtifactJson",
    "ArtifactUpdateJson",
    "AuthenticationJson",
    "CancelTaskParams",
    "ExtendedCardParams",
    "GetTaskParams",
    "Int32",
    "ListPushConfigsParams",
    "ListPushConfigsResponseJson",
    "ListTasksParams",
    "ListTasksResponseJson",
    "MessageJson",
    "NonEmpty",
    "PartJson",
    "PushConfigJson",
    "PushConfigSelector",
    "RoleName",
    "RpcEnvelope",
    "SendConfigurationJson",
    "SendMessageParams",
    "SendMessageResponseJson",
    "StateName",
    "StatusUpdateJson",
    "StreamResponseJson",
    "SubscribeToTaskParams",
    "TaskJson",
    "TaskStatusJson",
    "WireShapeError",
    "WireStruct",
    "encode_stream_event",
    "event_to_wire",
    "message_from_wire",
    "message_to_wire",
    "push_config_from_wire",
    "push_config_to_wire",
    "push_page_to_wire",
    "send_options_from_wire",
    "state_from_wire",
    "task_page_to_wire",
    "task_to_wire",
    "wire_timestamp",
)


class WireShapeError(ValueError):
    """Value is outside the direct ProtoJSON path; the caller uses the protobuf path."""


type NonEmpty = Annotated[str, msgspec.Meta(min_length=1)]
type Int32 = Annotated[int, msgspec.Meta(ge=-(2**31), le=2**31 - 1)]
type RoleName = Literal["ROLE_USER", "ROLE_AGENT"]
type StateName = Literal[
    "TASK_STATE_SUBMITTED",
    "TASK_STATE_WORKING",
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_INPUT_REQUIRED",
    "TASK_STATE_REJECTED",
    "TASK_STATE_AUTH_REQUIRED",
]
type Metadata = dict[str, Any] | None
type Parts = Annotated[tuple[PartJson, ...], msgspec.Meta(min_length=1)]


class WireStruct(
    msgspec.Struct,
    frozen=True,
    kw_only=True,
    omit_defaults=True,
    rename="camel",
    forbid_unknown_fields=True,
):
    """Base of every ProtoJSON message: camelCase keys, defaults omitted, unknown keys refused."""


class PartJson(WireStruct, frozen=True, kw_only=True):
    """Content part holding exactly one of text, raw bytes, a URL, or structured data."""

    text: str | UnsetType = UNSET
    raw: str | UnsetType = UNSET
    url: str | UnsetType = UNSET
    data: Any = UNSET
    metadata: Metadata = None
    filename: str = ""
    media_type: str = ""


class MessageJson(WireStruct, frozen=True, kw_only=True):
    """Message exchanged between caller and agent."""

    message_id: NonEmpty
    role: RoleName
    parts: Parts
    context_id: str = ""
    task_id: str = ""
    metadata: Metadata = None
    extensions: tuple[str, ...] = ()
    reference_task_ids: tuple[str, ...] = ()


class TaskStatusJson(WireStruct, frozen=True, kw_only=True):
    """Task state with its optional status message and timestamp."""

    state: StateName
    message: MessageJson | None = None
    timestamp: str = ""


class ArtifactJson(WireStruct, frozen=True, kw_only=True):
    """Artifact produced by a task."""

    artifact_id: NonEmpty
    parts: Parts
    name: str = ""
    description: str = ""
    metadata: Metadata = None
    extensions: tuple[str, ...] = ()


class TaskJson(WireStruct, frozen=True, kw_only=True):
    """Task snapshot."""

    id: NonEmpty
    status: TaskStatusJson
    context_id: str = ""
    artifacts: tuple[ArtifactJson, ...] = ()
    history: tuple[MessageJson, ...] = ()
    metadata: Metadata = None


class StatusUpdateJson(WireStruct, frozen=True, kw_only=True):
    """Task status transition event."""

    task_id: NonEmpty
    status: TaskStatusJson
    context_id: str = ""
    metadata: Metadata = None


class ArtifactUpdateJson(WireStruct, frozen=True, kw_only=True):
    """Task artifact event."""

    task_id: NonEmpty
    artifact: ArtifactJson
    context_id: str = ""
    append: bool = False
    last_chunk: bool = False
    metadata: Metadata = None


class StreamResponseJson(WireStruct, frozen=True, kw_only=True):
    """One stream event holding a task, a message, or an update."""

    task: TaskJson | None = None
    message: MessageJson | None = None
    status_update: StatusUpdateJson | None = None
    artifact_update: ArtifactUpdateJson | None = None


class SendMessageResponseJson(WireStruct, frozen=True, kw_only=True):
    """Result of `SendMessage`: a task or a direct message."""

    task: TaskJson | None = None
    message: MessageJson | None = None


class AuthenticationJson(WireStruct, frozen=True, kw_only=True):
    """Authentication a webhook receiver expects."""

    scheme: NonEmpty
    credentials: str = ""


class PushConfigJson(WireStruct, frozen=True, kw_only=True):
    """Task push notification configuration."""

    url: NonEmpty
    tenant: str = ""
    id: str = ""
    task_id: str = ""
    token: str = ""
    authentication: AuthenticationJson | None = None


class SendConfigurationJson(WireStruct, frozen=True, kw_only=True):
    """Options of one `SendMessage` or `SendStreamingMessage` call."""

    accepted_output_modes: tuple[str, ...] = ()
    task_push_notification_config: PushConfigJson | None = None
    history_length: Int32 | None = None
    return_immediately: bool = False


class SendMessageParams(WireStruct, frozen=True, kw_only=True):
    """Params of `SendMessage` and `SendStreamingMessage`."""

    message: MessageJson
    tenant: str = ""
    configuration: SendConfigurationJson | None = None
    metadata: Metadata = None


class GetTaskParams(WireStruct, frozen=True, kw_only=True):
    """Params of `GetTask`."""

    id: NonEmpty
    tenant: str = ""
    history_length: Int32 | None = None


class ListTasksParams(WireStruct, frozen=True, kw_only=True):
    """Params of `ListTasks`.

    `status_timestamp_after` holds the request text. `wire_timestamp` validates it and returns the form
    the service receives.
    """

    tenant: str = ""
    context_id: str = ""
    status: StateName | Literal["TASK_STATE_UNSPECIFIED"] = "TASK_STATE_UNSPECIFIED"
    page_size: Int32 | None = None
    page_token: str = ""
    history_length: Int32 | None = None
    status_timestamp_after: str | None = None
    include_artifacts: bool = False


class CancelTaskParams(WireStruct, frozen=True, kw_only=True):
    """Params of `CancelTask`."""

    id: NonEmpty
    tenant: str = ""
    metadata: Metadata = None

    def __post_init__(self) -> None:
        """Refuse metadata the protobuf path does not represent."""
        _metadata(self.metadata, _REQUEST_DEPTH)


class SubscribeToTaskParams(WireStruct, frozen=True, kw_only=True):
    """Params of `SubscribeToTask`."""

    id: NonEmpty
    tenant: str = ""


class PushConfigSelector(WireStruct, frozen=True, kw_only=True):
    """Params of `GetTaskPushNotificationConfig` and `DeleteTaskPushNotificationConfig`."""

    task_id: NonEmpty
    id: NonEmpty
    tenant: str = ""


class ListPushConfigsParams(WireStruct, frozen=True, kw_only=True):
    """Params of `ListTaskPushNotificationConfigs`."""

    task_id: NonEmpty
    tenant: str = ""
    page_size: Int32 = 0
    page_token: str = ""


class ExtendedCardParams(WireStruct, frozen=True, kw_only=True):
    """Params of `GetExtendedAgentCard`."""

    tenant: str = ""


class ListTasksResponseJson(WireStruct, frozen=True, kw_only=True):
    """Result of `ListTasks`."""

    tasks: tuple[TaskJson, ...] = ()
    next_page_token: str = ""
    page_size: int = 0
    total_size: int = 0


class ListPushConfigsResponseJson(WireStruct, frozen=True, kw_only=True):
    """Result of `ListTaskPushNotificationConfigs`."""

    configs: tuple[PushConfigJson, ...] = ()
    next_page_token: str = ""


class RpcEnvelope(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """JSON-RPC 2.0 request whose params stay undecoded until the method is known."""

    jsonrpc: Literal["2.0"]
    method: str
    id: str | int | None | UnsetType = UNSET
    params: msgspec.Raw = msgspec.Raw(b"{}")


def message_from_wire(value: MessageJson, file_uri_policy: FileUriPolicy | None = None) -> models.Message:
    """Convert a decoded ProtoJSON message into the service model.

    Raises:
        WireShapeError: If a part, its bytes, or metadata is outside the direct form.
    """
    message = models.Message(
        message_id=value.message_id,
        role="user" if value.role == "ROLE_USER" else "agent",
        parts=tuple(_part_from_wire(part) for part in value.parts),
        task_id=value.task_id or None,
        context_id=value.context_id or None,
        metadata=_metadata(value.metadata, _REQUEST_DEPTH),
        extensions=value.extensions,
        reference_task_ids=value.reference_task_ids,
    )
    if file_uri_policy is not None:
        return file_uri_policy.sanitize_message(message)
    return message


def send_options_from_wire(params: SendMessageParams) -> models.A2ASendOptions:
    """Convert send params into the options shared by both message operations.

    Raises:
        WireShapeError: If the request metadata is outside the direct form.
    """
    metadata = _metadata(params.metadata, _REQUEST_DEPTH)
    config = params.configuration
    if config is None:
        return models.A2ASendOptions(metadata=metadata)
    push = config.task_push_notification_config
    return models.A2ASendOptions(
        return_immediately=config.return_immediately,
        history_length=config.history_length,
        accepted_output_modes=config.accepted_output_modes,
        push_notification_config=None if push is None else push_config_from_wire(push),
        metadata=metadata,
    )


def push_config_from_wire(value: PushConfigJson) -> models.PushNotificationConfig:
    """Convert a decoded push configuration into the service model."""
    auth = value.authentication
    return models.PushNotificationConfig(
        id=value.id or None,
        url=value.url,
        token=value.token or None,
        authentication=None
        if auth is None
        else models.PushNotificationAuthenticationInfo(schemes=(auth.scheme,), credentials=auth.credentials or None),
    )


def state_from_wire(value: str) -> models.TaskState | None:
    """Return the service state for a ProtoJSON state name; `TASK_STATE_UNSPECIFIED` gives `None`.

    Raises:
        WireShapeError: If the name is not an A2A 1.0 task state.
    """
    try:
        return _STATES[value]
    except KeyError:
        raise WireShapeError("Unknown A2A task state") from None


def message_to_wire(message: models.Message, file_uri_policy: FileUriPolicy | None = None) -> MessageJson:
    """Convert a service message into its ProtoJSON struct.

    Raises:
        WireShapeError: If the message has no id or parts, or holds a value outside the direct form.
    """
    if file_uri_policy is not None:
        message = file_uri_policy.sanitize_message(message)
    return MessageJson(
        message_id=_required(message.message_id),
        role="ROLE_USER" if message.role == "user" else "ROLE_AGENT",
        parts=_parts_to_wire(message.parts),
        context_id=message.context_id or "",
        task_id=message.task_id or "",
        metadata=_metadata(message.metadata),
        extensions=message.extensions,
        reference_task_ids=message.reference_task_ids,
    )


def task_to_wire(task: models.Task) -> TaskJson:
    """Convert a service task into its ProtoJSON struct; the owner is never emitted.

    Raises:
        WireShapeError: If the task holds a value outside the direct form.
    """
    return TaskJson(
        id=_required(task.task_id),
        status=_status_to_wire(task.status),
        context_id=task.context_id or "",
        artifacts=tuple(_artifact_to_wire(artifact) for artifact in task.artifacts),
        history=tuple(message_to_wire(message) for message in task.history),
        metadata=_metadata(task.metadata),
    )


def event_to_wire(event: models.Message | models.A2ATaskEvent) -> StreamResponseJson:
    """Wrap a message, task snapshot, or task update as one stream response.

    Raises:
        WireShapeError: If the event holds a value outside the direct form.
    """
    if isinstance(event, models.Task):
        return StreamResponseJson(task=task_to_wire(event))
    if isinstance(event, models.Message):
        return StreamResponseJson(message=message_to_wire(event))
    if isinstance(event, models.TaskStatusUpdateEvent):
        return StreamResponseJson(
            status_update=StatusUpdateJson(
                task_id=_required(event.task_id),
                status=_status_to_wire(event.status),
                context_id=event.context_id or "",
                metadata=None if event.metadata is None else _metadata(event.metadata),
            )
        )
    return StreamResponseJson(
        artifact_update=ArtifactUpdateJson(
            task_id=_required(event.task_id),
            artifact=_artifact_to_wire(event.artifact),
            context_id=event.context_id or "",
            append=event.append,
            last_chunk=event.last_chunk,
            metadata=_metadata(event.metadata),
        )
    )


def push_config_to_wire(config: models.TaskPushNotificationConfig, tenant: str) -> PushConfigJson:
    """Convert a stored push configuration into its ProtoJSON struct.

    Raises:
        WireShapeError: If the URL or the first authentication scheme is empty.
    """
    stored = config.config
    auth = stored.authentication
    return PushConfigJson(
        url=_required(stored.url),
        tenant=tenant,
        id=stored.id or "",
        task_id=config.task_id,
        token=stored.token or "",
        authentication=AuthenticationJson(scheme=_required(auth.schemes[0]), credentials=auth.credentials or "")
        if auth is not None and auth.schemes
        else None,
    )


def task_page_to_wire(page: models.A2ATaskPage) -> ListTasksResponseJson:
    """Convert a task page into the `ListTasks` result.

    Raises:
        WireShapeError: If a task holds a value outside the direct form.
    """
    return ListTasksResponseJson(
        tasks=tuple(task_to_wire(task) for task in page.tasks),
        next_page_token=page.next_page_token or "",
        page_size=page.page_size,
        total_size=page.total_size,
    )


def push_page_to_wire(page: models.A2APushConfigPage, tenant: str) -> ListPushConfigsResponseJson:
    """Convert a push configuration page into the `ListTaskPushNotificationConfigs` result.

    Raises:
        WireShapeError: If a configuration holds a value outside the direct form.
    """
    return ListPushConfigsResponseJson(
        configs=tuple(push_config_to_wire(config, tenant) for config in page.configs),
        next_page_token=page.next_page_token or "",
    )


def wire_timestamp(value: str) -> str:
    """Return the ProtoJSON form of an RFC 3339 timestamp: UTC, `Z` suffix, 0, 3, or 6 fractional digits.

    Accepts `YYYY-MM-DDTHH:MM:SS[.f]` followed by `Z` or a `+HH:MM` or `-HH:MM` offset. A `Z` or `+00:00`
    value is re-emitted from its matched fields after `datetime.fromisoformat` checks the calendar fields.

    Raises:
        WireShapeError: If the value has another shape, no offset, an invalid calendar field, more than
            microsecond precision, or leaves years 0001 through 9999 in UTC.
    """
    match = _TIMESTAMP.fullmatch(value)
    if match is None:
        raise WireShapeError("A2A timestamp is outside the direct RFC 3339 form")
    seconds, fraction, offset = match.groups()
    try:
        if offset == "Z" or offset == "+00:00":
            if seconds[8:10] > "28" or seconds[:4] == "0000":
                datetime.fromisoformat(seconds)
        else:
            seconds = datetime.fromisoformat(seconds + offset).astimezone(UTC).isoformat()[:19]
    except (ValueError, OverflowError):
        raise WireShapeError("A2A timestamp is not a valid instant") from None
    if fraction is None:
        return f"{seconds}Z"
    if len(fraction) == 6 and fraction[3:] != "000":
        return f"{seconds}.{fraction}Z"
    significant = len(fraction.rstrip("0"))
    if significant == 0:
        return f"{seconds}Z"
    if significant <= 3:
        return f"{seconds}.{(fraction + '00')[:3]}Z"
    if significant <= 6:
        return f"{seconds}.{(fraction + '00000')[:6]}Z"
    raise WireShapeError("A2A timestamp has more than microsecond precision")


def encode_stream_event(event: models.Message | models.A2ATaskEvent) -> bytes:
    """Encode one stream event as ProtoJSON `StreamResponse` bytes.

    Raises:
        WireShapeError: If the event holds a value outside the direct form.
    """
    return encode_json_bytes(event_to_wire(event))


_REQUEST_DEPTH = 49
_PART_DEPTH = 48
_MAX_JSON_INTEGER = 2**1023
_TIMESTAMP = re.compile(
    r"(\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d)(?:\.(\d{1,9}))?"
    r"(Z|[+-]\d\d:\d\d)",
    re.ASCII,
)
_STATE_NAMES: dict[models.TaskState, StateName] = {
    "submitted": "TASK_STATE_SUBMITTED",
    "working": "TASK_STATE_WORKING",
    "input-required": "TASK_STATE_INPUT_REQUIRED",
    "auth-required": "TASK_STATE_AUTH_REQUIRED",
    "completed": "TASK_STATE_COMPLETED",
    "failed": "TASK_STATE_FAILED",
    "canceled": "TASK_STATE_CANCELED",
    "rejected": "TASK_STATE_REJECTED",
}
_STATES: dict[str, models.TaskState | None] = {
    "TASK_STATE_UNSPECIFIED": None,
    **{name: state for state, name in _STATE_NAMES.items()},
}


def _json_value(value: Any, depth: int = _PART_DEPTH) -> Any:
    """Return a value protobuf `Value` carries, or refuse it.

    Protobuf `ParseDict` spends two of its 100 recursion levels per JSON container. Request and message
    metadata nest 49 containers, part metadata and part data 48. Protobuf also refuses non-finite
    numbers, integers beyond the double range, keys that are not strings, and non-JSON types.

    Args:
        value: Decoded JSON value or model value.
        depth: Containers the value may still nest.

    Raises:
        WireShapeError: If the value holds a form protobuf refuses.
    """
    kind = type(value)
    if value is None or kind is str or kind is bool:
        return value
    if kind is int:
        if -_MAX_JSON_INTEGER < value < _MAX_JSON_INTEGER:
            return value
    elif kind is float:
        if math.isfinite(value):
            return value
    elif depth:
        if kind is dict:
            for key, item in value.items():
                if type(key) is not str:
                    raise WireShapeError("A2A JSON object keys are strings")
                _json_value(item, depth - 1)
            return value
        if kind is list or kind is tuple:
            for item in value:
                _json_value(item, depth - 1)
            return value
    raise WireShapeError("A2A JSON value is outside the direct ProtoJSON form")


def _metadata(value: Metadata, depth: int = _PART_DEPTH) -> Metadata:
    if value is None:
        return None
    if type(value) is not dict:
        raise WireShapeError("A2A metadata is a JSON object")
    _json_value(value, depth)
    return value


def _standard_base64(value: str) -> str:
    try:
        return base64.b64encode(base64.b64decode(value, validate=True)).decode("ascii")
    except (binascii.Error, ValueError):
        raise WireShapeError("A2A raw bytes are standard padded base64") from None


def _part_from_wire(part: PartJson) -> models.Part:
    text, raw, url, data = part.text, part.raw, part.url, part.data
    if (text is not UNSET) + (raw is not UNSET) + (url is not UNSET) + (data is not UNSET) != 1:
        raise WireShapeError("A2A parts hold exactly one of text, raw, url, or data")
    metadata = _metadata(part.metadata)
    filename = part.filename or None
    media_type = part.media_type or None
    if isinstance(text, str):
        return models.TextPart(text=text, metadata=metadata, filename=filename, media_type=media_type)
    if data is not UNSET:
        return models.DataPart(data=_json_value(data), metadata=metadata, filename=filename, media_type=media_type)
    file = models.FileContent(
        data=_standard_base64(raw) if isinstance(raw, str) else None,
        uri=url if isinstance(url, str) else None,
        mime_type=media_type,
        filename=filename,
    )
    return models.FilePart(file=file, metadata=metadata, filename=filename, media_type=media_type)


def _part_to_wire(part: models.Part) -> PartJson:
    metadata = _metadata(part.metadata)
    if isinstance(part, models.TextPart):
        return PartJson(
            text=part.text, metadata=metadata, filename=part.filename or "", media_type=part.media_type or ""
        )
    if isinstance(part, models.DataPart):
        return PartJson(
            data=_json_value(part.data),
            metadata=metadata,
            filename=part.filename or "",
            media_type=part.media_type or "",
        )
    file = part.file
    filename = part.filename or file.filename or ""
    media_type = part.media_type or file.mime_type or ""
    if file.data is not None:
        return PartJson(raw=_standard_base64(file.data), metadata=metadata, filename=filename, media_type=media_type)
    if file.uri is not None:
        return PartJson(url=file.uri, metadata=metadata, filename=filename, media_type=media_type)
    raise WireShapeError("A2A file needs bytes or a URL")


def _parts_to_wire(parts: tuple[models.Part, ...]) -> tuple[PartJson, ...]:
    if not parts:
        raise WireShapeError("A2A messages and artifacts hold at least one part")
    return tuple(_part_to_wire(part) for part in parts)


def _required(value: str) -> str:
    if not value:
        raise WireShapeError("A2A required string is empty")
    return value


def _artifact_to_wire(artifact: models.Artifact) -> ArtifactJson:
    return ArtifactJson(
        artifact_id=_required(artifact.artifact_id),
        parts=_parts_to_wire(artifact.parts),
        name=artifact.name or "",
        description=artifact.description or "",
        metadata=_metadata(artifact.metadata),
        extensions=artifact.extensions,
    )


def _status_to_wire(status: models.TaskStatus) -> TaskStatusJson:
    state = _STATE_NAMES.get(status.state)
    if state is None:
        raise WireShapeError("Unknown A2A task state")
    return TaskStatusJson(
        state=state,
        message=None if status.message is None else message_to_wire(status.message),
        timestamp="" if status.timestamp is None else wire_timestamp(status.timestamp),
    )
