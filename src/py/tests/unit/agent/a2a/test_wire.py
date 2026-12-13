"""Prove the direct A2A 1.0.1 ProtoJSON structs against the protobuf path."""

from pathlib import Path
from typing import Any

import msgspec
import pytest

from vertebra.agent.a2a import models, wire
from vertebra.utils.serializers import decode_json, encode_json_bytes

proto = pytest.importorskip("a2a.types.a2a_pb2")
proto_utils = pytest.importorskip("a2a.utils.proto_utils")
a2a_errors = pytest.importorskip("a2a.utils.errors")
json_format = pytest.importorskip("google.protobuf.json_format")
timestamp_pb2 = pytest.importorskip("google.protobuf.timestamp_pb2")
sdk = pytest.importorskip("vertebra.agent.a2a.sdk")

_FIXTURES: dict[str, dict[str, dict[str, Any]]] = decode_json(
    (Path(__file__).parent / "fixtures" / "a2a_protojson.json").read_bytes()
)
_REQUEST_TYPES: dict[str, tuple[type[msgspec.Struct], str]] = {
    "SendMessage": (wire.SendMessageParams, "SendMessageRequest"),
    "SendStreamingMessage": (wire.SendMessageParams, "SendMessageRequest"),
    "GetTask": (wire.GetTaskParams, "GetTaskRequest"),
    "ListTasks": (wire.ListTasksParams, "ListTasksRequest"),
    "CancelTask": (wire.CancelTaskParams, "CancelTaskRequest"),
    "SubscribeToTask": (wire.SubscribeToTaskParams, "SubscribeToTaskRequest"),
    "CreateTaskPushNotificationConfig": (wire.PushConfigJson, "TaskPushNotificationConfig"),
    "GetTaskPushNotificationConfig": (wire.PushConfigSelector, "GetTaskPushNotificationConfigRequest"),
    "DeleteTaskPushNotificationConfig": (wire.PushConfigSelector, "DeleteTaskPushNotificationConfigRequest"),
    "ListTaskPushNotificationConfigs": (wire.ListPushConfigsParams, "ListTaskPushNotificationConfigsRequest"),
    "GetExtendedAgentCard": (wire.ExtendedCardParams, "GetExtendedAgentCardRequest"),
}
_MODEL_TYPES: dict[str, Any] = {
    "task": models.Task,
    "message": models.Message,
    "status_update": models.TaskStatusUpdateEvent,
    "artifact_update": models.TaskArtifactUpdateEvent,
    "push_config": models.TaskPushNotificationConfig,
}
_DIRECT_REFUSALS = (msgspec.ValidationError, wire.WireShapeError)


def _cases(group: str) -> list[Any]:
    return [pytest.param(case, id=name) for name, case in _FIXTURES[group].items()]


def _direct_request(operation: str, params: dict[str, Any], *, normalized: bool = False) -> tuple[Any, ...]:
    """Decode params into the wire struct and convert them to the values the service receives.

    Args:
        operation: A2A operation name.
        params: Request params as decoded JSON.
        normalized: Whether `params` came out of `MessageToDict`, whose timestamps already have the
            protobuf form.
    """
    request = decode_json(encode_json_bytes(params), type=_REQUEST_TYPES[operation][0])
    match request:
        case wire.SendMessageParams():
            return request.tenant, wire.message_from_wire(request.message), wire.send_options_from_wire(request)
        case wire.GetTaskParams():
            return request.tenant, request.id, request.history_length
        case wire.ListTasksParams():
            after = request.status_timestamp_after
            return (
                request.tenant,
                request.context_id,
                wire.state_from_wire(request.status),
                request.page_size,
                request.page_token,
                request.history_length,
                after if after is None or normalized else wire.wire_timestamp(after),
                request.include_artifacts,
            )
        case wire.CancelTaskParams():
            return request.tenant, request.id, request.metadata
        case wire.SubscribeToTaskParams():
            return request.tenant, request.id
        case wire.PushConfigJson():
            return request.tenant, request.task_id, request.id, wire.push_config_from_wire(request)
        case wire.PushConfigSelector():
            return request.tenant, request.task_id, request.id
        case wire.ListPushConfigsParams():
            return request.tenant, request.task_id, request.page_size, request.page_token
        case wire.ExtendedCardParams():
            return (request.tenant,)
        case _:
            raise AssertionError(f"Missing comparison for {type(request).__name__}")


def _protobuf_request(operation: str, params: dict[str, Any]) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Run params through the protobuf path and return its values with the normalized ProtoJSON."""
    request = json_format.ParseDict(params, getattr(proto, _REQUEST_TYPES[operation][1])(), ignore_unknown_fields=True)
    proto_utils.validate_proto_required_fields(request)

    def optional(field: str) -> Any:
        return getattr(request, field) if request.HasField(field) else None

    values: tuple[Any, ...]
    match operation:
        case "SendMessage" | "SendStreamingMessage":
            values = (
                request.tenant,
                sdk.A2ARequestHandler._message_from_wire(request.message),
                sdk.A2ARequestHandler._send_options(request),
            )
        case "GetTask":
            values = request.tenant, request.id, optional("history_length")
        case "ListTasks":
            values = (
                request.tenant,
                request.context_id,
                sdk._STATE_NAMES.get(request.status),
                optional("page_size"),
                request.page_token,
                optional("history_length"),
                request.status_timestamp_after.ToJsonString() if request.HasField("status_timestamp_after") else None,
                request.include_artifacts,
            )
        case "CancelTask":
            values = (
                request.tenant,
                request.id,
                sdk.A2ARequestHandler._struct(request.metadata, request.HasField("metadata")),
            )
        case "SubscribeToTask":
            values = request.tenant, request.id
        case "CreateTaskPushNotificationConfig":
            values = request.tenant, request.task_id, request.id, sdk.A2ARequestHandler._push_from_wire(request)
        case "GetTaskPushNotificationConfig" | "DeleteTaskPushNotificationConfig":
            values = request.tenant, request.task_id, request.id
        case "ListTaskPushNotificationConfigs":
            values = request.tenant, request.task_id, request.page_size, request.page_token
        case _:
            values = (request.tenant,)
    return values, json_format.MessageToDict(request)


def _direct_response(case: dict[str, Any]) -> msgspec.Struct:
    kind, model = case["type"], case["model"]
    if kind == "task_page":
        return wire.task_page_to_wire(
            models.A2ATaskPage(
                tasks=msgspec.convert(model["tasks"], tuple[models.Task, ...]),
                total_size=model["totalSize"],
                page_size=model["pageSize"],
                next_page_token=model.get("nextPageToken"),
            )
        )
    if kind == "push_page":
        return wire.push_page_to_wire(
            models.A2APushConfigPage(
                configs=msgspec.convert(model["configs"], tuple[models.TaskPushNotificationConfig, ...]),
                next_page_token=model.get("nextPageToken"),
            ),
            case["tenant"],
        )
    value = msgspec.convert(model, _MODEL_TYPES[kind])
    if kind == "push_config":
        return wire.push_config_to_wire(value, case["tenant"])
    return wire.event_to_wire(value)


def _protobuf_response(case: dict[str, Any]) -> Any:
    kind, model = case["type"], case["model"]
    if kind == "task_page":
        return proto.ListTasksResponse(
            tasks=[sdk.event_to_wire(msgspec.convert(task, models.Task)) for task in model["tasks"]],
            page_size=model["pageSize"],
            next_page_token=model.get("nextPageToken") or "",
            total_size=model["totalSize"],
        )
    if kind == "push_page":
        return proto.ListTaskPushNotificationConfigsResponse(
            configs=[
                sdk.push_to_wire(msgspec.convert(config, models.TaskPushNotificationConfig), case["tenant"])
                for config in model["configs"]
            ],
            next_page_token=model.get("nextPageToken") or "",
        )
    value = msgspec.convert(model, _MODEL_TYPES[kind])
    if kind == "push_config":
        return sdk.push_to_wire(value, case["tenant"])
    if kind == "message":
        return proto_utils.to_stream_response(sdk.message_to_wire(value))
    return proto_utils.to_stream_response(sdk.event_to_wire(value))


@pytest.mark.parametrize("case", _cases("requests"))
def test_direct_decode_equals_protobuf_decode(case: dict[str, Any]) -> None:
    """Canonical params give the service the same values on both paths."""
    expected, _ = _protobuf_request(case["operation"], case["params"])

    assert _direct_request(case["operation"], case["params"]) == expected


def test_request_fixtures_cover_every_operation() -> None:
    """Each of the eleven A2A operations has a canonical request case."""
    assert {case["operation"] for case in _FIXTURES["requests"].values()} == set(_REQUEST_TYPES)


@pytest.mark.parametrize("case", _cases("responses"))
def test_direct_encode_equals_protobuf_encode_and_golden(case: dict[str, Any]) -> None:
    """Model values encode to the protobuf JSON and to the stored golden JSON."""
    struct = _direct_response(case)
    direct = encode_json_bytes(struct)
    protobuf = decode_json(encode_json_bytes(json_format.MessageToDict(_protobuf_response(case))))

    assert decode_json(direct) == protobuf == case["protojson"]
    assert decode_json(direct, type=type(struct)) == struct
    if isinstance(struct, wire.StreamResponseJson):
        event = msgspec.convert(case["model"], _MODEL_TYPES[case["type"]])
        assert wire.encode_stream_event(event) == direct
        if struct.task is not None:
            assert decode_json(encode_json_bytes(wire.task_to_wire(event))) == case["protojson"]["task"]
        if struct.message is not None:
            assert decode_json(encode_json_bytes(wire.message_to_wire(event))) == case["protojson"]["message"]
        if struct.task is not None or struct.message is not None:
            reply = wire.SendMessageResponseJson(task=struct.task, message=struct.message)
            wrapped = json_format.ParseDict(case["protojson"], proto.SendMessageResponse())
            assert decode_json(encode_json_bytes(reply)) == json_format.MessageToDict(wrapped)


def test_response_fixtures_cover_every_task_state() -> None:
    """Each service task state has a golden task."""
    states = {case["model"]["status"]["state"] for case in _FIXTURES["responses"].values() if case["type"] == "task"}

    assert states == set(sdk._STATES)


@pytest.mark.parametrize("case", _cases("timestamps"))
def test_wire_timestamp_matches_protobuf_or_refuses(case: dict[str, Any]) -> None:
    """A returned timestamp is the protobuf form; every other input is refused."""
    oracle = timestamp_pb2.Timestamp()
    try:
        oracle.FromJsonString(case["value"])
        expected = oracle.ToJsonString()
    except ValueError:
        expected = None

    if case["direct"]:
        assert wire.wire_timestamp(case["value"]) == expected
    else:
        with pytest.raises(wire.WireShapeError):
            wire.wire_timestamp(case["value"])


@pytest.mark.parametrize("case", _cases("non_canonical"))
def test_non_canonical_protojson_is_refused_by_the_direct_path(case: dict[str, Any]) -> None:
    """Input protobuf accepts in a form the direct path does not map exactly raises instead of diverging."""
    _protobuf_request(case["operation"], case["params"])

    with pytest.raises(_DIRECT_REFUSALS):
        _direct_request(case["operation"], case["params"])


@pytest.mark.parametrize("case", _cases("rejected"))
def test_inputs_protobuf_rejects_are_refused_by_the_direct_path(case: dict[str, Any]) -> None:
    """The direct path accepts nothing the protobuf path rejects."""
    with pytest.raises((json_format.ParseError, a2a_errors.InvalidParamsError)):
        _protobuf_request(case["operation"], case["params"])

    with pytest.raises(_DIRECT_REFUSALS):
        _direct_request(case["operation"], case["params"])


@pytest.mark.parametrize("case", _cases("non_canonical"))
def test_protobuf_normalized_input_converts_to_the_same_result(case: dict[str, Any]) -> None:
    """Refused input, once normalized by protobuf, decodes into the same struct and the protobuf result."""
    expected, normalized = _protobuf_request(case["operation"], case["params"])

    assert _direct_request(case["operation"], normalized, normalized=True) == expected


def test_metadata_integers_keep_full_precision_on_the_direct_path() -> None:
    """Integers above 2^53 survive the direct path, where protobuf rounds them to doubles."""
    big = 2**53 + 1
    body = encode_json_bytes(
        {"message": {"messageId": "m", "role": "ROLE_USER", "parts": [{"data": big}], "metadata": {"n": big}}}
    )

    message = wire.message_from_wire(decode_json(body, type=wire.SendMessageParams).message)
    echoed = decode_json(wire.encode_stream_event(message))["message"]

    assert message.metadata == {"n": big}
    assert echoed["metadata"]["n"] == echoed["parts"][0]["data"] == big
    assert (
        sdk.A2ARequestHandler._message_from_wire(
            json_format.ParseDict(decode_json(body), proto.SendMessageRequest()).message
        )
        != message
    )


@pytest.mark.parametrize(
    "model",
    [
        pytest.param(models.Message(message_id="", role="agent", parts=(models.TextPart(text="x"),)), id="empty-id"),
        pytest.param(models.Message(message_id="m", role="agent", parts=()), id="no-parts"),
        pytest.param(
            models.Message(message_id="m", role="agent", parts=(models.FilePart(file=models.FileContent()),)),
            id="file-without-content",
        ),
        pytest.param(
            models.Message(
                message_id="m", role="agent", parts=(models.FilePart(file=models.FileContent(data="-_8=")),)
            ),
            id="file-with-url-safe-base64",
        ),
        pytest.param(
            models.Message(message_id="m", role="agent", parts=(models.DataPart(data=float("nan")),)),
            id="non-finite-data",
        ),
        pytest.param(
            models.Message(message_id="m", role="agent", parts=(models.TextPart(text="x"),), metadata={"raw": b"x"}),
            id="bytes-in-metadata",
        ),
        pytest.param(
            models.Task(
                task_id="t",
                status=models.TaskStatus(state="working", timestamp="2026-11-28T12:00:00.123456789+00:00"),
            ),
            id="nanosecond-timestamp",
        ),
        pytest.param(
            models.Task(task_id="t", status=models.TaskStatus(state="working", timestamp="2026-11-28T12:00:00")),
            id="naive-timestamp",
        ),
        pytest.param(models.Task(task_id="", status=models.TaskStatus(state="working")), id="empty-task-id"),
    ],
)
def test_model_values_outside_the_direct_form_are_refused(model: models.Message | models.Task) -> None:
    """Values the structs cannot carry exactly raise, so the caller encodes through protobuf."""
    with pytest.raises(wire.WireShapeError):
        wire.encode_stream_event(model)


@pytest.mark.parametrize(
    ("body", "request_id", "params"),
    [
        (b'{"jsonrpc":"2.0","method":"GetTask","id":7,"params":{"id":"task-1"}}', 7, b'{"id":"task-1"}'),
        (b'{"jsonrpc":"2.0","method":"GetTask","id":"a","extra":true}', "a", b"{}"),
        (b'{"jsonrpc":"2.0","method":"GetTask","id":null}', None, b"{}"),
        (b'{"jsonrpc":"2.0","method":"GetTask"}', msgspec.UNSET, b"{}"),
    ],
)
def test_rpc_envelope_keeps_params_undecoded(body: bytes, request_id: object, params: bytes) -> None:
    """The envelope decodes the id and method and leaves params as raw JSON."""
    envelope = decode_json(body, type=wire.RpcEnvelope)

    assert (envelope.method, envelope.id, bytes(envelope.params)) == ("GetTask", request_id, params)


@pytest.mark.parametrize(
    "body",
    [
        b'{"jsonrpc":"1.0","method":"GetTask"}',
        b'{"jsonrpc":"2.0"}',
        b'{"jsonrpc":"2.0","method":7}',
        b'{"jsonrpc":"2.0","method":"GetTask","id":1.5}',
        b'{"jsonrpc":"2.0","method":"GetTask","id":[1]}',
        b"[]",
    ],
)
def test_rpc_envelope_refuses_malformed_requests(body: bytes) -> None:
    """Envelope failures raise so the caller runs its JSON-RPC error checks."""
    with pytest.raises(msgspec.ValidationError):
        decode_json(body, type=wire.RpcEnvelope)
