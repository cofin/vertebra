"""Unit tests for optional gRPC health checking and server reflection discovery services."""

import asyncio
import struct
import sys
from collections.abc import AsyncGenerator, AsyncIterator
from typing import Any

import msgspec
import pytest
from google.protobuf import descriptor_pb2, descriptor_pool, wrappers_pb2

from vertebra.extensions.grpc import (
    GrpcPlugin,
    GrpcServiceRegistry,
    GrpcStatus,
    build_registry_file_descriptors,
    decode_lpm_frames,
    encode_lpm_frame,
    grpc_method,
)
from vertebra.framework import Vertebra
from vertebra.utils.module_loader import ensure_module

health_pb2: Any = ensure_module("grpc_health.v1.health_pb2", package="grpcio-health-checking")
reflection_pb2: Any = ensure_module("grpc_reflection.v1alpha.reflection_pb2", package="grpcio-reflection")


class _NestedItem(msgspec.Struct, gc=False):
    code: str


class _CatalogReq(msgspec.Struct, gc=False):
    query: str
    limit: int = 10
    tags: list[str] = []
    labels: dict[str, str] = {}
    nested: _NestedItem | None = None


class _CatalogResp(msgspec.Struct, gc=False):
    items: list[_NestedItem]
    ok: bool = True


class _TreeNode(msgspec.Struct):
    label: str
    parent: "_TreeNode | None" = None
    children: list["_TreeNode"] = []


class _MutualA(msgspec.Struct):
    name: str
    other: "_MutualB | None" = None


class _MutualB(msgspec.Struct):
    code: int
    back: _MutualA | None = None


async def _invoke_proto_asgi(
    registry: GrpcServiceRegistry,
    *,
    path: str,
    frames: list[bytes],
    content_type: bytes = b"application/grpc+proto",
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> list[dict[str, Any]]:
    headers = [(b"content-type", content_type)]
    if extra_headers:
        headers.extend(extra_headers)
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": path,
        "client": ("127.0.0.1", 50051),
        "headers": headers,
        "extensions": {"http.response.trailers": {}},
    }
    sent: list[dict[str, Any]] = []
    body = b"".join(encode_lpm_frame(frame) for frame in frames)
    delivered = False
    waiter = asyncio.Event()

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await waiter.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    await registry.handle_asgi(scope, receive, send)
    return sent


def test_discovery_disabled_starts_without_optional_modules_and_missing_imports_name_packages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Disabled discovery never imports health/reflection; enabling them without packages raises clear ImportError."""
    monkeypatch.setitem(sys.modules, "grpc_health.v1.health_pb2", None)
    monkeypatch.setitem(sys.modules, "grpc_reflection.v1alpha.reflection_pb2", None)

    default_plugin = GrpcPlugin()
    assert default_plugin.health_service is None
    assert default_plugin.reflection_service is None

    with pytest.raises(ImportError, match="grpcio-health-checking"):
        GrpcPlugin(health=True)
    with pytest.raises(ImportError, match="grpcio-reflection"):
        GrpcPlugin(reflection=True)


def test_discovery_detects_path_collisions_before_overwriting() -> None:
    """Enabling health or reflection fails with ValueError when a standard discovery path is already taken."""

    @grpc_method(service="Health", package="grpc.health.v1", name="Check")
    async def custom_check(req: _CatalogReq) -> _CatalogResp:
        _ = req
        return _CatalogResp(items=[])

    @grpc_method(service="ServerReflection", package="grpc.reflection.v1alpha", name="ServerReflectionInfo")
    async def custom_reflect(
        reqs: AsyncIterator[_CatalogReq],
    ) -> AsyncIterator[_CatalogResp]:
        async for _req in reqs:
            yield _CatalogResp(items=[])

    with pytest.raises(ValueError, match="collision"):
        GrpcPlugin(handlers=[custom_check], health=True)

    registry = GrpcServiceRegistry()
    registry.register(custom_reflect)
    with pytest.raises(ValueError, match="collision"):
        GrpcPlugin(registry, reflection=True)


async def test_health_check_watch_and_shutdown_release_watchers() -> None:
    """Health Check/Watch expose SERVING, NOT_FOUND, SERVICE_UNKNOWN, and transition to NOT_SERVING on shutdown."""

    @grpc_method(service="CatalogService", package="vertebra.catalog")
    async def search(req: _CatalogReq) -> _CatalogResp:
        _ = req
        return _CatalogResp(items=[])

    plugin = GrpcPlugin(handlers=[search], mount_prefix="/grpc", health=True)
    app = Vertebra(plugins=[plugin])
    assert plugin.health_service is not None

    agg_events = await _invoke_proto_asgi(
        plugin.registry,
        path="/grpc.health.v1.Health/Check",
        frames=[health_pb2.HealthCheckRequest(service="").SerializeToString()],
    )
    assert dict(agg_events[-1]["headers"])[b"grpc-status"] == b"0"
    agg_frames = decode_lpm_frames(b"".join(e["body"] for e in agg_events if e["type"] == "http.response.body"))
    assert health_pb2.HealthCheckResponse.FromString(agg_frames[0]).status == health_pb2.HealthCheckResponse.SERVING

    svc_events = await _invoke_proto_asgi(
        plugin.registry,
        path="/grpc.health.v1.Health/Check",
        frames=[health_pb2.HealthCheckRequest(service="vertebra.catalog.CatalogService").SerializeToString()],
    )
    svc_frames = decode_lpm_frames(b"".join(e["body"] for e in svc_events if e["type"] == "http.response.body"))
    assert health_pb2.HealthCheckResponse.FromString(svc_frames[0]).status == health_pb2.HealthCheckResponse.SERVING

    missing_events = await _invoke_proto_asgi(
        plugin.registry,
        path="/grpc.health.v1.Health/Check",
        frames=[health_pb2.HealthCheckRequest(service="missing.Service").SerializeToString()],
    )
    assert dict(missing_events[-1]["headers"])[b"grpc-status"] == str(int(GrpcStatus.NOT_FOUND)).encode()

    watch_known_sent: list[dict[str, Any]] = []
    first_item_seen = asyncio.Event()
    disconnect_wait = asyncio.Event()
    delivered = False
    known_req_body = encode_lpm_frame(
        health_pb2.HealthCheckRequest(service="vertebra.catalog.CatalogService").SerializeToString()
    )

    async def receive_known() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": known_req_body, "more_body": False}
        await disconnect_wait.wait()
        return {"type": "http.disconnect"}

    async def send_known(event: dict[str, Any]) -> None:
        watch_known_sent.append(event)
        if event["type"] == "http.response.body" and event.get("body"):
            first_item_seen.set()

    watch_task = asyncio.create_task(
        plugin.registry.handle_asgi(
            {
                "type": "http",
                "method": "POST",
                "path": "/grpc.health.v1.Health/Watch",
                "headers": [(b"content-type", b"application/grpc+proto")],
            },
            receive_known,
            send_known,
        )
    )
    await asyncio.wait_for(first_item_seen.wait(), 2.0)

    watch_unknown_sent: list[dict[str, Any]] = []
    unknown_first = asyncio.Event()
    unknown_delivered = False
    unknown_body = encode_lpm_frame(health_pb2.HealthCheckRequest(service="nope.Service").SerializeToString())

    async def receive_unknown() -> dict[str, Any]:
        nonlocal unknown_delivered
        if not unknown_delivered:
            unknown_delivered = True
            return {"type": "http.request", "body": unknown_body, "more_body": False}
        await disconnect_wait.wait()
        return {"type": "http.disconnect"}

    async def send_unknown(event: dict[str, Any]) -> None:
        watch_unknown_sent.append(event)
        if event["type"] == "http.response.body" and event.get("body"):
            unknown_first.set()

    unknown_task = asyncio.create_task(
        plugin.registry.handle_asgi(
            {
                "type": "http",
                "method": "POST",
                "path": "/grpc.health.v1.Health/Watch",
                "headers": [(b"content-type", b"application/grpc+proto")],
            },
            receive_unknown,
            send_unknown,
        )
    )
    await asyncio.wait_for(unknown_first.wait(), 2.0)
    assert plugin.health_service.active_watchers == 2

    await app.shutdown()
    await asyncio.wait_for(watch_task, 2.0)
    await asyncio.wait_for(unknown_task, 2.0)
    assert plugin.health_service.active_watchers == 0

    known_frames = decode_lpm_frames(b"".join(e["body"] for e in watch_known_sent if e["type"] == "http.response.body"))
    assert [health_pb2.HealthCheckResponse.FromString(f).status for f in known_frames] == [
        health_pb2.HealthCheckResponse.SERVING,
        health_pb2.HealthCheckResponse.NOT_SERVING,
    ]
    unknown_frames = decode_lpm_frames(
        b"".join(e["body"] for e in watch_unknown_sent if e["type"] == "http.response.body")
    )
    assert [health_pb2.HealthCheckResponse.FromString(f).status for f in unknown_frames] == [
        health_pb2.HealthCheckResponse.SERVICE_UNKNOWN
    ]


async def test_reflection_lists_services_builds_valid_descriptors_and_enforces_auth_and_web_rules() -> None:
    """ServerReflectionInfo exposes struct and protobuf descriptors loadable into DescriptorPool and enforces auth/Web."""

    @grpc_method(service="CatalogService", package="vertebra.catalog")
    async def search(req: _CatalogReq) -> _CatalogResp:
        _ = req
        return _CatalogResp(items=[])

    @grpc_method(service="WrapperService", package="vertebra.wrap")
    async def wrap_echo(req: wrappers_pb2.StringValue) -> wrappers_pb2.StringValue:
        return req

    plugin = GrpcPlugin(handlers=[search, wrap_echo], health=True, reflection=True)

    requests = [
        reflection_pb2.ServerReflectionRequest(host="localhost", list_services="").SerializeToString(),
        reflection_pb2.ServerReflectionRequest(
            host="localhost", file_containing_symbol="vertebra.catalog.CatalogService"
        ).SerializeToString(),
        reflection_pb2.ServerReflectionRequest(
            host="localhost", file_containing_symbol="vertebra.wrap.WrapperService"
        ).SerializeToString(),
        reflection_pb2.ServerReflectionRequest(
            host="localhost", file_by_filename="grpc_health/v1/health.proto"
        ).SerializeToString(),
        reflection_pb2.ServerReflectionRequest(
            host="localhost", file_containing_symbol="does.not.Exist"
        ).SerializeToString(),
        reflection_pb2.ServerReflectionRequest(
            host="localhost", all_extension_numbers_of_type="vertebra.catalog._CatalogReq"
        ).SerializeToString(),
    ]
    events = await _invoke_proto_asgi(
        plugin.registry,
        path="/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
        frames=requests,
    )
    assert dict(events[-1]["headers"])[b"grpc-status"] == b"0"
    resp_frames = decode_lpm_frames(b"".join(e["body"] for e in events if e["type"] == "http.response.body"))
    responses = [reflection_pb2.ServerReflectionResponse.FromString(frame) for frame in resp_frames]
    assert len(responses) == 6

    listed = {svc.name for svc in responses[0].list_services_response.service}
    assert listed == {
        "grpc.health.v1.Health",
        "grpc.reflection.v1alpha.ServerReflection",
        "vertebra.catalog.CatalogService",
        "vertebra.wrap.WrapperService",
    }

    pool = descriptor_pool.DescriptorPool()
    added: set[str] = set()
    for resp in responses[1:4]:
        assert resp.WhichOneof("message_response") == "file_descriptor_response"
        raw_protos = list(resp.file_descriptor_response.file_descriptor_proto)
        parsed_protos = []
        for raw_pb in raw_protos:
            fdp = descriptor_pb2.FileDescriptorProto()
            fdp.ParseFromString(raw_pb)
            parsed_protos.append(fdp)
        for fdp in reversed(parsed_protos):
            if fdp.name not in added:
                pool.AddSerializedFile(fdp.SerializeToString())
                added.add(fdp.name)

    catalog_svc = pool.FindServiceByName("vertebra.catalog.CatalogService")
    assert [m.name for m in catalog_svc.methods] == ["Search"]
    catalog_req_desc = pool.FindMessageTypeByName("vertebra.catalog._CatalogReq")
    assert {f.name for f in catalog_req_desc.fields} == {"query", "limit", "tags", "labels", "nested"}

    wrap_svc = pool.FindServiceByName("vertebra.wrap.WrapperService")
    assert wrap_svc.FindMethodByName("WrapEcho").input_type.full_name == "google.protobuf.StringValue"
    assert pool.FindServiceByName("grpc.health.v1.Health").FindMethodByName("Check") is not None

    assert responses[4].error_response.error_code == int(GrpcStatus.NOT_FOUND)
    assert responses[5].error_response.error_code == int(GrpcStatus.UNIMPLEMENTED)

    web_reflect = await _invoke_proto_asgi(
        plugin.registry,
        path="/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
        frames=[requests[0]],
        content_type=b"application/grpc-web+proto",
    )
    web_body = b"".join(e["body"] for e in web_reflect if e["type"] == "http.response.body")
    flag, length = struct.unpack_from(">BI", web_body, 0)
    assert flag == 0x80
    assert b"grpc-status: 12\r\n" in web_body[5 : 5 + length]

    auth_plugin = GrpcPlugin(handlers=[search], auth_required=True, health=True, reflection=True)
    unauth_health = await _invoke_proto_asgi(
        auth_plugin.registry,
        path="/grpc.health.v1.Health/Check",
        frames=[health_pb2.HealthCheckRequest(service="").SerializeToString()],
    )
    assert dict(unauth_health[-1]["headers"])[b"grpc-status"] == b"16"


async def test_health_watch_stream_captures_status_updates_and_shutdown_during_initial_yield() -> None:
    """Watch registers its watcher queue before the initial yield so updates and shutdown never race."""

    @grpc_method(service="CatalogService", package="vertebra.catalog")
    async def search(req: _CatalogReq) -> _CatalogResp:
        _ = req
        return _CatalogResp(items=[])

    plugin = GrpcPlugin(handlers=[search], health=True)
    health = plugin.health_service
    assert health is not None

    req = health_pb2.HealthCheckRequest(service="vertebra.catalog.CatalogService")
    stream = health.watch_stream(req)
    assert isinstance(stream, AsyncGenerator)
    first = await anext(stream)
    assert first.status == health_pb2.HealthCheckResponse.SERVING
    assert health.active_watchers == 1

    health.set_status("vertebra.catalog.CatalogService", health_pb2.HealthCheckResponse.NOT_SERVING)
    second = await anext(stream)
    assert second.status == health_pb2.HealthCheckResponse.NOT_SERVING
    await stream.aclose()
    assert health.active_watchers == 0

    health.set_status("vertebra.catalog.CatalogService", health_pb2.HealthCheckResponse.SERVING)
    shutdown_stream = health.watch_stream(req)
    initial = await anext(shutdown_stream)
    assert initial.status == health_pb2.HealthCheckResponse.SERVING
    assert health.active_watchers == 1

    health.shutdown()
    transition = await anext(shutdown_stream)
    assert transition.status == health_pb2.HealthCheckResponse.NOT_SERVING
    with pytest.raises(StopAsyncIteration):
        await anext(shutdown_stream)
    assert health.active_watchers == 0


def test_reflection_descriptors_handle_self_referential_and_mutually_recursive_structs() -> None:
    """Synthetic FileDescriptorProto generation terminates and validates on recursive msgspec.Structs."""

    @grpc_method(service="TreeService", package="vertebra.tree")
    async def inspect_tree(req: _TreeNode) -> _MutualA:
        return _MutualA(name=req.label)

    registry = GrpcServiceRegistry()
    registry.register(inspect_tree)

    files = build_registry_file_descriptors(registry)
    assert "vertebra/tree.proto" in files

    pool = descriptor_pool.DescriptorPool()
    pool.AddSerializedFile(files["vertebra/tree.proto"])

    tree_desc = pool.FindMessageTypeByName("vertebra.tree._TreeNode")
    assert tree_desc.fields_by_name["parent"].message_type.full_name == "vertebra.tree._TreeNode"
    assert tree_desc.fields_by_name["children"].message_type.full_name == "vertebra.tree._TreeNode"

    a_desc = pool.FindMessageTypeByName("vertebra.tree._MutualA")
    b_desc = pool.FindMessageTypeByName("vertebra.tree._MutualB")
    assert a_desc.fields_by_name["other"].message_type.full_name == "vertebra.tree._MutualB"
    assert b_desc.fields_by_name["back"].message_type.full_name == "vertebra.tree._MutualA"


async def test_health_watch_queue_bounds_rapid_updates_and_delivers_latest_plus_shutdown() -> None:
    """500 rapid set_status calls stay bounded at <= 64 entries and deliver latest status plus clean shutdown."""

    @grpc_method(service="CatalogService", package="vertebra.catalog")
    async def search(req: _CatalogReq) -> _CatalogResp:
        _ = req
        return _CatalogResp(items=[])

    plugin = GrpcPlugin(handlers=[search], health=True)
    health = plugin.health_service
    assert health is not None

    service_name = "vertebra.catalog.CatalogService"
    req = health_pb2.HealthCheckRequest(service=service_name)
    stream = health.watch_stream(req)
    first = await anext(stream)
    assert first.status == health_pb2.HealthCheckResponse.SERVING
    assert health.active_watchers == 1

    serving = int(health_pb2.HealthCheckResponse.SERVING)
    not_serving = int(health_pb2.HealthCheckResponse.NOT_SERVING)
    for idx in range(500):
        health.set_status(service_name, not_serving if idx % 2 == 0 else serving)

    watcher_queues = [q for svc, q in health._watchers if svc == service_name]
    assert len(watcher_queues) == 1
    assert watcher_queues[0].qsize() <= 64

    health.shutdown()
    assert health.active_watchers == 0

    drained = [item.status async for item in stream]
    assert len(drained) <= 64
    assert drained[-1] == not_serving
