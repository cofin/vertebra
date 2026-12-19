"""Optional gRPC Health Checking (v1) and Server Reflection (v1alpha) services."""

import asyncio
from collections import deque
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

import msgspec.inspect
from msgspec.inspect import is_struct_type

from vertebra.extensions.grpc.status import (
    GrpcError,
    GrpcMethodKind,
    GrpcMethodSpec,
    GrpcStatus,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import pascalize

if TYPE_CHECKING:
    from vertebra.extensions.grpc.registry import GrpcServiceRegistry

__all__ = (
    "GrpcHealthService",
    "GrpcReflectionService",
    "build_registry_file_descriptors",
    "register_health_service",
    "register_reflection_service",
)

HEALTH_SERVICE_NAME = "grpc.health.v1.Health"
HEALTH_CHECK_PATH = f"/{HEALTH_SERVICE_NAME}/Check"
HEALTH_WATCH_PATH = f"/{HEALTH_SERVICE_NAME}/Watch"

REFLECTION_SERVICE_NAME = "grpc.reflection.v1alpha.ServerReflection"
REFLECTION_INFO_PATH = f"/{REFLECTION_SERVICE_NAME}/ServerReflectionInfo"


class GrpcHealthService:
    """Stateful ``grpc.health.v1.Health`` controller managing Check, Watch, and shutdown transitions."""

    __slots__ = (
        "_health_pb2",
        "_registry",
        "_service_overrides",
        "_shutting_down",
        "_watchers",
    )

    def __init__(self, registry: "GrpcServiceRegistry", health_pb2: Any) -> None:
        self._registry = registry
        self._health_pb2 = health_pb2
        self._shutting_down = False
        self._service_overrides: dict[str, int] = {}
        self._watchers: set[tuple[str, asyncio.Queue[int | None]]] = set()

    @property
    def active_watchers(self) -> int:
        """Number of currently active ``Watch`` stream subscribers."""
        return len(self._watchers)

    def check_status(self, service: str) -> int:
        """Resolve serving status for ``Check``, raising ``GrpcError(NOT_FOUND)`` when unknown."""
        if service != "" and not self._is_known_service(service):
            raise GrpcError(GrpcStatus.NOT_FOUND, f"unknown service: {service}")
        if self._shutting_down:
            return int(self._health_pb2.HealthCheckResponse.NOT_SERVING)
        return self._service_overrides.get(service, int(self._health_pb2.HealthCheckResponse.SERVING))

    def watch_initial_status(self, service: str) -> int:
        """Resolve the initial status emitted by ``Watch`` for ``service``."""
        if service != "" and not self._is_known_service(service):
            return int(self._health_pb2.HealthCheckResponse.SERVICE_UNKNOWN)
        if self._shutting_down:
            return int(self._health_pb2.HealthCheckResponse.NOT_SERVING)
        return self._service_overrides.get(service, int(self._health_pb2.HealthCheckResponse.SERVING))

    def set_status(self, service: str, status: int) -> None:
        """Update an explicit serving status override and notify matching ``Watch`` subscribers."""
        self._service_overrides[service] = status
        for watched_service, queue in list(self._watchers):
            if watched_service == service:
                queue.put_nowait(status)

    async def watch_stream(self, req: Any) -> AsyncIterator[Any]:
        """Yield initial health status and subsequent updates until shutdown or client cancellation."""
        service = str(req.service)
        initial = self.watch_initial_status(service)
        if self._shutting_down:
            yield self._health_pb2.HealthCheckResponse(status=initial)
            return
        queue: asyncio.Queue[int | None] = asyncio.Queue()
        entry = (service, queue)
        self._watchers.add(entry)
        try:
            yield self._health_pb2.HealthCheckResponse(status=initial)
            while True:
                next_status = await queue.get()
                if next_status is None:
                    return
                yield self._health_pb2.HealthCheckResponse(status=next_status)
        finally:
            self._watchers.discard(entry)

    def shutdown(self) -> None:
        """Transition all known services to ``NOT_SERVING`` and release every active ``Watch`` stream."""
        if self._shutting_down:
            return
        self._shutting_down = True
        not_serving = int(self._health_pb2.HealthCheckResponse.NOT_SERVING)
        watchers = list(self._watchers)
        self._watchers.clear()
        for service, queue in watchers:
            if service == "" or self._is_known_service(service):
                queue.put_nowait(not_serving)
            queue.put_nowait(None)

    def _is_known_service(self, service: str) -> bool:
        if service in self._service_overrides:
            return True
        return service in _registered_service_names(self._registry)


class GrpcReflectionService:
    """Stateful ``grpc.reflection.v1alpha.ServerReflection`` controller backed by a ``GrpcServiceRegistry``."""

    __slots__ = (
        "_cached_index",
        "_cached_key",
        "_reflection_pb2",
        "_registry",
    )

    def __init__(self, registry: "GrpcServiceRegistry", reflection_pb2: Any) -> None:
        self._registry = registry
        self._reflection_pb2 = reflection_pb2
        self._cached_key: tuple[tuple[str, type[Any], type[Any], GrpcMethodKind], ...] = ()
        self._cached_index: _DescriptorIndex | None = None

    async def server_reflection_info(self, requests: AsyncIterator[Any]) -> AsyncIterator[Any]:
        """Serve bidirectional ``ServerReflectionInfo`` requests against live registry methods."""
        pb = self._reflection_pb2
        async for req in requests:
            which = req.WhichOneof("message_request")
            if which == "list_services":
                names = sorted(_registered_service_names(self._registry))
                yield pb.ServerReflectionResponse(
                    valid_host=req.host,
                    original_request=req,
                    list_services_response=pb.ListServiceResponse(
                        service=[pb.ServiceResponse(name=name) for name in names]
                    ),
                )
            elif which == "file_by_filename":
                index = self._index()
                filename = str(req.file_by_filename)
                protos = index.reachable_for_file(filename)
                if protos is None:
                    yield pb.ServerReflectionResponse(
                        valid_host=req.host,
                        original_request=req,
                        error_response=pb.ErrorResponse(
                            error_code=int(GrpcStatus.NOT_FOUND),
                            error_message=f"file not found: {filename}",
                        ),
                    )
                else:
                    yield pb.ServerReflectionResponse(
                        valid_host=req.host,
                        original_request=req,
                        file_descriptor_response=pb.FileDescriptorResponse(file_descriptor_proto=protos),
                    )
            elif which == "file_containing_symbol":
                index = self._index()
                symbol = str(req.file_containing_symbol).lstrip(".")
                protos = index.reachable_for_symbol(symbol)
                if protos is None:
                    yield pb.ServerReflectionResponse(
                        valid_host=req.host,
                        original_request=req,
                        error_response=pb.ErrorResponse(
                            error_code=int(GrpcStatus.NOT_FOUND),
                            error_message=f"symbol not found: {symbol}",
                        ),
                    )
                else:
                    yield pb.ServerReflectionResponse(
                        valid_host=req.host,
                        original_request=req,
                        file_descriptor_response=pb.FileDescriptorResponse(file_descriptor_proto=protos),
                    )
            else:
                yield pb.ServerReflectionResponse(
                    valid_host=req.host,
                    original_request=req,
                    error_response=pb.ErrorResponse(
                        error_code=int(GrpcStatus.UNIMPLEMENTED),
                        error_message=f"unsupported reflection request: {which or 'empty'}",
                    ),
                )

    def _index(self) -> "_DescriptorIndex":
        methods = self._registry.methods
        key = tuple((spec.full_path, spec.input_type, spec.output_type, spec.kind) for spec in methods.values())
        if self._cached_index is None or key != self._cached_key:
            self._cached_index = _DescriptorIndex.from_registry(self._registry)
            self._cached_key = key
        return self._cached_index


def register_health_service(registry: "GrpcServiceRegistry") -> GrpcHealthService:
    """Lazily load ``grpc_health.v1`` and register ``Check`` and ``Watch`` on ``registry``.

    Raises:
        ImportError: ``grpcio-health-checking`` is not installed.
        ValueError: Either health RPC path is already registered on ``registry``.
    """
    health_pb2 = ensure_module(
        "grpc_health.v1.health_pb2",
        package="grpcio-health-checking",
        install_package="grpcio-health-checking",
    )
    existing = registry.methods
    for path in (HEALTH_CHECK_PATH, HEALTH_WATCH_PATH):
        if path in existing:
            msg = f"gRPC path collision: {path} is already registered"
            raise ValueError(msg)

    service = GrpcHealthService(registry, health_pb2)
    req_cls = health_pb2.HealthCheckRequest
    resp_cls = health_pb2.HealthCheckResponse

    async def check(req: Any) -> Any:
        return resp_cls(status=service.check_status(str(req.service)))

    async def watch(req: Any) -> AsyncIterator[Any]:
        async for item in service.watch_stream(req):
            yield item

    _attach_and_register(
        registry,
        check,
        GrpcMethodSpec(
            service="Health",
            package="grpc.health.v1",
            method_name="Check",
            full_path=HEALTH_CHECK_PATH,
            kind=GrpcMethodKind.UNARY,
            input_type=req_cls,
            output_type=resp_cls,
            handler=check,
            accepts_context=False,
        ),
    )
    _attach_and_register(
        registry,
        watch,
        GrpcMethodSpec(
            service="Health",
            package="grpc.health.v1",
            method_name="Watch",
            full_path=HEALTH_WATCH_PATH,
            kind=GrpcMethodKind.SERVER_STREAMING,
            input_type=req_cls,
            output_type=resp_cls,
            handler=watch,
            accepts_context=False,
        ),
    )
    return service


def register_reflection_service(registry: "GrpcServiceRegistry") -> GrpcReflectionService:
    """Lazily load ``grpc_reflection.v1alpha`` and register ``ServerReflectionInfo`` on ``registry``.

    Raises:
        ImportError: ``grpcio-reflection`` is not installed.
        ValueError: The reflection RPC path is already registered on ``registry``.
    """
    reflection_pb2 = ensure_module(
        "grpc_reflection.v1alpha.reflection_pb2",
        package="grpcio-reflection",
        install_package="grpcio-reflection",
    )
    if REFLECTION_INFO_PATH in registry.methods:
        msg = f"gRPC path collision: {REFLECTION_INFO_PATH} is already registered"
        raise ValueError(msg)

    service = GrpcReflectionService(registry, reflection_pb2)
    req_cls = reflection_pb2.ServerReflectionRequest
    resp_cls = reflection_pb2.ServerReflectionResponse

    async def server_reflection_info(requests: AsyncIterator[Any]) -> AsyncIterator[Any]:
        async for response in service.server_reflection_info(requests):
            yield response

    _attach_and_register(
        registry,
        server_reflection_info,
        GrpcMethodSpec(
            service="ServerReflection",
            package="grpc.reflection.v1alpha",
            method_name="ServerReflectionInfo",
            full_path=REFLECTION_INFO_PATH,
            kind=GrpcMethodKind.BIDI_STREAMING,
            input_type=req_cls,
            output_type=resp_cls,
            handler=server_reflection_info,
            accepts_context=False,
        ),
    )
    return service


def build_registry_file_descriptors(registry: "GrpcServiceRegistry") -> dict[str, bytes]:
    """Build serialized ``FileDescriptorProto`` payloads for every service registered in ``registry``."""
    return dict(_DescriptorIndex.from_registry(registry).files_by_name)


class _DescriptorIndex:
    """Indexed map of serialized ``FileDescriptorProto`` bytes, dependencies, and defined symbols."""

    __slots__ = ("deps_by_name", "file_for_symbol", "files_by_name")

    def __init__(self) -> None:
        self.files_by_name: dict[str, bytes] = {}
        self.deps_by_name: dict[str, tuple[str, ...]] = {}
        self.file_for_symbol: dict[str, str] = {}

    @classmethod
    def from_registry(cls, registry: "GrpcServiceRegistry") -> "_DescriptorIndex":
        index = cls()
        methods = list(registry.methods.values())
        for spec in methods:
            for msg_cls in (spec.input_type, spec.output_type):
                descriptor = getattr(msg_cls, "DESCRIPTOR", None)
                if descriptor is not None:
                    index._add_protobuf_file(descriptor.file)

        synthetic_by_package: dict[str, list[GrpcMethodSpec]] = {}
        for spec in methods:
            qualified_service = _qualified_service_name(spec)
            if qualified_service not in index.file_for_symbol:
                synthetic_by_package.setdefault(spec.package, []).append(spec)

        if synthetic_by_package:
            descriptor_pb2 = ensure_module(
                "google.protobuf.descriptor_pb2",
                package="protobuf",
                install_package="protobuf",
            )
            for package, specs in synthetic_by_package.items():
                index._add_synthetic_package_file(descriptor_pb2, package, specs)

        return index

    def reachable_for_file(self, filename: str) -> list[bytes] | None:
        if filename not in self.files_by_name:
            return None
        return self._collect_reachable(filename)

    def reachable_for_symbol(self, symbol: str) -> list[bytes] | None:
        filename = self.file_for_symbol.get(symbol)
        if filename is None:
            return None
        return self._collect_reachable(filename)

    def _collect_reachable(self, root_filename: str) -> list[bytes]:
        visited: set[str] = set()
        ordered: list[bytes] = []
        queue: deque[str] = deque([root_filename])
        while queue:
            current = queue.popleft()
            if current in visited:
                continue
            payload = self.files_by_name.get(current)
            if payload is None:
                continue
            visited.add(current)
            ordered.append(payload)
            for dep in self.deps_by_name.get(current, ()):
                if dep not in visited:
                    queue.append(dep)
        return ordered

    def _add_protobuf_file(self, file_desc: Any) -> None:
        name = str(file_desc.name)
        if name in self.files_by_name:
            return
        deps: list[str] = []
        for dep in file_desc.dependencies:
            self._add_protobuf_file(dep)
            deps.append(str(dep.name))
        self.files_by_name[name] = bytes(file_desc.serialized_pb)
        self.deps_by_name[name] = tuple(deps)
        for svc in file_desc.services_by_name.values():
            self.file_for_symbol[str(svc.full_name)] = name
            for method in svc.methods:
                self.file_for_symbol[str(method.full_name)] = name
        for enum_desc in file_desc.enum_types_by_name.values():
            self.file_for_symbol[str(enum_desc.full_name)] = name
        for msg_desc in file_desc.message_types_by_name.values():
            self._index_message_symbols(msg_desc, name)

    def _index_message_symbols(self, msg_desc: Any, filename: str) -> None:
        self.file_for_symbol[str(msg_desc.full_name)] = filename
        for enum_desc in msg_desc.enum_types:
            self.file_for_symbol[str(enum_desc.full_name)] = filename
        for nested in msg_desc.nested_types:
            self._index_message_symbols(nested, filename)

    def _add_synthetic_package_file(
        self,
        descriptor_pb2: Any,
        package: str,
        specs: list[GrpcMethodSpec],
    ) -> None:
        base_name = f"{package.replace('.', '/')}.proto" if package else "vertebra_services.proto"
        filename = base_name
        if filename in self.files_by_name:
            filename = base_name.removesuffix(".proto") + "_vertebra.proto"

        file_proto = descriptor_pb2.FileDescriptorProto()
        file_proto.name = filename
        if package:
            file_proto.package = package
        file_proto.syntax = "proto3"

        pkg_prefix = f"{package}." if package else ""
        dependencies: list[str] = []
        seen_structs: dict[str, type[Any]] = {}

        def _collect_type(msg_cls: type[Any]) -> None:
            descriptor = getattr(msg_cls, "DESCRIPTOR", None)
            if descriptor is not None:
                dep_name = str(descriptor.file.name)
                if dep_name not in dependencies:
                    dependencies.append(dep_name)
                return
            if is_struct_type(msg_cls):
                _collect_struct_tree(msg_cls, seen_structs)

        for spec in specs:
            _collect_type(spec.input_type)
            _collect_type(spec.output_type)

        for dep in dependencies:
            file_proto.dependency.append(dep)

        for struct_cls in seen_structs.values():
            msg_proto = file_proto.message_type.add()
            _populate_struct_descriptor(descriptor_pb2, msg_proto, struct_cls, pkg_prefix)
            self.file_for_symbol[f"{pkg_prefix}{struct_cls.__name__}"] = filename
            for nested in msg_proto.nested_type:
                self.file_for_symbol[f"{pkg_prefix}{struct_cls.__name__}.{nested.name}"] = filename

        services_grouped: dict[str, list[GrpcMethodSpec]] = {}
        for spec in specs:
            services_grouped.setdefault(spec.service, []).append(spec)

        for service_name, svc_specs in services_grouped.items():
            svc_proto = file_proto.service.add()
            svc_proto.name = service_name
            full_svc = f"{pkg_prefix}{service_name}"
            self.file_for_symbol[full_svc] = filename
            for spec in svc_specs:
                method_proto = svc_proto.method.add()
                method_proto.name = spec.method_name
                method_proto.input_type = _proto_type_ref(spec.input_type, pkg_prefix)
                method_proto.output_type = _proto_type_ref(spec.output_type, pkg_prefix)
                method_proto.client_streaming = spec.kind in (
                    GrpcMethodKind.CLIENT_STREAMING,
                    GrpcMethodKind.BIDI_STREAMING,
                )
                method_proto.server_streaming = spec.kind in (
                    GrpcMethodKind.SERVER_STREAMING,
                    GrpcMethodKind.BIDI_STREAMING,
                )
                self.file_for_symbol[f"{full_svc}.{spec.method_name}"] = filename

        self.files_by_name[filename] = bytes(file_proto.SerializeToString())
        self.deps_by_name[filename] = tuple(dependencies)


def _attach_and_register(
    registry: "GrpcServiceRegistry",
    handler: Any,
    spec: GrpcMethodSpec,
) -> None:
    handler.__dict__["__grpc_method__"] = spec
    registry.register(handler)


def _qualified_service_name(spec: GrpcMethodSpec) -> str:
    return f"{spec.package}.{spec.service}" if spec.package else spec.service


def _registered_service_names(registry: "GrpcServiceRegistry") -> set[str]:
    return {_qualified_service_name(spec) for spec in registry.methods.values()}


def _proto_type_ref(msg_cls: type[Any], pkg_prefix: str) -> str:
    descriptor = getattr(msg_cls, "DESCRIPTOR", None)
    if descriptor is not None:
        return f".{descriptor.full_name}"
    return f".{pkg_prefix}{msg_cls.__name__}"


def _collect_struct_tree(struct_cls: Any, seen: dict[str, type[Any]]) -> None:
    if not is_struct_type(struct_cls) or struct_cls.__name__ in seen:
        return
    info = msgspec.inspect.type_info(struct_cls)
    if not isinstance(info, msgspec.inspect.StructType):
        return
    seen[struct_cls.__name__] = struct_cls
    for fld in info.fields:
        _discover_nested_structs(fld.type, seen)


def _discover_nested_structs(type_info: msgspec.inspect.Type, seen: dict[str, type[Any]]) -> None:
    if isinstance(type_info, msgspec.inspect.StructType):
        _collect_struct_tree(type_info.cls, seen)
    elif isinstance(
        type_info,
        msgspec.inspect.ListType | msgspec.inspect.SetType | msgspec.inspect.FrozenSetType,
    ):
        _discover_nested_structs(type_info.item_type, seen)
    elif isinstance(type_info, msgspec.inspect.DictType):
        _discover_nested_structs(type_info.value_type, seen)
    elif isinstance(type_info, msgspec.inspect.UnionType):
        for member in type_info.types:
            _discover_nested_structs(member, seen)


def _populate_struct_descriptor(
    descriptor_pb2: Any,
    msg_proto: Any,
    struct_cls: type[Any],
    pkg_prefix: str,
) -> None:
    fdp = descriptor_pb2.FieldDescriptorProto
    msg_proto.name = struct_cls.__name__
    info = msgspec.inspect.type_info(struct_cls)
    if not isinstance(info, msgspec.inspect.StructType):
        return

    for index, fld in enumerate(info.fields, start=1):
        field_proto = msg_proto.field.add()
        field_proto.name = fld.name
        field_proto.number = index
        field_proto.json_name = _lower_camel(fld.name)

        type_info = fld.type
        if isinstance(
            type_info,
            msgspec.inspect.ListType | msgspec.inspect.SetType | msgspec.inspect.FrozenSetType,
        ):
            field_proto.label = fdp.LABEL_REPEATED
            _assign_scalar_or_message_field(fdp, field_proto, type_info.item_type, pkg_prefix)
            continue

        if isinstance(type_info, msgspec.inspect.DictType):
            entry_name = f"{pascalize(fld.name)}Entry"
            entry_proto = msg_proto.nested_type.add()
            entry_proto.name = entry_name
            entry_proto.options.map_entry = True

            key_field = entry_proto.field.add()
            key_field.name = "key"
            key_field.number = 1
            key_field.label = fdp.LABEL_OPTIONAL
            key_field.json_name = "key"
            _assign_scalar_or_message_field(fdp, key_field, type_info.key_type, pkg_prefix)

            val_field = entry_proto.field.add()
            val_field.name = "value"
            val_field.number = 2
            val_field.label = fdp.LABEL_OPTIONAL
            val_field.json_name = "value"
            _assign_scalar_or_message_field(fdp, val_field, type_info.value_type, pkg_prefix)

            field_proto.label = fdp.LABEL_REPEATED
            field_proto.type = fdp.TYPE_MESSAGE
            field_proto.type_name = f".{pkg_prefix}{struct_cls.__name__}.{entry_name}"
            continue

        if isinstance(type_info, msgspec.inspect.UnionType):
            non_none = [t for t in type_info.types if not isinstance(t, msgspec.inspect.NoneType)]
            has_none = any(isinstance(t, msgspec.inspect.NoneType) for t in type_info.types)
            if len(non_none) == 1 and has_none:
                field_proto.label = fdp.LABEL_OPTIONAL
                field_proto.proto3_optional = True
                oneof_idx = len(msg_proto.oneof_decl)
                oneof_decl = msg_proto.oneof_decl.add()
                oneof_decl.name = f"_{fld.name}"
                field_proto.oneof_index = oneof_idx
                _assign_scalar_or_message_field(fdp, field_proto, non_none[0], pkg_prefix)
                continue

        field_proto.label = fdp.LABEL_OPTIONAL
        _assign_scalar_or_message_field(fdp, field_proto, type_info, pkg_prefix)


def _assign_scalar_or_message_field(
    fdp: Any,
    field_proto: Any,
    type_info: msgspec.inspect.Type,
    pkg_prefix: str,
) -> None:
    if isinstance(type_info, msgspec.inspect.IntType):
        field_proto.type = fdp.TYPE_INT64
    elif isinstance(type_info, msgspec.inspect.FloatType):
        field_proto.type = fdp.TYPE_DOUBLE
    elif isinstance(type_info, msgspec.inspect.StrType | msgspec.inspect.UUIDType):
        field_proto.type = fdp.TYPE_STRING
    elif isinstance(type_info, msgspec.inspect.BoolType):
        field_proto.type = fdp.TYPE_BOOL
    elif isinstance(type_info, msgspec.inspect.BytesType | msgspec.inspect.ByteArrayType):
        field_proto.type = fdp.TYPE_BYTES
    elif isinstance(type_info, msgspec.inspect.StructType):
        field_proto.type = fdp.TYPE_MESSAGE
        field_proto.type_name = f".{pkg_prefix}{type_info.cls.__name__}"
    else:
        field_proto.type = fdp.TYPE_BYTES


def _lower_camel(snake: str) -> str:
    parts = snake.split("_")
    if not parts:
        return snake
    return parts[0] + "".join(part.capitalize() for part in parts[1:])
