"""Native gRPC extension for Vertebra supporting msgspec.Struct RPCs, gRPC-Web, discovery, and Protobuf v3."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.grpc.discovery import (
        GrpcHealthService,
        GrpcReflectionService,
        build_registry_file_descriptors,
        register_health_service,
        register_reflection_service,
    )
    from vertebra.extensions.grpc.embeddings import create_embedding_grpc_service
    from vertebra.extensions.grpc.framing import (
        DEFAULT_MAX_MESSAGE_BYTES,
        LpmDecoder,
        WebTextDecoder,
        decode_lpm_frames,
        encode_lpm_frame,
        parse_media_type,
        percent_encode_grpc_message,
        web_trailers,
    )
    from vertebra.extensions.grpc.plugin import GrpcPlugin
    from vertebra.extensions.grpc.proto import ProtobufSchemaGenerator
    from vertebra.extensions.grpc.registry import GrpcServiceRegistry, grpc_method
    from vertebra.extensions.grpc.status import (
        GrpcContext,
        GrpcError,
        GrpcInterceptor,
        GrpcMethodKind,
        GrpcMethodSpec,
        GrpcStatus,
    )

__all__ = (
    "DEFAULT_MAX_MESSAGE_BYTES",
    "GrpcContext",
    "GrpcError",
    "GrpcHealthService",
    "GrpcInterceptor",
    "GrpcMethodKind",
    "GrpcMethodSpec",
    "GrpcPlugin",
    "GrpcReflectionService",
    "GrpcServiceRegistry",
    "GrpcStatus",
    "LpmDecoder",
    "ProtobufSchemaGenerator",
    "WebTextDecoder",
    "build_registry_file_descriptors",
    "create_embedding_grpc_service",
    "decode_lpm_frames",
    "encode_lpm_frame",
    "grpc_method",
    "parse_media_type",
    "percent_encode_grpc_message",
    "register_health_service",
    "register_reflection_service",
    "web_trailers",
)

__lazy_modules__ = [
    "vertebra.extensions.grpc.discovery",
    "vertebra.extensions.grpc.embeddings",
    "vertebra.extensions.grpc.framing",
    "vertebra.extensions.grpc.plugin",
    "vertebra.extensions.grpc.proto",
    "vertebra.extensions.grpc.registry",
    "vertebra.extensions.grpc.status",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DEFAULT_MAX_MESSAGE_BYTES": ("vertebra.extensions.grpc.framing", "DEFAULT_MAX_MESSAGE_BYTES"),
    "GrpcContext": ("vertebra.extensions.grpc.status", "GrpcContext"),
    "GrpcError": ("vertebra.extensions.grpc.status", "GrpcError"),
    "GrpcHealthService": ("vertebra.extensions.grpc.discovery", "GrpcHealthService"),
    "GrpcInterceptor": ("vertebra.extensions.grpc.status", "GrpcInterceptor"),
    "GrpcMethodKind": ("vertebra.extensions.grpc.status", "GrpcMethodKind"),
    "GrpcMethodSpec": ("vertebra.extensions.grpc.status", "GrpcMethodSpec"),
    "GrpcPlugin": ("vertebra.extensions.grpc.plugin", "GrpcPlugin"),
    "GrpcReflectionService": ("vertebra.extensions.grpc.discovery", "GrpcReflectionService"),
    "GrpcServiceRegistry": ("vertebra.extensions.grpc.registry", "GrpcServiceRegistry"),
    "GrpcStatus": ("vertebra.extensions.grpc.status", "GrpcStatus"),
    "LpmDecoder": ("vertebra.extensions.grpc.framing", "LpmDecoder"),
    "ProtobufSchemaGenerator": ("vertebra.extensions.grpc.proto", "ProtobufSchemaGenerator"),
    "WebTextDecoder": ("vertebra.extensions.grpc.framing", "WebTextDecoder"),
    "build_registry_file_descriptors": ("vertebra.extensions.grpc.discovery", "build_registry_file_descriptors"),
    "create_embedding_grpc_service": ("vertebra.extensions.grpc.embeddings", "create_embedding_grpc_service"),
    "decode_lpm_frames": ("vertebra.extensions.grpc.framing", "decode_lpm_frames"),
    "encode_lpm_frame": ("vertebra.extensions.grpc.framing", "encode_lpm_frame"),
    "grpc_method": ("vertebra.extensions.grpc.registry", "grpc_method"),
    "parse_media_type": ("vertebra.extensions.grpc.framing", "parse_media_type"),
    "percent_encode_grpc_message": ("vertebra.extensions.grpc.framing", "percent_encode_grpc_message"),
    "register_health_service": ("vertebra.extensions.grpc.discovery", "register_health_service"),
    "register_reflection_service": ("vertebra.extensions.grpc.discovery", "register_reflection_service"),
    "web_trailers": ("vertebra.extensions.grpc.framing", "web_trailers"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
