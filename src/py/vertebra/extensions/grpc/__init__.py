"""Native gRPC extension for Vertebra supporting msgspec.Struct RPCs, gRPC-Web, discovery, and Protobuf v3."""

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
