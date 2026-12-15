"""Native gRPC extension for Vertebra supporting msgspec.Struct RPCs and Protobuf v3 schema generation."""

from vertebra.extensions.grpc.embeddings import create_embedding_grpc_service
from vertebra.extensions.grpc.framing import (
    decode_lpm_frames,
    encode_lpm_frame,
    percent_encode_grpc_message,
)
from vertebra.extensions.grpc.plugin import GrpcPlugin
from vertebra.extensions.grpc.proto import ProtobufSchemaGenerator
from vertebra.extensions.grpc.registry import GrpcServiceRegistry, grpc_method
from vertebra.extensions.grpc.status import (
    GrpcContext,
    GrpcError,
    GrpcMethodKind,
    GrpcMethodSpec,
    GrpcStatus,
)

__all__ = (
    "GrpcContext",
    "GrpcError",
    "GrpcMethodKind",
    "GrpcMethodSpec",
    "GrpcPlugin",
    "GrpcServiceRegistry",
    "GrpcStatus",
    "ProtobufSchemaGenerator",
    "create_embedding_grpc_service",
    "decode_lpm_frames",
    "encode_lpm_frame",
    "grpc_method",
    "percent_encode_grpc_message",
)
