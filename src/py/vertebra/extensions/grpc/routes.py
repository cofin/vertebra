"""Native routes that serve unary and server-streaming gRPC with HTTP/2 trailers."""

from vertebra.framework.routing.grpc import (
    GrpcStreamCall,
    GrpcUnaryCall,
    grpc_stream_route,
    grpc_unary_route,
)

__all__ = (
    "GrpcStreamCall",
    "GrpcUnaryCall",
    "grpc_stream_route",
    "grpc_unary_route",
)
