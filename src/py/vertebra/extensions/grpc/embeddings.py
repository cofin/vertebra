"""gRPC service factory for remote Vertebra embedders."""

from vertebra._vertebra import encode_gemini_embed_grpc_response_frame
from vertebra.embeddings import Embedder, RemoteEmbedRequest, RemoteEmbedResponse
from vertebra.extensions.grpc.registry import GrpcServiceRegistry, grpc_method

__all__ = ("create_embedding_grpc_service",)


def create_embedding_grpc_service(embedder: Embedder) -> GrpcServiceRegistry:
    """Create a `GrpcServiceRegistry` exposing `/vertebra.EmbeddingService/BatchEmbed`."""
    registry = GrpcServiceRegistry()

    @grpc_method(service="EmbeddingService", package="vertebra", name="BatchEmbed")
    async def batch_embed(req: RemoteEmbedRequest) -> RemoteEmbedResponse:
        batch = await embedder.embed_many(req.texts, task=req.task, titles=req.titles)
        if req.dimensions > 0 and req.dimensions < batch.dimensions:
            batch = batch.truncate(req.dimensions, normalize=True)
        packed_frame = encode_gemini_embed_grpc_response_frame(batch)
        return RemoteEmbedResponse(
            packed_frame=packed_frame,
            count=batch.count,
            dimensions=batch.dimensions,
        )

    registry.register(batch_embed)
    return registry
