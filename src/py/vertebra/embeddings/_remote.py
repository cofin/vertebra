"""Remote cluster gRPC embedder."""

import threading
import urllib.parse
from typing import TYPE_CHECKING

import msgspec

from vertebra._vertebra import (
    AsyncGcpIdTokenCache,
    AsyncHttpClient,
    SyncGcpIdTokenCache,
    VectorBatchView,
    VectorCache,
    decode_gemini_embed_grpc_frame_to_batch,
)
from vertebra.embeddings._base import Embedder, EmbeddingError
from vertebra.utils.grpc import decode_lpm_frames, encode_lpm_frame
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from vertebra.embeddings._google import GrpcTransportCallable

__all__ = ("RemoteEmbedRequest", "RemoteEmbedResponse", "RemoteEmbedder")


class RemoteEmbedRequest(msgspec.Struct, frozen=True):
    """Wire request struct for `/vertebra.EmbeddingService/BatchEmbed`."""

    model: str
    texts: list[str]
    task: str = "document"
    titles: list[str | None] | None = None
    dimensions: int = 768


class RemoteEmbedResponse(msgspec.Struct, frozen=True, gc=False):
    """Wire response struct carrying a packed-float Protobuf v3 `VectorSlab` frame."""

    packed_frame: bytes
    count: int
    dimensions: int


class RemoteEmbedder(Embedder):
    """Cluster-wide remote gRPC embedder connecting to a `create_embedding_grpc_service` endpoint."""

    def __init__(
        self,
        endpoint: str = "http://127.0.0.1:8000",
        model: str = "gemini-embedding-001",
        *,
        dimensions: int = 768,
        bearer_token: str | None = None,
        id_token_cache: SyncGcpIdTokenCache | AsyncGcpIdTokenCache | None = None,
        audience: str | None = None,
        cache: VectorCache | None = None,
        transport: "GrpcTransportCallable | None" = None,
    ) -> None:
        """Initialize the remote cluster gRPC embedder."""
        if bearer_token is not None and id_token_cache is not None:
            raise ValueError("bearer_token and id_token_cache are mutually exclusive")
        if audience is not None and id_token_cache is None:
            raise ValueError("audience requires id_token_cache")
        super().__init__(model=model, dimensions=dimensions, cache=cache)
        self._endpoint = endpoint.rstrip("/")
        self._bearer_token = bearer_token
        self._id_token_cache: AsyncGcpIdTokenCache | None = (
            id_token_cache.to_async() if isinstance(id_token_cache, SyncGcpIdTokenCache) else id_token_cache
        )
        self._audience: str | None = None
        if self._id_token_cache is not None:
            if audience is not None:
                cleaned = audience.strip()
                if not cleaned:
                    raise ValueError("audience must not be empty")
                self._audience = cleaned
            else:
                parsed = urllib.parse.urlsplit(endpoint)
                if not parsed.scheme or not parsed.netloc:
                    raise ValueError(
                        f"cannot derive ID token audience from endpoint {endpoint!r}: missing scheme or host"
                    )
                self._audience = f"{parsed.scheme}://{parsed.netloc}"
        self._http_client: AsyncHttpClient | None = None
        self._http_client_lock = threading.Lock()
        self._transport = transport or self._default_http_transport

    def _get_http_client(self, url: str) -> AsyncHttpClient:
        """Lazily create and return the instance-level pooled `AsyncHttpClient`."""
        client = self._http_client
        if client is not None and not client.closed:
            return client
        with self._http_client_lock:
            client = self._http_client
            if client is None or client.closed:
                host = (urllib.parse.urlsplit(url).hostname or "").lower()
                client = AsyncHttpClient(trust_env=host not in {"127.0.0.1", "localhost", "::1"}, timeout_s=30.0)
                self._http_client = client
            return client

    def close(self) -> None:
        """Close the pooled HTTP client if initialized."""
        with self._http_client_lock:
            client = self._http_client
            self._http_client = None
        if client is not None and not client.closed:
            client.close()

    async def aclose(self) -> None:
        """Asynchronously close the pooled HTTP client if initialized."""
        self.close()

    async def _embed_batch_impl(
        self,
        texts: list[str],
        *,
        task: str = "document",
        titles: list[str | None] | None = None,
    ) -> VectorBatchView:
        """Send a `/vertebra.EmbeddingService/BatchEmbed` RPC and decode into a `VectorBatchView`."""
        req_msg = RemoteEmbedRequest(
            model=self._model, texts=texts, task=task, titles=titles, dimensions=self._dimensions
        )
        wire_body = encode_lpm_frame(encode_msgpack_bytes(req_msg))
        headers = {"content-type": "application/grpc+msgpack", "te": "trailers"}
        url = f"{self._endpoint}/vertebra.EmbeddingService/BatchEmbed"

        resp_headers: dict[str, str] = {}
        status, resp_body = 0, b""
        if self._id_token_cache is not None and self._audience is not None:
            audience = self._audience
            for attempt in (0, 1):
                snap = await self._id_token_cache.get_token(audience, force_refresh=False)
                status, resp_headers, resp_body = await self._transport(
                    url, {**headers, "authorization": f"Bearer {snap.id_token}"}, wire_body
                )
                if status != 401 or attempt == 1:
                    break
                self._id_token_cache.invalidate(audience, snap.generation)
        else:
            if self._bearer_token:
                headers["authorization"] = f"Bearer {self._bearer_token}"
            status, resp_headers, resp_body = await self._transport(url, headers, wire_body)

        normalized_headers = {k.lower(): v for k, v in resp_headers.items()}
        if status != 200:
            raise EmbeddingError(f"RemoteEmbedder HTTP status {status}")
        grpc_status = normalized_headers.get("grpc-status", "0")
        if grpc_status != "0":
            msg = normalized_headers.get("grpc-message", "unknown remote gRPC error")
            raise EmbeddingError(f"RemoteEmbedder gRPC status {grpc_status}: {msg}")

        frames = decode_lpm_frames(resp_body)
        if not frames:
            raise EmbeddingError("RemoteEmbedder received empty gRPC response frame list")
        resp_msg = decode_msgpack(frames[0], type=RemoteEmbedResponse)
        batch = decode_gemini_embed_grpc_frame_to_batch(
            resp_msg.packed_frame, dimensions=self._dimensions, normalize=True
        )
        if batch.count != len(texts):
            raise EmbeddingError(f"RemoteEmbedder returned {batch.count} embedding vectors, expected {len(texts)}")
        return batch

    async def _default_http_transport(
        self,
        url: str,
        headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        """Execute a pooled HTTP POST via `AsyncHttpClient` when no custom transport is supplied."""
        client = self._get_http_client(url)
        resp = await client.request("POST", url, headers=headers, body=body, timeout_s=30.0)
        return (resp.status, {k.lower(): v for k, v in resp.headers}, resp.content)
