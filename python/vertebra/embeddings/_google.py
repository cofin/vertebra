"""Google Cloud embedders for Vertex AI REST and Gemini gRPC."""

import asyncio
import base64
import inspect
import logging
import os
import threading
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import Any, ClassVar, Literal, Protocol
from urllib.parse import unquote

import msgspec

from vertebra._vertebra import (
    AsyncGcpTokenCache,
    GcpTokenSnapshot,
    GoogleCloudAuthError,
    SyncGcpTokenCache,
    VectorBatchView,
    VectorCache,
    VectorView,
    decode_gemini_embed_grpc_frame_to_batch,
    encode_gemini_embed_contents_grpc_frame,
    encode_gemini_embed_grpc_frame,
    gcp_http2_post_async,
)
from vertebra.embeddings._base import Embedder, EmbeddingError, MultimodalPart
from vertebra.embeddings._models import get_model_spec
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = ("GcpTokenCachePort", "GeminiEmbedder", "GrpcTransportCallable", "VertexEmbedder")

_logger = logging.getLogger(__name__)


class GcpTokenCachePort(Protocol):
    """Structural OAuth access-token cache port accepted by Google embedders."""

    def get_token(self) -> GcpTokenSnapshot | Awaitable[GcpTokenSnapshot]:
        """Return an OAuth access-token snapshot."""
        ...

    def invalidate(self, failed_generation: int, /) -> Any:
        """Invalidate a rejected token generation."""
        ...


GrpcTransportCallable = Callable[[str, dict[str, str], bytes], Awaitable[tuple[int, dict[str, str], bytes]]]


class _GoogleEmbedder(Embedder):
    """Shared base for Google Cloud Vertex AI and Gemini embedders."""

    DEFAULT_SCOPES: ClassVar[tuple[str, ...]] = ("https://www.googleapis.com/auth/cloud-platform",)

    def __init__(
        self,
        model: str = "gemini-embedding-001",
        *,
        dimensions: int = 768,
        endpoint: str,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | GcpTokenCachePort | None = None,
        target_service_account: str | None = None,
        quota_project_id: str | None = None,
        cache: VectorCache | None = None,
        max_batch_size: int = 64,
        max_batch_tokens: int = 16_384,
        coalesce_window_ms: float = 1.0,
        transport: GrpcTransportCallable | None = None,
        provider_label: str = "Google",
    ) -> None:
        """Initialize shared token cache normalization, transport, and per-loop micro-batching."""
        if getattr(self, "_initialized", False):
            return
        super().__init__(model=model, dimensions=dimensions, cache=cache)
        self._endpoint = endpoint.rstrip("/")
        self._token_cache: AsyncGcpTokenCache | GcpTokenCachePort | None = (
            token_cache.to_async() if isinstance(token_cache, SyncGcpTokenCache) else token_cache
        )
        self._target_service_account = target_service_account
        self._quota_project_id = quota_project_id
        self._max_batch_size = max(1, max_batch_size)
        self._max_batch_tokens = max(1, max_batch_tokens)
        self._coalesce_window_ms = max(0.0, coalesce_window_ms)
        self._transport = transport or self._default_http_transport
        self._provider_label = provider_label
        self._queues_lock = threading.Lock()
        self._queues: dict[asyncio.AbstractEventLoop, _LoopMicroBatchQueue] = {}

    @property
    def resource_model_name(self) -> str:
        """Return the canonical resource path for the model."""
        if self._model.startswith(("models/", "projects/")):
            return self._model
        return f"models/{self._model}"

    @staticmethod
    def _decode_error_snippet(body: bytes, *, limit: int = 256) -> str:
        """Decode an HTTP error response snippet safely for diagnostics."""
        if not body:
            return ""
        snippet = body[:limit].decode("utf-8", errors="replace").strip()
        return f": {snippet}" if snippet else ""

    @staticmethod
    def _validate_multimodal_part(part: MultimodalPart, *, allow_gcs: bool, provider: str) -> None:
        """Validate MultimodalPart payload fields before serialization."""
        if part.data is not None and part.uri is not None:
            raise ValueError("MultimodalPart cannot specify both data and uri")
        if part.uri is not None:
            if not part.uri.strip():
                raise ValueError("MultimodalPart uri must not be empty")
            if not allow_gcs and part.uri.startswith("gs://"):
                raise ValueError(f"{provider} does not support gs:// URIs; use VertexEmbedder for GCS media URIs")
        elif part.data is not None:
            if not part.data:
                raise ValueError("MultimodalPart data must not be empty")
        elif not part.text:
            raise ValueError("MultimodalPart must specify data, uri, or text")
        if (part.uri is not None or part.data is not None) and not part.mime_type.strip():
            raise ValueError("MultimodalPart mime_type must not be empty")

    def _prepare_multimodal_items[P](
        self,
        items: Sequence[MultimodalPart | str],
        *,
        allow_gcs: bool,
        make_text: Callable[[str], P],
        make_uri: Callable[[str, str], P],
        make_data: Callable[[str, bytes], P],
    ) -> tuple[list[list[P]], list[str]]:
        """Validate and convert multimodal inputs into provider-specific part lists and usage texts."""
        if not items:
            raise ValueError("items must not be empty")
        converted: list[list[P]] = []
        usage_texts: list[str] = []
        for item in items:
            if isinstance(item, str):
                converted.append([make_text(item)])
                usage_texts.append(item)
                continue
            self._validate_multimodal_part(item, allow_gcs=allow_gcs, provider=self._provider_label)
            parts: list[P] = []
            if item.uri is not None:
                parts.append(make_uri(item.mime_type, item.uri))
            elif item.data is not None:
                parts.append(make_data(item.mime_type, item.data))
            if item.text:
                parts.append(make_text(item.text))
                usage_texts.append(item.text)
            converted.append(parts)
        return converted, usage_texts

    @staticmethod
    def _cancel_pending_items(items: Iterable["_PendingMicroBatchItem"]) -> None:
        """Cancel all unfinished futures in `items`."""
        for item in items:
            if not item.future.done():
                item.future.cancel()

    def _validate_single_request(self, text: str, *, task: str, title: str | None) -> None:
        """Hook for subclasses to validate per-request task/title constraints before queuing."""
        _ = (text, task, title)

    async def _embed_single_impl(self, text: str, *, task: str = "query", title: str | None = None) -> VectorView:
        """Coalesce concurrent singular embedding calls per running event loop."""
        self._validate_single_request(text, task=task, title=title)
        if self._coalesce_window_ms <= 0.0:
            batch = await self._embed_batch_impl([text], task=task, titles=[title])
            self._record_usage((text,))
            return batch[0]

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[VectorView] = loop.create_future()
        pending_item = _PendingMicroBatchItem(
            text=text, task=task, title=title, estimated_tokens=max(1, len(text) // 4), future=fut
        )
        with self._queues_lock:
            queue = self._queues.get(loop)
            if len(self._queues) > (0 if queue is None else 1):
                for closed_loop in [ex for ex in self._queues if ex is not loop and ex.is_closed()]:
                    self._queues.pop(closed_loop, None)
            if queue is None:
                queue = _LoopMicroBatchQueue()
                self._queues[loop] = queue
            bucket = queue.by_task.get(task)
            if bucket is None:
                bucket = deque()
                queue.by_task[task] = bucket
            bucket.append(pending_item)
            start_drain = queue.flush_task is None or queue.flush_task.done()
        if start_drain:
            queue.flush_task = loop.create_task(self._drain_micro_batches(loop, queue))
        result = await fut
        self._record_usage((text,))
        return result

    def _pop_pending_chunk(self, queue: "_LoopMicroBatchQueue") -> "tuple[str, list[_PendingMicroBatchItem]] | None":
        """Pop one task-consistent, token-budgeted chunk from `queue.by_task` in O(chunk) time."""
        with self._queues_lock:
            if not queue.by_task:
                return None
            active_task = next(iter(queue.by_task))
            bucket = queue.by_task[active_task]
            chunk: list[_PendingMicroBatchItem] = []
            token_sum = 0
            while bucket and len(chunk) < self._max_batch_size:
                candidate = bucket[0]
                if chunk and token_sum + candidate.estimated_tokens > self._max_batch_tokens:
                    break
                token_sum += candidate.estimated_tokens
                chunk.append(bucket.popleft())
            if not bucket:
                del queue.by_task[active_task]
            elif len(queue.by_task) > 1:
                queue.by_task[active_task] = queue.by_task.pop(active_task)
            return (active_task, chunk)

    async def _drain_micro_batches(self, loop: asyncio.AbstractEventLoop, queue: "_LoopMicroBatchQueue") -> None:
        """Wait for the coalesce window and dispatch pending items for a single event loop."""
        try:
            if self._coalesce_window_ms > 0.0:
                await asyncio.sleep(self._coalesce_window_ms / 1000.0)
            while (popped := self._pop_pending_chunk(queue)) is not None:
                active_task, current_chunk = popped
                try:
                    batch = await self._embed_batch_impl(
                        [item.text for item in current_chunk],
                        task=active_task,
                        titles=[item.title for item in current_chunk],
                    )
                    for row_idx, item in enumerate(current_chunk):
                        if not item.future.done():
                            item.future.set_result(batch[row_idx])
                except asyncio.CancelledError:
                    self._cancel_pending_items(current_chunk)
                    raise
                except Exception as exc:
                    _logger.debug("Google embedding batch failed; propagating to futures", exc_info=True)
                    for item in current_chunk:
                        if not item.future.done():
                            item.future.set_exception(exc)
        except asyncio.CancelledError:
            with self._queues_lock:
                remaining = [item for bucket in queue.by_task.values() for item in bucket]
                queue.by_task.clear()
            self._cancel_pending_items(remaining)
            raise
        finally:
            with self._queues_lock:
                reschedule = bool(queue.by_task) and not loop.is_closed()
                if not reschedule:
                    queue.flush_task = None
                    if self._queues.get(loop) is queue:
                        self._queues.pop(loop, None)
            if reschedule:
                queue.flush_task = loop.create_task(self._drain_micro_batches(loop, queue))

    def _ensure_token_cache(self) -> AsyncGcpTokenCache | GcpTokenCachePort:
        """Lazily initialize the default AsyncGcpTokenCache using canonical ADC precedence."""
        if self._token_cache is None:
            opts = {
                k: v
                for k, v in (
                    ("target_service_account", self._target_service_account),
                    ("quota_project_id", self._quota_project_id),
                )
                if v
            }
            try:
                self._token_cache = AsyncGcpTokenCache(opts, self.DEFAULT_SCOPES)
            except ValueError as exc:
                raise ImproperConfigurationError(
                    f"{self._provider_label} failed to resolve GCP credentials from ADC: {exc}"
                ) from exc
        return self._token_cache

    def _build_auth_headers(self, token: str, quota_project: str | None) -> dict[str, str]:
        """Construct Bearer authorization and optional quota-project headers."""
        headers = {"authorization": f"Bearer {token}"}
        if effective_quota := (self._quota_project_id or quota_project):
            headers["x-goog-user-project"] = effective_quota
        return headers

    def _check_response_status(self, status: int, resp_headers: dict[str, str], resp_body: bytes) -> dict[str, str]:
        """Validate HTTP and optional gRPC status headers, raising `EmbeddingError` on failure."""
        normalized_headers = {k.lower(): v for k, v in resp_headers.items()}
        if status != 200:
            raise EmbeddingError(
                f"{self._provider_label} embedding request failed with HTTP {status}{self._decode_error_snippet(resp_body)}"
            )
        grpc_status = normalized_headers.get("grpc-status")
        if grpc_status is not None and grpc_status != "0":
            msg = unquote(normalized_headers.get("grpc-message", "unknown gRPC error"))
            raise EmbeddingError(f"{self._provider_label} embedding gRPC status {grpc_status}: {msg}")
        return normalized_headers

    async def _acquire_token_snapshot(self, cache: AsyncGcpTokenCache | GcpTokenCachePort) -> GcpTokenSnapshot:
        """Fetch an OAuth token snapshot, translating credential resolution errors to `ImproperConfigurationError`."""
        try:
            raw_snap = cache.get_token()
            return await raw_snap if inspect.isawaitable(raw_snap) else raw_snap
        except (ValueError, GoogleCloudAuthError) as exc:
            raise ImproperConfigurationError(
                f"{self._provider_label} failed to resolve GCP credentials from ADC: {exc}"
            ) from exc

    async def _post_authorized(self, url: str, headers: dict[str, str], body: bytes) -> tuple[dict[str, str], bytes]:
        """Send an authorized POST request with single-flight token refresh retry on HTTP 401 / gRPC 16."""
        cache = self._ensure_token_cache()
        resp_headers: dict[str, str] = {}
        status, resp_body = 0, b""
        for attempt in (0, 1):
            snap = await self._acquire_token_snapshot(cache)
            req_headers = {**headers, **self._build_auth_headers(snap.access_token, snap.quota_project_id)}
            status, resp_headers, resp_body = await self._transport(url, req_headers, body)
            grpc_status = next((v for k, v in resp_headers.items() if k.lower() == "grpc-status"), None)
            if (status != 401 and not (status == 200 and grpc_status == "16")) or attempt == 1:
                break
            cache.invalidate(snap.generation)
        return (self._check_response_status(status, resp_headers, resp_body), resp_body)

    @staticmethod
    def _require_rows(batch: VectorBatchView, expected: int, provider: str) -> VectorBatchView:
        """Verify returned row count matches input item count, raising `EmbeddingError` on mismatch."""
        if batch.count != expected:
            raise EmbeddingError(f"{provider} returned {batch.count} embedding vectors, expected {expected}")
        return batch

    @staticmethod
    async def _default_http_transport(
        url: str, headers: dict[str, str], body: bytes
    ) -> tuple[int, dict[str, str], bytes]:
        """Execute a connection-pooled HTTP/2 POST via the native Rust transport."""
        return await gcp_http2_post_async(url, headers, body)


class VertexEmbedder(_GoogleEmbedder):
    """Google Cloud Vertex AI v1 REST embedder for `:predict` and `:embedContent` endpoints."""

    def __init__(
        self,
        model: str = "gemini-embedding-001",
        *,
        dimensions: int = 768,
        project: str | None = None,
        location: str = "us-central1",
        endpoint: str | None = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | GcpTokenCachePort | None = None,
        target_service_account: str | None = None,
        quota_project_id: str | None = None,
        cache: VectorCache | None = None,
        max_batch_size: int = 64,
        max_batch_tokens: int = 16_384,
        coalesce_window_ms: float = 1.0,
        max_concurrent_requests: int = 8,
        auto_truncate: bool = False,
        transport: GrpcTransportCallable | None = None,
    ) -> None:
        """Initialize the Vertex AI REST embedder without eager network I/O."""
        if getattr(self, "_initialized", False):
            return
        if endpoint is not None:
            resolved_endpoint = endpoint
        elif location == "global":
            resolved_endpoint = "https://aiplatform.googleapis.com"
        else:
            resolved_endpoint = f"https://{location}-aiplatform.googleapis.com"
        super().__init__(
            model=model,
            dimensions=dimensions,
            endpoint=resolved_endpoint,
            token_cache=token_cache,
            target_service_account=target_service_account,
            quota_project_id=quota_project_id,
            cache=cache,
            max_batch_size=max_batch_size,
            max_batch_tokens=max_batch_tokens,
            coalesce_window_ms=coalesce_window_ms,
            transport=transport,
            provider_label="VertexEmbedder",
        )
        self._project = project or os.environ.get("GOOGLE_CLOUD_PROJECT") or os.environ.get("GCP_PROJECT") or ""
        self._location = location
        self._max_concurrent_requests = max(1, max_concurrent_requests)
        self._auto_truncate = bool(auto_truncate)

    @property
    def project(self) -> str:
        """Return the configured Google Cloud project ID."""
        return self._project

    @property
    def location(self) -> str:
        """Return the configured Google Cloud region."""
        return self._location

    async def embed_multimodal(
        self,
        items: Sequence[MultimodalPart | str],
        *,
        task: str = "document",
    ) -> VectorBatchView:
        """Embed multimodal parts (`inlineData`, `fileData` including `gs://`, `text`) via Vertex `:embedContent`."""
        spec = get_model_spec(self._short_model_name())
        if spec is not None and spec.vertex_method != "embed_content":
            raise ValueError(
                f"VertexEmbedder.embed_multimodal requires an embedContent model such as gemini-embedding-2, "
                f"got {self._model!r}"
            )
        if not items:
            raise ValueError("items must not be empty")
        api_task = self._resolve_task_type(task)
        _ = self._require_project()
        item_parts: list[list[dict[str, Any]]]
        item_parts, usage_texts = self._prepare_multimodal_items(
            items,
            allow_gcs=True,
            make_text=lambda text: {"text": text},
            make_uri=lambda mime, uri: {"fileData": {"mimeType": mime, "fileUri": uri}},
            make_data=lambda mime, data: {
                "inlineData": {"mimeType": mime, "data": base64.b64encode(data).decode("ascii")}
            },
        )
        rows = await self._run_embed_content_batch(item_parts, api_task=api_task)
        batch = self._require_rows(VectorBatchView.from_f32_rows(rows, normalize=True), len(items), "VertexEmbedder")
        self._record_usage(usage_texts)
        return batch

    def _require_project(self) -> str:
        """Return configured GCP project ID or raise `ImproperConfigurationError`."""
        if not self._project:
            raise ImproperConfigurationError(
                "VertexEmbedder requires a Google Cloud project (pass project=... or set GOOGLE_CLOUD_PROJECT)"
            )
        return self._project

    def _short_model_name(self) -> str:
        """Return the bare model identifier stripped of resource prefixes."""
        return self._model.rsplit("/", 1)[-1]

    def _vertex_model_spec(self) -> tuple[Literal["predict", "embed_content"], int]:
        """Resolve Vertex AI method and max instances per request from `MODEL_CATALOG`."""
        spec = get_model_spec(self._short_model_name())
        if spec is None:
            return ("predict", 1)
        return (spec.vertex_method, max(1, spec.max_instances_per_request))

    def _vertex_url(self, rpc_method: str) -> str:
        """Build the Vertex AI v1 REST publisher model endpoint URL."""
        project = self._require_project()
        if self._model.startswith("projects/"):
            return f"{self._endpoint}/v1/{self._model}:{rpc_method}"
        return (
            f"{self._endpoint}/v1/projects/{project}/locations/{self._location}"
            f"/publishers/google/models/{self._short_model_name()}:{rpc_method}"
        )

    @staticmethod
    def _resolve_task_type(task: str) -> str:
        """Map canonical `EmbeddingTask` names to Vertex AI task_type enum strings."""
        mapped = _VERTEX_TASK_MAP.get(task.strip().lower())
        if mapped is None:
            raise ValueError(f"unsupported embedding task {task!r}")
        return mapped

    @staticmethod
    def _validate_titles(task: str, titles: Sequence[str | None] | None) -> None:
        """Enforce Vertex rule that titles are only valid with document embedding tasks."""
        if (
            titles is not None
            and any(title is not None for title in titles)
            and task not in ("document", "search_document", "retrieval_document")
        ):
            raise ValueError("titles are only supported for 'document' or 'search_document' tasks")

    def _validate_single_request(self, text: str, *, task: str, title: str | None) -> None:
        """Validate task and title before entering micro-batch queueing."""
        _ = text
        self._resolve_task_type(task)
        if title is not None:
            self._validate_titles(task, (title,))

    def _validate_vector_row(self, values: Any) -> list[float]:
        """Verify returned vector payload is a list of length `self._dimensions`."""
        if not isinstance(values, list):
            raise EmbeddingError("VertexEmbedder response missing embedding values list")
        if len(values) != self._dimensions:
            raise EmbeddingError(f"VertexEmbedder returned {len(values)} dimensions, expected {self._dimensions}")
        return [float(v) for v in values]

    async def _post_vertex_json(self, url: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Serialize a Vertex JSON request body, dispatch with auth/401 retry, and decode JSON."""
        body = encode_json_bytes(payload)
        _, resp_body = await self._post_authorized(url, {"content-type": "application/json"}, body)
        try:
            decoded = decode_json(resp_body)
        except msgspec.DecodeError as exc:
            raise EmbeddingError(f"VertexEmbedder received invalid JSON response: {exc}") from exc
        if not isinstance(decoded, dict):
            raise EmbeddingError("VertexEmbedder response JSON must be an object")
        return decoded

    async def _run_bounded[ItemT, ResultT](
        self,
        items: Sequence[ItemT],
        worker: Callable[[int, ItemT], Awaitable[ResultT]],
    ) -> list[ResultT]:
        """Run `worker(idx, item)` over `items` with bounded concurrency, preserving input order."""
        results: list[ResultT | None] = [None] * len(items)
        semaphore = asyncio.Semaphore(self._max_concurrent_requests)

        async def _guarded(idx: int, item: ItemT) -> None:
            async with semaphore:
                results[idx] = await worker(idx, item)

        try:
            async with TaskGroup() as tg:
                for idx, item in enumerate(items):
                    tg.start_soon(_guarded, idx, item)
        except* Exception as eg:
            raise eg.exceptions[0] from eg
        return [res for res in results if res is not None]

    async def _run_predict_batch(
        self,
        texts: list[str],
        *,
        api_task: str,
        titles: list[str | None],
        max_instances: int,
    ) -> list[list[float]]:
        """Chunk texts by instance limit and 20k token budget and dispatch `:predict` concurrently."""
        url = self._vertex_url("predict")
        chunks: list[list[dict[str, Any]]] = []
        current_chunk: list[dict[str, Any]] = []
        current_tokens = 0
        for idx, text in enumerate(texts):
            est_tokens = max(1, len(text) // 4)
            if current_chunk and (
                len(current_chunk) >= max_instances or current_tokens + est_tokens > _PREDICT_MAX_ESTIMATED_TOKENS
            ):
                chunks.append(current_chunk)
                current_chunk, current_tokens = [], 0
            instance: dict[str, Any] = {"content": text, "task_type": api_task}
            if titles[idx]:
                instance["title"] = titles[idx]
            current_chunk.append(instance)
            current_tokens += est_tokens
        if current_chunk:
            chunks.append(current_chunk)

        parameters: dict[str, Any] = {"outputDimensionality": self._dimensions, "autoTruncate": self._auto_truncate}

        async def _send_chunk(_idx: int, instances: list[dict[str, Any]]) -> list[list[float]]:
            resp = await self._post_vertex_json(url, {"instances": instances, "parameters": parameters})
            predictions = resp.get("predictions")
            if not isinstance(predictions, list) or len(predictions) != len(instances):
                got = len(predictions) if isinstance(predictions, list) else "missing"
                raise EmbeddingError(f"VertexEmbedder :predict returned {got} predictions, expected {len(instances)}")
            return [
                self._validate_vector_row(
                    emb.get("values") if isinstance(emb := pred.get("embeddings"), dict) else None
                )
                if isinstance(pred, dict)
                else self._validate_vector_row(None)
                for pred in predictions
            ]

        chunk_rows = await self._run_bounded(chunks, _send_chunk)
        return [row for rows in chunk_rows for row in rows]

    async def _run_embed_content_batch(
        self,
        item_parts: list[list[dict[str, Any]]],
        *,
        api_task: str,
        titles: Sequence[str | None] | None = None,
    ) -> list[list[float]]:
        """Dispatch per-item Vertex AI `:embedContent` JSON requests with bounded concurrency."""
        url = self._vertex_url("embedContent")

        async def _send_item(item_idx: int, parts: list[dict[str, Any]]) -> list[float]:
            payload: dict[str, Any] = {
                "content": {"role": "user", "parts": parts},
                "taskType": api_task,
                "outputDimensionality": self._dimensions,
                "autoTruncate": self._auto_truncate,
            }
            if titles is not None and titles[item_idx]:
                payload["title"] = titles[item_idx]
            resp = await self._post_vertex_json(url, payload)
            emb_obj = resp.get("embedding")
            return self._validate_vector_row(emb_obj.get("values") if isinstance(emb_obj, dict) else None)

        return await self._run_bounded(item_parts, _send_item)

    async def _embed_batch_impl(
        self,
        texts: list[str],
        *,
        task: str = "document",
        titles: list[str | None] | None = None,
    ) -> VectorBatchView:
        """Dispatch text embeddings over Vertex AI v1 REST `:predict` or `:embedContent`."""
        api_task = self._resolve_task_type(task)
        title_list: list[str | None] = list(titles) if titles is not None else [None] * len(texts)
        if len(title_list) != len(texts):
            raise ValueError("titles length must match texts length")
        self._validate_titles(task, title_list)
        _ = self._require_project()

        method, max_instances = self._vertex_model_spec()
        if method == "embed_content":
            rows = await self._run_embed_content_batch(
                [[{"text": text}] for text in texts], api_task=api_task, titles=title_list
            )
        else:
            rows = await self._run_predict_batch(
                texts, api_task=api_task, titles=title_list, max_instances=max_instances
            )
        return self._require_rows(VectorBatchView.from_f32_rows(rows, normalize=True), len(texts), "VertexEmbedder")


class GeminiEmbedder(_GoogleEmbedder):
    """Gemini Developer API gRPC embedder supporting text and native multimodal protobuf parts."""

    DEFAULT_SCOPES: ClassVar[tuple[str, ...]] = (
        "https://www.googleapis.com/auth/generative-language",
        "https://www.googleapis.com/auth/cloud-platform",
    )

    def __init__(
        self,
        model: str = "gemini-embedding-001",
        *,
        dimensions: int = 768,
        api_key: str | None = None,
        endpoint: str = "https://generativelanguage.googleapis.com",
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | GcpTokenCachePort | None = None,
        target_service_account: str | None = None,
        quota_project_id: str | None = None,
        cache: VectorCache | None = None,
        max_batch_size: int = 64,
        max_batch_tokens: int = 16_384,
        coalesce_window_ms: float = 1.0,
        transport: GrpcTransportCallable | None = None,
    ) -> None:
        """Initialize the Gemini embedder with API key or ADC authentication."""
        if getattr(self, "_initialized", False):
            return
        super().__init__(
            model=model,
            dimensions=dimensions,
            endpoint=endpoint,
            token_cache=token_cache,
            target_service_account=target_service_account,
            quota_project_id=quota_project_id,
            cache=cache,
            max_batch_size=max_batch_size,
            max_batch_tokens=max_batch_tokens,
            coalesce_window_ms=coalesce_window_ms,
            transport=transport,
            provider_label="GeminiEmbedder",
        )
        self._api_key = api_key or os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")

    async def embed_multimodal(
        self,
        items: Sequence[MultimodalPart | str],
        *,
        task: str = "document",
    ) -> VectorBatchView:
        """Embed multimodal parts (`inline_data` raw bytes, `file_data` HTTPS URI, text) via Gemini protobuf."""
        contents: Sequence[Sequence[tuple[Literal["text", "inline_data", "file_data"], str, str | bytes]]]
        contents, usage_texts = self._prepare_multimodal_items(
            items,
            allow_gcs=False,
            make_text=lambda text: ("text", "", text),
            make_uri=lambda mime, uri: ("file_data", mime, uri),
            make_data=lambda mime, data: ("inline_data", mime, data),
        )
        grpc_frame = encode_gemini_embed_contents_grpc_frame(
            self.resource_model_name, contents, task=task, output_dimensionality=self._dimensions
        )
        batch = self._require_rows(await self._dispatch_gemini(grpc_frame), len(items), "GeminiEmbedder")
        self._record_usage(usage_texts)
        return batch

    async def _dispatch_gemini(self, frame: bytes) -> VectorBatchView:
        """Send a gRPC `BatchEmbedContents` frame via API key or ADC retry and decode results."""
        url = f"{self._endpoint}/google.ai.generativelanguage.v1beta.GenerativeService/BatchEmbedContents"
        headers = {"content-type": "application/grpc", "te": "trailers"}
        if self._api_key:
            status, resp_headers, resp_body = await self._transport(
                url, {**headers, "x-goog-api-key": self._api_key}, frame
            )
            self._check_response_status(status, resp_headers, resp_body)
        else:
            _, resp_body = await self._post_authorized(url, headers, frame)
        try:
            return decode_gemini_embed_grpc_frame_to_batch(resp_body, dimensions=self._dimensions, normalize=True)
        except ValueError as exc:
            raise EmbeddingError(f"GeminiEmbedder failed to decode gRPC response: {exc}") from exc

    async def _embed_batch_impl(
        self,
        texts: list[str],
        *,
        task: str = "document",
        titles: list[str | None] | None = None,
    ) -> VectorBatchView:
        """Encode texts into a `BatchEmbedContents` gRPC frame, dispatch, and validate row count."""
        grpc_frame = encode_gemini_embed_grpc_frame(
            self.resource_model_name, texts, task=task, titles=titles, output_dimensionality=self._dimensions
        )
        return self._require_rows(await self._dispatch_gemini(grpc_frame), len(texts), "GeminiEmbedder")


class _PendingMicroBatchItem(msgspec.Struct):
    """Queued singular embedding request waiting in an event-loop micro-batch queue."""

    text: str
    task: str
    title: str | None
    estimated_tokens: int
    future: asyncio.Future[VectorView]


class _LoopMicroBatchQueue(msgspec.Struct):
    """Per-event-loop task-bucketed micro-batch queue and active drain task."""

    by_task: dict[str, deque[_PendingMicroBatchItem]] = msgspec.field(default_factory=dict)
    flush_task: asyncio.Task[None] | None = None


_VERTEX_TASK_MAP: dict[str, str] = {
    "query": "RETRIEVAL_QUERY",
    "search_query": "RETRIEVAL_QUERY",
    "retrieval_query": "RETRIEVAL_QUERY",
    "document": "RETRIEVAL_DOCUMENT",
    "search_document": "RETRIEVAL_DOCUMENT",
    "retrieval_document": "RETRIEVAL_DOCUMENT",
    "qa": "QUESTION_ANSWERING",
    "question_answering": "QUESTION_ANSWERING",
    "fact": "FACT_VERIFICATION",
    "fact_verification": "FACT_VERIFICATION",
    "classification": "CLASSIFICATION",
    "clustering": "CLUSTERING",
    "semantic_similarity": "SEMANTIC_SIMILARITY",
    "code_retrieval": "CODE_RETRIEVAL_QUERY",
}

_PREDICT_MAX_ESTIMATED_TOKENS = 20_000
