"""Base Embedder interface, default Google Vertex factory, VectorCache integration, and GenAI telemetry."""

import asyncio
import sys
import threading
from collections.abc import Awaitable, Mapping, Sequence
from typing import Any, Literal, cast

import msgspec

from vertebra._vertebra import ArrowCursor, SimilarityMatch, VectorBatchView, VectorCache, VectorView
from vertebra.telemetry.genai import GenAiUsage
from vertebra.typing import VertebraError
from vertebra.utils.concurrency import create_event_loop, run_async
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "Embedder",
    "EmbeddingError",
    "EmbeddingTask",
    "MultimodalPart",
    "SimilarityMatch",
    "VectorBatchView",
    "VectorCache",
    "VectorView",
)

EmbeddingTask = Literal[
    "query",
    "document",
    "search_query",
    "search_document",
    "question_answering",
    "fact_verification",
    "classification",
    "clustering",
    "semantic_similarity",
    "code_retrieval",
]


class EmbeddingError(VertebraError, RuntimeError):
    """Raised when an embedding provider returns no usable vector for a requested text."""


class MultimodalPart(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Multimodal content part (inline bytes, GCS/HTTPS URI, or UTF-8 text) for Gemini Embedding 2."""

    mime_type: str = "text/plain"
    data: bytes | None = None
    uri: str | None = None
    text: str | None = None


class Embedder:
    """Base embedding provider with zero-copy PEP 3118 `VectorView` / `VectorBatchView` outputs.

    Instantiating `Embedder()` directly returns a `VertexEmbedder("gemini-embedding-001", dimensions=768)`
    by default. Subclasses inherit `VectorCache` deduplication, `embed_arrow`, `similarity_search`,
    and OpenTelemetry `GenAiUsage` accounting.
    """

    _sync_portal_lock = threading.Lock()
    _sync_portal_loop: asyncio.AbstractEventLoop | None = None
    _sync_portal_thread: threading.Thread | None = None

    def __new__(cls, model: str = "gemini-embedding-001", *, dimensions: int = 768, **kwargs: Any) -> "Embedder":
        """Return a default `VertexEmbedder` when `Embedder(...)` is called directly."""
        _ = (model, dimensions, kwargs)
        if cls is Embedder:
            return cast("Embedder", object.__new__(ensure_module("vertebra.embeddings._google").VertexEmbedder))
        return super().__new__(cls)

    def __init__(
        self, model: str = "gemini-embedding-001", *, dimensions: int = 768, cache: VectorCache | None = None
    ) -> None:
        """Initialize the base embedder model name, output dimensions, and optional SHM VectorCache."""
        if getattr(self, "_initialized", False):
            return
        if dimensions <= 0:
            raise ValueError(f"dimensions must be > 0, got {dimensions}")
        self._model = model
        self._dimensions = dimensions
        self._cache = cache
        self._last_usage: GenAiUsage | None = None
        self._initialized = True

    @property
    def model(self) -> str:
        """Return the configured embedding model identifier."""
        return self._model

    @property
    def dimensions(self) -> int:
        """Return the output vector dimensionality."""
        return self._dimensions

    @property
    def cache(self) -> VectorCache | None:
        """Return the optional shared-memory seqlock `VectorCache`."""
        return self._cache

    @property
    def last_usage(self) -> GenAiUsage | None:
        """Return the most recent OpenTelemetry `GenAiUsage` snapshot."""
        return self._last_usage

    async def embed_query(self, text: str) -> VectorView:
        """Embed a singular search query and return a zero-copy PEP 3118 `VectorView`."""
        return await self._embed_cached_single(text, task="query")

    def embed_query_sync(self, text: str) -> VectorView:
        """Synchronously embed a singular search query."""
        return self._run_sync(self.embed_query(text))

    async def embed_document(self, text: str, *, title: str | None = None) -> VectorView:
        """Embed a singular document (with optional title) and return a `VectorView`."""
        return await self._embed_cached_single(text, task="document", title=title)

    def embed_document_sync(self, text: str, *, title: str | None = None) -> VectorView:
        """Synchronously embed a singular document."""
        return self._run_sync(self.embed_document(text, title=title))

    async def embed_many(
        self,
        texts: Sequence[str],
        *,
        task: str = "document",
        titles: Sequence[str | None] | None = None,
    ) -> VectorBatchView:
        """Embed a batch of texts and return a contiguous 2D PEP 3118 `VectorBatchView`."""
        text_list = list(texts)
        if not text_list:
            raise ValueError("texts must not be empty")
        title_list: list[str | None] = list(titles) if titles is not None else [None] * len(text_list)
        if len(title_list) != len(text_list):
            raise ValueError("titles length must match texts length")
        if self._cache is None:
            batch = await self._embed_batch_impl(text_list, task=task, titles=title_list)
            self._record_usage(text_list)
            return batch

        lookup_keys = [f"{title_list[i]}|{t}" if title_list[i] else t for i, t in enumerate(text_list)]
        cached_hits: dict[int, VectorView] = {}
        miss_indices: list[int] = []
        miss_texts: list[str] = []
        miss_titles: list[str | None] = []
        cached_texts: list[str] = []
        for idx, item_text in enumerate(text_list):
            hit = self._cache.lookup(self._model, task, lookup_keys[idx])
            if hit is not None:
                cached_hits[idx] = hit
                cached_texts.append(item_text)
            else:
                miss_indices.append(idx)
                miss_texts.append(item_text)
                miss_titles.append(title_list[idx])

        if not miss_indices:
            self._record_usage(miss_texts, cached_texts=cached_texts)
            return self._assemble_vector_batch([cached_hits[idx] for idx in range(len(text_list))])
        if not cached_hits:
            batch = await self._embed_batch_impl(text_list, task=task, titles=title_list)
            self._record_usage(miss_texts, cached_texts=cached_texts)
            if batch.dimensions == self._cache.dimensions:
                for idx in range(len(text_list)):
                    self._cache.insert(self._model, task, lookup_keys[idx], batch[idx])
            return batch

        miss_batch = await self._embed_batch_impl(miss_texts, task=task, titles=miss_titles)
        self._record_usage(miss_texts, cached_texts=cached_texts)
        if miss_batch.dimensions == self._cache.dimensions:
            for offset, orig_idx in enumerate(miss_indices):
                self._cache.insert(self._model, task, lookup_keys[orig_idx], miss_batch[offset])
        miss_map = {orig_idx: miss_batch[offset] for offset, orig_idx in enumerate(miss_indices)}
        return self._assemble_vector_batch(
            [cached_hits[idx] if idx in cached_hits else miss_map[idx] for idx in range(len(text_list))]
        )

    def embed_many_sync(
        self,
        texts: Sequence[str],
        *,
        task: str = "document",
        titles: Sequence[str | None] | None = None,
    ) -> VectorBatchView:
        """Synchronously embed a batch of texts into a `VectorBatchView`."""
        return self._run_sync(self.embed_many(texts, task=task, titles=titles))

    async def embed_arrow(
        self,
        cursor_or_table: Any,
        *,
        text_column: str = "text",
        output_column: str = "embedding",
    ) -> ArrowCursor:
        """Extract `text_column` from an ArrowCursor, RecordBatch, or row sequence and return a SHM `ArrowCursor`."""
        texts = self._extract_texts_from_tabular(cursor_or_table, text_column)
        batch = await self.embed_many(texts, task="document")
        return batch.to_arrow_shm(column_name=output_column)

    def similarity_search(
        self,
        query: str | VectorView,
        candidates: VectorBatchView,
        *,
        top_k: int = 10,
        metric: str = "cosine",
    ) -> list[SimilarityMatch]:
        """Execute off-GIL SIMD top-k similarity search over a `VectorBatchView`."""
        query_vec = self.embed_query_sync(query) if isinstance(query, str) else query
        return candidates.top_k(query_vec, k=top_k, metric=metric)

    async def _embed_cached_single(self, text: str, *, task: str, title: str | None = None) -> VectorView:
        """Look up or compute a single vector and populate `VectorCache` on miss."""
        lookup_key = f"{title}|{text}" if title else text
        if self._cache is not None:
            cached = self._cache.lookup(self._model, task, lookup_key)
            if cached is not None:
                self._record_usage((), cached_texts=(text,))
                return cached
        vec = await self._embed_single_impl(text, task=task, title=title)
        if self._cache is not None and vec.dimensions == self._cache.dimensions:
            self._cache.insert(self._model, task, lookup_key, vec)
        return vec

    @staticmethod
    def _assemble_vector_batch(vectors: Sequence[VectorView]) -> VectorBatchView:
        """Assemble `VectorView` rows into a contiguous `VectorBatchView` without float boxing."""
        count = len(vectors)
        dims = vectors[0].dimensions
        row_bytes = dims * 4
        if all(vec.dtype == "float32" and vec.dimensions == dims and vec.nbytes == row_bytes for vec in vectors):
            buf = bytearray(count * row_bytes)
            for idx, vec in enumerate(vectors):
                start = idx * row_bytes
                with memoryview(vec) as mv, mv.cast("B") as byte_mv:
                    buf[start : start + row_bytes] = byte_mv
            if sys.byteorder == "little":
                return VectorBatchView.from_f32_bytes(buf, count, dims, normalize=False)
            with memoryview(buf) as buf_mv, buf_mv.cast("f") as f32_mv:
                return VectorBatchView.from_flat_f32(f32_mv, count, dims, normalize=False)
        return VectorBatchView.from_f32_rows([vec.to_list() for vec in vectors], normalize=False)

    async def _embed_single_impl(
        self,
        text: str,
        *,
        task: str = "query",
        title: str | None = None,
    ) -> VectorView:
        """Embed a single text item, defaulting to a 1-row `_embed_batch_impl` call."""
        batch = await self._embed_batch_impl([text], task=task, titles=[title])
        self._record_usage((text,))
        return batch[0]

    async def _embed_batch_impl(
        self,
        texts: list[str],
        *,
        task: str = "document",
        titles: list[str | None] | None = None,
    ) -> VectorBatchView:
        """Concrete subclass implementation for batch embedding."""
        raise NotImplementedError(f"{type(self).__name__} must implement _embed_batch_impl")

    def _record_usage(self, texts: Sequence[str], *, cached_texts: Sequence[str] = ()) -> GenAiUsage:
        """Estimate input token count and record a `GenAiUsage` telemetry snapshot."""
        usage = GenAiUsage(
            input_tokens=sum(max(1, len(t) // 4) for t in texts),
            output_tokens=0,
            thought_tokens=0,
            cached_input_tokens=sum(max(1, len(t) // 4) for t in cached_texts),
        )
        self._last_usage = usage
        return usage

    @staticmethod
    def _extract_texts_from_tabular(cursor_or_table: Any, text_column: str) -> list[str]:
        """Extract a list of strings from a column in an ArrowCursor, RecordBatch, Table, or sequence of dicts."""
        if hasattr(cursor_or_table, "to_pylist"):
            return [str(r[text_column]) for r in cursor_or_table.to_pylist()]
        if isinstance(cursor_or_table, Sequence) and not isinstance(cursor_or_table, (str, bytes)):
            return [str(item[text_column]) if isinstance(item, Mapping) else str(item) for item in cursor_or_table]
        raise TypeError(f"Unsupported tabular input type for embed_arrow: {type(cursor_or_table).__name__}")

    @classmethod
    def _run_sync[T](cls, coro: Awaitable[T]) -> T:
        """Execute an awaitable synchronously, bridging safely if an event loop is already running."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop is None:
            return cast("T", run_async(cast("Any", coro)))
        portal_loop = cls._ensure_sync_portal_loop()
        future = asyncio.run_coroutine_threadsafe(cast("Any", coro), portal_loop)
        return cast("T", future.result())

    @classmethod
    def _ensure_sync_portal_loop(cls) -> asyncio.AbstractEventLoop:
        """Return or start the persistent background event loop used for sync bridging."""
        with cls._sync_portal_lock:
            if (
                cls._sync_portal_loop is not None
                and cls._sync_portal_loop.is_running()
                and cls._sync_portal_thread is not None
                and cls._sync_portal_thread.is_alive()
            ):
                return cls._sync_portal_loop
            ready = threading.Event()
            holder: list[asyncio.AbstractEventLoop] = []

            def _runner() -> None:
                portal = create_event_loop()
                asyncio.set_event_loop(portal)
                holder.append(portal)
                ready.set()
                portal.run_forever()

            thread = threading.Thread(target=_runner, name="vertebra-embedder-sync-portal", daemon=True)
            thread.start()
            ready.wait()
            cls._sync_portal_loop, cls._sync_portal_thread = holder[0], thread
            return cls._sync_portal_loop
