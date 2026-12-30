"""Local shared-memory embedders: GemmaEmbedder, FastEmbedder, and StaticEmbedder."""

import contextlib
import inspect
import threading
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, cast

from vertebra._vertebra import (
    StaticTextEmbedder,
    VectorBatchView,
    VectorCache,
    VectorView,
    format_gemma_prompt,
)
from vertebra.embeddings._base import Embedder
from vertebra.embeddings._broker import (
    BackendFactory,
    BackendInferenceCallable,
    EmbeddingBroker,
    EmbeddingBrokerConfig,
)
from vertebra.embeddings._models import get_model_spec
from vertebra.utils.module_loader import ensure_module

__all__ = ("FastEmbedder", "GemmaEmbedder", "StaticEmbedder")

_FASTEMBED_BACKEND_TARGET = "vertebra.embeddings._local:FastEmbedder.build_backend"


class _BrokeredEmbedder(Embedder):
    """Shared base for local embedders backed by an `EmbeddingBroker`."""

    @property
    def broker(self) -> EmbeddingBroker:
        """Return the underlying `EmbeddingBroker`."""
        return self._broker

    def _init_broker(
        self,
        *,
        dimensions: int,
        broker: EmbeddingBroker | None,
        broker_config: EmbeddingBrokerConfig | None,
        backend_fn: BackendInferenceCallable | None,
        factory_options: dict[str, Any],
    ) -> None:
        """Bind or create the underlying `EmbeddingBroker`."""
        self._broker = broker or EmbeddingBroker(
            backend_fn=backend_fn,
            dimensions=dimensions,
            config=broker_config,
            backend_factory=BackendFactory(target=_FASTEMBED_BACKEND_TARGET, options=factory_options),
        )

    def _format_text(self, text: str, *, task: str, title: str | None) -> str:
        """Hook for subclasses to format input text prior to broker submission."""
        _ = (task, title)
        return text

    async def _embed_single_impl(self, text: str, *, task: str = "query", title: str | None = None) -> VectorView:
        """Format and submit a singular text to the `EmbeddingBroker`."""
        vector = await self._broker.submit_single(self._format_text(text, task=task, title=title))
        self._record_usage((text,))
        return vector

    async def _embed_batch_impl(
        self,
        texts: list[str],
        *,
        task: str = "document",
        titles: list[str | None] | None = None,
    ) -> VectorBatchView:
        """Format and submit a batch of texts to the `EmbeddingBroker`."""
        resolved_titles = titles if titles is not None else [None] * len(texts)
        formatted = [self._format_text(txt, task=task, title=resolved_titles[i]) for i, txt in enumerate(texts)]
        return await self._broker.submit_batch(formatted)


class GemmaEmbedder(_BrokeredEmbedder):
    """Local EmbeddingGemma / EmbeddingGemma 2 embedder with `fp16` overflow guard and `EmbeddingBroker` pooling."""

    def __init__(
        self,
        model: str = "embeddinggemma-2-270m",
        *,
        dimensions: int = 768,
        precision: str = "int8",
        source: str | Path | None = None,
        cache: VectorCache | None = None,
        broker: EmbeddingBroker | None = None,
        broker_config: EmbeddingBrokerConfig | None = None,
        backend_fn: BackendInferenceCallable | None = None,
    ) -> None:
        """Initialize the local Gemma embedder and enforce precision invariants."""
        spec = get_model_spec(model)
        norm_prec = precision.lower().strip()
        forbid_fp16 = (spec is not None and spec.forbid_fp16) or "gemma-2" in model.lower()
        if norm_prec in ("fp16", "float16") and forbid_fp16:
            raise ValueError(
                f"Model {model!r} (EmbeddingGemma 2) does not support float16 (fp16) due to activation overflow; "
                "use 'int8', 'q4', 'bf16', or 'fp32'."
            )
        allowed_precisions = {"int8", "q4", "bf16", "fp32"}
        if not forbid_fp16:
            allowed_precisions.add("fp16")
            if norm_prec == "float16":
                norm_prec = "fp16"
        if norm_prec not in allowed_precisions:
            supported = ", ".join(sorted(allowed_precisions))
            raise ValueError(f"Unsupported precision {precision!r} for {model!r}; expected one of: {supported}")
        super().__init__(model=model, dimensions=dimensions, cache=cache)
        self._precision = norm_prec
        self._source = str(source) if source is not None else None
        self._init_broker(
            dimensions=dimensions,
            broker=broker,
            broker_config=broker_config,
            backend_fn=backend_fn,
            factory_options={"model_name": model, "specific_model_path": self._source, "precision": self._precision},
        )

    @property
    def precision(self) -> str:
        """Return the active quantization/precision mode (`int8`, `q4`, `bf16`, or `fp32`)."""
        return self._precision

    @property
    def source(self) -> str | None:
        """Return the optional local path, `/dev/shm` region, or `gs://` URI for model weights."""
        return self._source

    def _format_text(self, text: str, *, task: str, title: str | None) -> str:
        """Format the Gemma task-steered prompt."""
        return format_gemma_prompt(task, text, title=title)


class FastEmbedder(_BrokeredEmbedder):
    """Local ONNX `fastembed.TextEmbedding` embedder pooled through `EmbeddingBroker`."""

    def __init__(
        self,
        model: str = "BAAI/bge-small-en-v1.5",
        *,
        dimensions: int = 384,
        cache_dir: str | Path | None = None,
        specific_model_path: str | Path | None = None,
        threads: int | None = None,
        cache: VectorCache | None = None,
        broker: EmbeddingBroker | None = None,
        broker_config: EmbeddingBrokerConfig | None = None,
        backend_fn: BackendInferenceCallable | None = None,
    ) -> None:
        """Initialize the `FastEmbedder` and verify the optional `fastembed` dependency when needed."""
        super().__init__(model=model, dimensions=dimensions, cache=cache)
        self._cache_dir = str(cache_dir) if cache_dir is not None else None
        self._specific_model_path = str(specific_model_path) if specific_model_path is not None else None
        self._threads = threads
        if backend_fn is None:
            ensure_module("fastembed", package="fastembed")
        self._init_broker(
            dimensions=dimensions,
            broker=broker,
            broker_config=broker_config,
            backend_fn=backend_fn,
            factory_options={
                "model_name": model,
                "cache_dir": self._cache_dir,
                "specific_model_path": self._specific_model_path,
                "threads": self._threads,
            },
        )

    @staticmethod
    def build_backend(
        model_name: str,
        *,
        cache_dir: str | None = None,
        specific_model_path: str | None = None,
        threads: int | None = None,
        precision: str | None = None,
    ) -> BackendInferenceCallable:
        """Return an inference callable that lazily loads ``fastembed.TextEmbedding`` under a thread lock.

        The model loads on the first call, so building the callable never downloads weights.
        Only options that are not ``None`` are passed to ``TextEmbedding``.
        """
        init_kwargs: dict[str, Any] = {
            k: v
            for k, v in (
                ("model_name", model_name),
                ("cache_dir", cache_dir),
                ("specific_model_path", specific_model_path),
                ("threads", threads),
            )
            if v is not None
        }
        quantize_setting: bool | None = None
        if precision is not None:
            norm_prec = precision.lower().strip()
            if norm_prec in ("int8", "q4"):
                quantize_setting = True
            elif norm_prec in ("bf16", "fp32", "fp16", "float16"):
                quantize_setting = False
        load_lock = threading.Lock()
        loaded: Any = None

        def _infer(texts: list[str], dims: int) -> list[list[float]]:
            nonlocal loaded
            model = loaded
            if model is None:
                with load_lock:
                    model = loaded
                    if model is None:
                        fe_mod = ensure_module("fastembed", package="fastembed")
                        call_kwargs = dict(init_kwargs)
                        if quantize_setting is not None:
                            accepts_quantize = False
                            with contextlib.suppress(TypeError, ValueError):
                                params = inspect.signature(fe_mod.TextEmbedding).parameters.values()
                                accepts_quantize = any(
                                    p.name == "quantize" or p.kind is inspect.Parameter.VAR_KEYWORD for p in params
                                )
                            if accepts_quantize:
                                call_kwargs["quantize"] = quantize_setting
                        model = fe_mod.TextEmbedding(**call_kwargs)
                        loaded = model
            return [[float(v) for v in row[:dims]] for row in model.embed(texts)]

        return _infer


class StaticEmbedder(Embedder):
    """Pure-Rust static token embedding lookup (`StaticTextEmbedder`) with `< 10 us` mean-pooling."""

    def __init__(
        self,
        model: str = "minishlab/potion-base-8M",
        *,
        dimensions: int = 256,
        vocab: Mapping[str, int] | None = None,
        weights: Sequence[float] | Sequence[Sequence[float]] | None = None,
        vocab_size: int = 8192,
        seed: int = 42,
        cache: VectorCache | None = None,
    ) -> None:
        """Initialize the pure-Rust static token embedder."""
        super().__init__(model=model, dimensions=dimensions, cache=cache)
        vocab_dict = {str(k): int(v) for k, v in vocab.items()} if vocab is not None else None
        weights_2d: list[list[float]] | None = None
        if weights is not None:
            if len(weights) > 0 and isinstance(weights[0], (int, float)):
                flat = [float(x) for x in cast("Sequence[float]", weights)]
                weights_2d = [flat[i : i + dimensions] for i in range(0, len(flat), dimensions)]
            else:
                weights_2d = [[float(x) for x in row] for row in cast("Sequence[Sequence[float]]", weights)]
        self._core = StaticTextEmbedder(
            vocab=vocab_dict, weights=weights_2d, vocab_size=vocab_size, dimensions=dimensions, seed=seed
        )

    async def _embed_single_impl(self, text: str, *, task: str = "query", title: str | None = None) -> VectorView:
        """Compute a static embedding in pure Rust with GIL released."""
        vector = self._core.embed_text(text, dimensions=self._dimensions)
        self._record_usage((text,))
        return vector

    async def _embed_batch_impl(
        self, texts: list[str], *, task: str = "document", titles: list[str | None] | None = None
    ) -> VectorBatchView:
        """Compute a batch of static embeddings in pure Rust with GIL released."""
        return self._core.embed_batch(texts, dimensions=self._dimensions)
