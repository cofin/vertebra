"""Shared SQL vector pushdown base class and response vector decoding helpers."""

from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, Final, Literal

from vertebra._vertebra import VectorBatchView, VectorView
from vertebra.db.driver import DataError
from vertebra.db.driver._async import AsyncDatabaseDriver, SyncSelectPort, select_rows
from vertebra.utils.serializers import decode_json

__all__ = ("VERTEX_TASK_TYPES", "SQLVectorPushdown", "extract_vector")

_METRIC_TO_DISTANCE_TYPE: Final[dict[str, Literal["COSINE", "EUCLIDEAN", "DOT_PRODUCT"]]] = {
    "cosine": "COSINE",
    "euclidean": "EUCLIDEAN",
    "dot": "DOT_PRODUCT",
}

VERTEX_TASK_TYPES: Final[dict[str, str]] = {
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


def extract_vector(row: Any, dimensions: int, *, engine: str) -> list[float]:
    """Decode a vector cell and reject missing or malformed values.

    Args:
        row: Raw query row mapping or sequence containing the vector payload.
        dimensions: Expected embedding vector length.
        engine: Display engine name included in the `DataError` message.

    Raises:
        DataError: When the row does not contain a valid numeric vector of length `dimensions`.
    """
    candidate: Any = None
    if isinstance(row, Mapping):
        for key in ("embedding", "ml_generate_embedding_result", "values"):
            if key in row:
                candidate = row[key]
                break
    elif isinstance(row, (tuple, list)) and row:
        candidate = row[0]
    try:
        if isinstance(candidate, Mapping):
            candidate = candidate.get("values")
        if isinstance(candidate, str):
            candidate = decode_json(candidate)
    except (TypeError, ValueError) as exc:
        raise DataError(f"{engine} embedding row has no valid vector") from exc
    if not isinstance(candidate, (list, tuple)) or len(candidate) != dimensions:
        raise DataError(f"{engine} embedding row has no valid vector")
    result: list[float] = []
    for value in candidate:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise DataError(f"{engine} embedding row has no valid vector")
        result.append(float(value))
    return result


class SQLVectorPushdown[DriverT: "AsyncDatabaseDriver[Any] | SyncSelectPort"]:
    """Shared execution flow for dialect SQL embedding and vector search pushdowns."""

    _ENGINE_NAME: ClassVar[str]

    def __init__(
        self,
        driver: DriverT,
        model_endpoint: str,
        *,
        dimensions: int = 768,
        use_ai_function: bool = False,
        normalize: bool = True,
    ) -> None:
        if dimensions <= 0:
            raise ValueError("dimensions must be positive")
        self._driver = driver
        self._model_endpoint = model_endpoint
        self._dimensions = dimensions
        self._use_ai_function = use_ai_function
        self._normalize = normalize

    @property
    def driver(self) -> DriverT:
        """Return the database driver."""
        return self._driver

    @property
    def model_endpoint(self) -> str:
        """Return the SQL model identifier."""
        return self._model_endpoint

    def build_generate_embedding_sql(self) -> str:
        """Build the dialect SQL query for batch embedding generation."""
        raise NotImplementedError

    def build_vector_search_sql(
        self,
        base_table: str,
        embedding_column: str = "embedding",
        *,
        distance_type: Literal["COSINE", "EUCLIDEAN", "DOT_PRODUCT"] = "COSINE",
    ) -> str:
        """Build the dialect SQL query for vector similarity search."""
        raise NotImplementedError

    async def embed_documents(
        self, texts: Sequence[str], *, task: str = "document", dimensions: int | None = None, normalize: bool = True
    ) -> VectorBatchView:
        """Generate input-ordered vectors, rejecting incomplete database responses."""
        dims = self._dimensions if dimensions is None else dimensions
        if dims <= 0:
            raise ValueError("dimensions must be positive")
        if not texts:
            raise ValueError("texts must not be empty")
        task_type = VERTEX_TASK_TYPES.get(task.strip().lower())
        if task_type is None:
            raise ValueError(f"Unsupported embedding task {task!r}")
        params = self._build_embedding_params(texts, task_type, dims)
        rows = await select_rows(self._driver, self.build_generate_embedding_sql(), params)
        if len(rows) != len(texts):
            raise DataError(f"{self._ENGINE_NAME} returned {len(rows)} embedding rows for {len(texts)} texts")
        vectors = [extract_vector(row, dims, engine=self._ENGINE_NAME) for row in rows]
        return VectorBatchView.from_f32_rows(vectors, normalize=normalize and self._normalize)

    async def embed_batch(
        self,
        texts: Sequence[str],
        *,
        task: str = "document",
        dimensions: int | None = None,
        normalize: bool = True,
    ) -> VectorBatchView:
        """Embed a batch of texts in a single database SQL query."""
        return await self.embed_documents(texts, task=task, dimensions=dimensions, normalize=normalize)

    async def embed_query(self, text: str, *, dimensions: int | None = None, normalize: bool = True) -> VectorView:
        """Generate a query vector with the retrieval-query task."""
        return (await self.embed_documents([text], task="query", dimensions=dimensions, normalize=normalize))[0]

    async def similarity_search(
        self,
        query_vector: VectorView | Sequence[float],
        *,
        table: str,
        embedding_column: str = "embedding",
        top_k: int = 10,
        metric: str = "cosine",
    ) -> list[dict[str, Any]]:
        """Execute vector search with bound query vectors and limits."""
        if top_k <= 0:
            raise ValueError("top_k must be positive")
        distance_type = _METRIC_TO_DISTANCE_TYPE.get(metric)
        if distance_type is None:
            raise ValueError(f"Unsupported metric {metric!r}")
        sql = self.build_vector_search_sql(table, embedding_column, distance_type=distance_type)
        values = query_vector.to_list() if isinstance(query_vector, VectorView) else list(query_vector)
        return await select_rows(self._driver, sql, {"query_vector": values, "top_k": top_k})

    def _build_embedding_params(self, texts: Sequence[str], task_type: str, dims: int) -> dict[str, Any]:
        """Build bound parameters for the embedding generation query."""
        return {"texts": list(texts), "task_type": task_type, "output_dimensionality": dims}
