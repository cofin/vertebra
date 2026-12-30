"""Spanner SQL embedding generation and vector similarity pushdown."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal, Protocol

from vertebra.db.driver.vector_pushdown import SQLVectorPushdown
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.spanner.driver import AsyncSpannerDriver, SyncSpannerDriver

__all__ = ("SpannerEmbeddingPushdown", "SpannerSelectPort")

_DISTANCE_FUNCTIONS: dict[bool, dict[str, str]] = {
    True: {
        "COSINE": "APPROX_COSINE_DISTANCE",
        "EUCLIDEAN": "APPROX_EUCLIDEAN_DISTANCE",
        "DOT_PRODUCT": "APPROX_DOT_PRODUCT",
    },
    False: {"COSINE": "COSINE_DISTANCE", "EUCLIDEAN": "EUCLIDEAN_DISTANCE", "DOT_PRODUCT": "DOT_PRODUCT"},
}


class SpannerSelectPort(Protocol):
    """Structural synchronous SQL selection port accepted by ``SpannerEmbeddingPushdown``."""

    def select(self, sql: str, parameters: Any = None, /) -> Sequence[Any]:
        """Execute ``sql`` and return row records."""
        ...


class SpannerEmbeddingPushdown(SQLVectorPushdown["AsyncSpannerDriver | SyncSpannerDriver | SpannerSelectPort"]):
    """Execute Spanner embedding SQL through a sync or async database driver."""

    _ENGINE_NAME = "Spanner"

    def __init__(
        self,
        driver: "AsyncSpannerDriver | SyncSpannerDriver | SpannerSelectPort",
        model: str = "gemini-embedding-001",
        *,
        model_endpoint: str | None = None,
        dimensions: int = 768,
        use_ai_function: bool = False,
        normalize: bool = True,
        approximate: bool = True,
        num_leaves_to_search: int | None = None,
    ) -> None:
        super().__init__(
            driver,
            model_endpoint or model.replace("-", "_"),
            dimensions=dimensions,
            use_ai_function=use_ai_function,
            normalize=normalize,
        )
        self._approximate = approximate
        self._num_leaves_to_search = num_leaves_to_search

    def build_generate_embedding_sql(self) -> str:
        """Construct the Spanner SQL query for batch embedding generation.

        Raises:
            ValueError: When ``model_endpoint`` is not a valid SQL identifier.
        """
        model_endpoint = validate_identifier(self._model_endpoint, "model_endpoint")
        if self._use_ai_function:
            return (
                "SELECT embeddings.values AS embedding, idx "
                f"FROM AI.GENERATE_EMBEDDING(MODEL {model_endpoint}, "
                "(SELECT content, idx FROM UNNEST(@texts) AS content WITH OFFSET AS idx), "
                "STRUCT(TRUE AS flatten_json_output, @task_type AS task_type, @output_dimensionality AS output_dimensionality)"
                ") ORDER BY idx"
            )
        return (
            "SELECT embeddings.values AS embedding, idx "
            f"FROM ML.PREDICT(MODEL {model_endpoint}, "
            "(SELECT content, idx FROM UNNEST(@texts) AS content WITH OFFSET AS idx)) "
            "ORDER BY idx"
        )

    def build_vector_search_sql(
        self,
        base_table: str,
        embedding_column: str = "embedding",
        *,
        distance_type: Literal["COSINE", "EUCLIDEAN", "DOT_PRODUCT"] = "COSINE",
        approximate: bool | None = None,
        num_leaves_to_search: int | None = None,
    ) -> str:
        """Construct a Spanner vector similarity search SQL query.

        Raises:
            ValueError: When ``base_table``, ``embedding_column``, or ``distance_type`` is invalid.
        """
        approximate = self._approximate if approximate is None else approximate
        num_leaves_to_search = self._num_leaves_to_search if num_leaves_to_search is None else num_leaves_to_search
        validate_identifier(base_table, "base_table")
        validate_identifier(embedding_column, "embedding_column", allow_dots=False)
        distance_fn = _DISTANCE_FUNCTIONS[approximate].get(distance_type.upper())
        if distance_fn is None:
            msg = f"Unsupported distance_type {distance_type!r}; expected COSINE, EUCLIDEAN, or DOT_PRODUCT"
            raise ValueError(msg)
        options_clause = (
            f", options => JSON '{{\"num_leaves_to_search\": {int(num_leaves_to_search)}}}'"
            if approximate and num_leaves_to_search is not None
            else ""
        )
        distance_expr = f"{distance_fn}({embedding_column}, @query_vector{options_clause})"
        return (
            f"SELECT *, {distance_expr} AS distance "
            f"FROM {base_table} "
            f"WHERE {embedding_column} IS NOT NULL "
            "ORDER BY distance ASC "
            "LIMIT @top_k"
        )

    def _build_embedding_params(self, texts: Sequence[str], task_type: str, dims: int) -> dict[str, Any]:
        """Omit task type and output dimensions for legacy ``ML.PREDICT`` models."""
        if not self._use_ai_function:
            return {"texts": list(texts)}
        return super()._build_embedding_params(texts, task_type, dims)
