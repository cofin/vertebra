"""BigQuery SQL embedding generation and vector similarity pushdown."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal, Protocol

from vertebra.db.adapters.bigquery.core import BigQueryTableIdentifier
from vertebra.db.driver.vector_pushdown import SQLVectorPushdown
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.bigquery.driver import AsyncBigQueryDriver, SyncBigQueryDriver

__all__ = ("BigQueryEmbeddingPushdown", "BigQuerySelectPort")

_DISTANCE_TYPES: frozenset[str] = frozenset({"COSINE", "EUCLIDEAN", "DOT_PRODUCT"})


class BigQuerySelectPort(Protocol):
    """Structural synchronous SQL selection port accepted by ``BigQueryEmbeddingPushdown``."""

    def select(self, sql: str, parameters: Any = None, /) -> Sequence[Any]:
        """Execute ``sql`` and return row records."""
        ...


class BigQueryEmbeddingPushdown(SQLVectorPushdown["AsyncBigQueryDriver | SyncBigQueryDriver | BigQuerySelectPort"]):
    """Execute BigQuery embedding SQL through a sync or async database driver."""

    _ENGINE_NAME = "BigQuery"

    def __init__(
        self,
        driver: "AsyncBigQueryDriver | SyncBigQueryDriver | BigQuerySelectPort",
        model: str = "gemini-embedding-001",
        *,
        model_endpoint: str | None = None,
        dimensions: int = 768,
        use_ai_function: bool = False,
        normalize: bool = True,
    ) -> None:
        super().__init__(
            driver,
            model_endpoint or model,
            dimensions=dimensions,
            use_ai_function=use_ai_function,
            normalize=normalize,
        )

    def build_generate_embedding_sql(self) -> str:
        """Build the parameterized GoogleSQL ``ML.GENERATE_EMBEDDING`` or ``AI.GENERATE_EMBEDDING`` query.

        Raises:
            ValueError: When ``model_endpoint`` is not a valid SQL identifier.
        """
        model_endpoint = validate_identifier(self._model_endpoint, "model_endpoint", allow_hyphens=True)
        fn_name = "AI.GENERATE_EMBEDDING" if self._use_ai_function else "ML.GENERATE_EMBEDDING"
        result_col = "embedding" if self._use_ai_function else "ml_generate_embedding_result"
        return (
            f"SELECT {result_col} AS embedding, idx "
            f"FROM {fn_name}("
            f"MODEL `{model_endpoint}`, "
            "(SELECT content, idx FROM UNNEST(@texts) AS content WITH OFFSET AS idx), "
            "STRUCT(TRUE AS flatten_json_output, @task_type AS task_type, @output_dimensionality AS output_dimensionality)"
            ") ORDER BY idx"
        )

    def build_vector_search_sql(
        self,
        base_table: str,
        embedding_column: str = "embedding",
        *,
        distance_type: Literal["COSINE", "EUCLIDEAN", "DOT_PRODUCT"] = "COSINE",
    ) -> str:
        """Build a GoogleSQL ``VECTOR_SEARCH`` query against ``base_table``.

        Raises:
            ValueError: When ``base_table``, ``embedding_column``, or ``distance_type`` is invalid.
        """
        quoted_table = BigQueryTableIdentifier.validate_and_quote(base_table, field_name="base_table")
        validate_identifier(embedding_column, "embedding_column", allow_dots=False)
        dist = distance_type.upper()
        if dist not in _DISTANCE_TYPES:
            msg = f"Unsupported distance_type {distance_type!r}; expected COSINE, EUCLIDEAN, or DOT_PRODUCT"
            raise ValueError(msg)
        return (
            "SELECT base.*, distance "
            f"FROM VECTOR_SEARCH("
            f"TABLE {quoted_table}, "
            f"'{embedding_column}', "
            "(SELECT @query_vector AS embedding), "
            "top_k => @top_k, "
            f"distance_type => '{dist}'"
            ")"
        )
