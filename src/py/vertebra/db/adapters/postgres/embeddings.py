"""PostgreSQL and AlloyDB SQL embedding generation and pgvector search."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal

from vertebra._vertebra import VectorBatchView, VectorView, decode_pgvector_f32
from vertebra.db.driver import DataError
from vertebra.db.driver._async import SyncSelectPort, select_rows
from vertebra.db.driver.vector_pushdown import SQLVectorPushdown
from vertebra.utils.serializers import decode_json
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.postgres.driver import AsyncPostgreSQLDriver, SyncPostgreSQLDriver

__all__ = ("PostgresEmbeddingPushdown", "PostgresSelectPort")

PostgresSelectPort = SyncSelectPort

_DISTANCE_OPERATORS: dict[str, str] = {"COSINE": "<=>", "EUCLIDEAN": "<->", "DOT_PRODUCT": "<#>"}
_METRIC_TO_DISTANCE: dict[str, Literal["COSINE", "EUCLIDEAN", "DOT_PRODUCT"]] = {
    "cosine": "COSINE",
    "euclidean": "EUCLIDEAN",
    "dot": "DOT_PRODUCT",
}


class PostgresEmbeddingPushdown(SQLVectorPushdown["AsyncPostgreSQLDriver | SyncPostgreSQLDriver | SyncSelectPort"]):
    """Generate vectors with AlloyDB embedding() and search with pgvector."""

    _ENGINE_NAME = "PostgreSQL"

    def __init__(
        self,
        driver: "AsyncPostgreSQLDriver | SyncPostgreSQLDriver | SyncSelectPort",
        model: str = "gemini-embedding-001",
        *,
        dimensions: int = 768,
        normalize: bool = True,
    ) -> None:
        if not model.strip():
            raise ValueError("model must not be empty")
        super().__init__(driver, model, dimensions=dimensions, normalize=normalize)

    @property
    def model(self) -> str:
        """Return the model value bound during inference."""
        return self._model_endpoint

    def sql_expr(self, column: str) -> str:
        """Build an embedding expression for a validated column identifier."""
        validate_identifier(column, "column")
        model = self._model_endpoint.replace("'", "''")
        return f"embedding('{model}', {column})::vector"

    def build_generate_embedding_sql(self) -> str:
        """Build the parameterized PostgreSQL batch embedding query."""
        return (
            "SELECT embedding($1, t.txt)::vector FROM unnest($2::text[]) WITH ORDINALITY AS t(txt, idx) ORDER BY t.idx"
        )

    def build_vector_search_sql(
        self,
        base_table: str,
        embedding_column: str = "embedding",
        *,
        distance_type: Literal["COSINE", "EUCLIDEAN", "DOT_PRODUCT"] = "COSINE",
    ) -> str:
        """Build a pgvector similarity search query for ``base_table``."""
        validate_identifier(base_table, "table")
        validate_identifier(embedding_column, "embedding_column", allow_dots=False)
        operator = _DISTANCE_OPERATORS.get(distance_type.upper())
        if operator is None:
            raise ValueError(f"Unsupported distance_type {distance_type!r}")
        return (
            f"SELECT *, {embedding_column} {operator} $1::vector AS distance "
            f"FROM {base_table} ORDER BY distance ASC LIMIT $2"
        )

    async def embed_documents(
        self, texts: Sequence[str], *, task: str = "document", dimensions: int | None = None, normalize: bool = True
    ) -> VectorBatchView:
        """Generate input-ordered vectors and decode pgvector binary or text cells."""
        _ = task
        if not texts:
            raise ValueError("texts must not be empty")
        dims = self._dimensions if dimensions is None else dimensions
        if dims <= 0:
            raise ValueError("dimensions must be positive")
        rows = await select_rows(self._driver, self.build_generate_embedding_sql(), (self._model_endpoint, list(texts)))
        if len(rows) != len(texts):
            raise DataError(f"PostgreSQL returned {len(rows)} embedding rows for {len(texts)} texts")
        vectors = [self._extract_vector(row, dims) for row in rows]
        return VectorBatchView.from_f32_rows(vectors, normalize=normalize and self._normalize)

    async def similarity_search(
        self,
        query_vector: VectorView | Sequence[float],
        *,
        table: str,
        embedding_column: str = "embedding",
        top_k: int = 10,
        metric: str = "cosine",
    ) -> list[dict[str, Any]]:
        """Search a pgvector column using a bound vector and row limit."""
        if top_k <= 0:
            raise ValueError("top_k must be positive")
        distance_type = _METRIC_TO_DISTANCE.get(metric)
        if distance_type is None:
            raise ValueError(f"Unsupported metric {metric!r}")
        sql = self.build_vector_search_sql(table, embedding_column, distance_type=distance_type)
        values = query_vector.to_list() if isinstance(query_vector, VectorView) else list(query_vector)
        return await select_rows(self._driver, sql, (values, top_k))

    @staticmethod
    def _extract_vector(row: Any, dimensions: int) -> list[float]:
        cell = (
            next(iter(row.values()), None)
            if isinstance(row, Mapping)
            else row[0]
            if isinstance(row, (list, tuple)) and row
            else None
        )
        try:
            if isinstance(cell, (bytes, bytearray, memoryview)):
                cell = decode_pgvector_f32(bytes(cell))
            elif isinstance(cell, str):
                cell = decode_json(cell)
        except (TypeError, ValueError) as exc:
            raise DataError("PostgreSQL embedding row has no valid vector") from exc
        if not isinstance(cell, (tuple, list)) or len(cell) != dimensions:
            raise DataError("PostgreSQL embedding row has no valid vector")
        result: list[float] = []
        for value in cell:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise DataError("PostgreSQL embedding row has no valid vector")
            result.append(float(value))
        return result
