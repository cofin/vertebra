"""Unit tests for BigQuery embedding pushdown and DataFusion registration."""

from __future__ import annotations

import sys
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from tests.unit.db.adapters.bigquery._doubles import MockBigQueryRestServer
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    BigQueryEmbeddingPushdown,
    SyncBigQueryDriver,
)
from vertebra.db.adapters.datafusion import DataFusionEngine
from vertebra.db.driver import DataError
from vertebra.embeddings import PushdownEmbedder
from vertebra.typing import (
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.module_loader import import_optional


class _BigQueryDataFrame:
    """In-memory Arrow DataFrame stand-in for BigQuery DataFusion federation tests."""

    __slots__ = ("_table",)

    def __init__(self, table: pa.Table) -> None:
        self._table = table

    def to_arrow_table(self) -> pa.Table:
        """Return the underlying normalized PyArrow table."""
        return self._table


class _BigQuerySessionContext:
    """Deterministic PyArrow-backed SessionContext double for BigQuery federation tests."""

    __slots__ = ("tables",)

    def __init__(self) -> None:
        self.tables: dict[str, pa.Table] = {}

    def register_table(self, name: str, table: Any) -> None:
        """Require a normalized pyarrow.Table from ArrowCursor registration."""
        if not isinstance(table, pa.Table):
            msg = f"Expected pyarrow.Table, got {type(table)!r}"
            raise TypeError(msg)
        self.tables[name] = table

    def sql(self, query: str) -> _BigQueryDataFrame:
        """Execute filtered projections over registered BigQuery PyArrow tables or raise."""
        normalized = " ".join(query.strip().split())
        if normalized == "SELECT id, name FROM bq_metrics WHERE id = 1":
            if "bq_metrics" not in self.tables:
                msg = "Table 'bq_metrics' is not registered"
                raise RuntimeError(msg)
            tbl = self.tables["bq_metrics"]
            filtered = tbl.filter(pc.equal(tbl["id"], 1)).select(["id", "name"])
            return _BigQueryDataFrame(filtered)
        msg = f"Invalid DataFusion SQL: {query}"
        raise RuntimeError(msg)


@pytest.mark.anyio
async def test_bigquery_embedder_and_datafusion_registration(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify BigQueryEmbeddingPushdown ML.GENERATE_EMBEDDING and DataFusionEngine.register_arrow_table."""
    server = MockBigQueryRestServer()
    try:
        cfg = BigQueryConfig(
            project_id="test-proj",
            dataset_id="analytics",
            rest_endpoint=f"http://{server.host_port}",
        )
        sync_driver = SyncBigQueryDriver(cfg)
        async_driver = AsyncBigQueryDriver(cfg)

        embedder_sync = BigQueryEmbeddingPushdown(
            sync_driver,
            model="analytics.text_embedding_model",
            dimensions=3,
            normalize=False,
        )
        vec = PushdownEmbedder(embedder_sync, dimensions=3, normalize=False).embed_query_sync("hello world")
        assert vec.to_list() == [0.25, 0.5, 0.75]

        embedder_async = BigQueryEmbeddingPushdown(
            async_driver,
            model="analytics.text_embedding_model",
            dimensions=3,
            normalize=False,
        )
        vecs = await embedder_async.embed_documents(["doc one", "doc two"])
        assert len(vecs.to_list()) == 2
        assert vecs.to_list()[0] == [0.25, 0.5, 0.75]

        ctx = None if import_optional("datafusion") is not None else _BigQuerySessionContext()
        engine = DataFusionEngine(ctx=ctx)
        cursor = sync_driver.select_to_arrow("SELECT id, name, score FROM metrics")
        engine.register_arrow_table("bq_metrics", cursor)
        rows = engine.execute_dicts("SELECT id, name FROM bq_metrics WHERE id = 1")
        assert rows == [{"id": 1, "name": "alpha"}]
        with pytest.raises(Exception, match="missing_bq_table"):
            engine.execute_dicts("SELECT * FROM missing_bq_table")

        monkeypatch.setitem(sys.modules, "datafusion", None)
        reset_dependency_cache("datafusion")
        try:
            with pytest.raises(MissingDependencyError):
                DataFusionEngine().execute_dicts("SELECT 1")
        finally:
            reset_dependency_cache("datafusion")
    finally:
        server.close()


class _StubBigQuerySelectDriver:
    """BigQuery driver stand-in returning fixed rows from select."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = list(rows)

    def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        return list(self.rows)


def test_bigquery_embedder_builders_reject_invalid_identifiers() -> None:
    """BigQuery SQL builders validate model, table, column, and distance values."""
    stub_port = _StubBigQuerySelectDriver([])
    with pytest.raises(ValueError, match="model_endpoint"):
        BigQueryEmbeddingPushdown(stub_port, model="analytics.model`; DROP TABLE x; --").build_generate_embedding_sql()
    embedder = BigQueryEmbeddingPushdown(stub_port, model="analytics-proj.analytics.text_embedding_model")
    assert "MODEL `analytics-proj.analytics.text_embedding_model`" in embedder.build_generate_embedding_sql()
    search_sql = embedder.build_vector_search_sql("my-proj.analytics.docs-v1")
    assert "TABLE `my-proj`.`analytics`.`docs-v1`, " in search_sql
    with pytest.raises(ValueError, match="base_table"):
        embedder.build_vector_search_sql("analytics.docs) --")
    with pytest.raises(ValueError, match="base_table"):
        embedder.build_vector_search_sql("my-proj.bad-dataset.docs")
    with pytest.raises(ValueError, match="embedding_column"):
        embedder.build_vector_search_sql("analytics.docs", embedding_column="emb' OR '1")
    bad_dist: Any = "MANHATTAN"
    with pytest.raises(ValueError, match="distance_type"):
        embedder.build_vector_search_sql("analytics.docs", distance_type=bad_dist)


@pytest.mark.parametrize("use_ai_function", [False, True], ids=["ml-generate", "ai-generate"])
def test_bigquery_embedder_generate_sql_orders_rows_by_input_index(use_ai_function: bool) -> None:
    """The generated SQL carries the input offset through the model and orders the output by it."""
    sql = BigQueryEmbeddingPushdown(
        _StubBigQuerySelectDriver([]), model="analytics.text_embedding_model", use_ai_function=use_ai_function
    ).build_generate_embedding_sql()
    assert sql.startswith("SELECT ") and ", idx FROM " in sql
    assert "(SELECT content, idx FROM UNNEST(@texts) AS content WITH OFFSET AS idx)" in sql
    assert sql.endswith(") ORDER BY idx")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "rows",
    [[{"embedding": [0.25, 0.5]}], [{"embedding": [0.25, 0.5]}, {"embedding": []}]],
    ids=["missing-row", "empty-vector"],
)
async def test_bigquery_embedder_rejects_incomplete_results(rows: list[dict[str, Any]]) -> None:
    """A short result or an empty vector raises DataError."""
    embedder = BigQueryEmbeddingPushdown(
        _StubBigQuerySelectDriver(rows), model="analytics.text_embedding_model", dimensions=2, normalize=False
    )
    with pytest.raises(DataError):
        await embedder.embed_documents(["alpha", "beta"])


@pytest.mark.anyio
async def test_bigquery_pushdown_embed_batch() -> None:
    """BigQueryEmbeddingPushdown exposes embed_batch delegating to embed_documents."""
    driver = _StubBigQuerySelectDriver([{"embedding": [3.0, 4.0]}, {"embedding": [0.0, 2.0]}])
    embedder = BigQueryEmbeddingPushdown(driver, model="analytics.text_embedding_model", dimensions=2, normalize=False)
    batch = await embedder.embed_batch(["alpha", "beta"], task="retrieval_document")
    assert batch.to_list() == [[3.0, 4.0], [0.0, 2.0]]


@pytest.mark.anyio
@pytest.mark.parametrize("bad_top_k", [0, -2])
async def test_bigquery_pushdown_rejects_non_positive_top_k(bad_top_k: int) -> None:
    """BigQueryEmbeddingPushdown.similarity_search rejects non-positive top_k."""
    embedder = BigQueryEmbeddingPushdown(_StubBigQuerySelectDriver([]), dimensions=2, normalize=False)
    with pytest.raises(ValueError, match="top_k must be positive"):
        await embedder.similarity_search([1.0, 0.0], table="proj.ds.docs", top_k=bad_top_k)


@pytest.mark.anyio
@pytest.mark.parametrize("bad_task", ["", "   ", "unknown_task", "summarize"])
async def test_bigquery_pushdown_rejects_unsupported_task(bad_task: str) -> None:
    """BigQueryEmbeddingPushdown.embed_documents rejects unknown embedding task names."""
    embedder = BigQueryEmbeddingPushdown(_StubBigQuerySelectDriver([]), dimensions=2, normalize=False)
    with pytest.raises(ValueError, match="Unsupported embedding task"):
        await embedder.embed_documents(["alpha"], task=bad_task)


@pytest.mark.anyio
@pytest.mark.parametrize("bad_vec", [[True, False], [1.0], [1.0, 2.0, 3.0]])
async def test_bigquery_pushdown_rejects_invalid_vector_rows(bad_vec: list[Any]) -> None:
    """BigQueryEmbeddingPushdown rejects boolean elements and dimension drift with DataError."""
    bad_embedder = BigQueryEmbeddingPushdown(
        _StubBigQuerySelectDriver([{"embedding": bad_vec}]),
        model="analytics.text_embedding_model",
        dimensions=2,
        normalize=False,
    )
    with pytest.raises(DataError, match="BigQuery embedding row"):
        await bad_embedder.embed_documents(["alpha"])
