"""Unit tests for Google Cloud Spanner sync and async drivers, Arrow scans, embedders, and DataFusion."""

import contextlib
import sqlite3
from collections.abc import Callable, Iterator
from typing import Any, Literal

import pyarrow as pa
import pytest
from sqlspec.core import StatementStack

from tests.unit.db._doubles import settle
from tests.unit.db.adapters.spanner._doubles import (
    FakeAsyncSpannerClient,
    FakeSpannerClient,
    FakeSyncReadWriteTransaction,
)
from tests.unit.db.adapters.spanner._doubles import in_process_spanner_wire_server as _in_process_spanner_wire_server
from vertebra._spanner import (
    AsyncSpannerClient,
    SyncSpannerClient,
)
from vertebra._vertebra import (
    NotSupportedError,
    SpannerAbortedError,
    SpannerError,
)
from vertebra.db.adapters.datafusion import DataFusionEngine
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    AsyncSpannerPipeline,
    Mutation,
    MutationGroup,
    SpannerConfig,
    SpannerCore,
    SpannerEmbeddingPushdown,
    StalenessBound,
    SyncSpannerDriver,
    SyncSpannerPipeline,
    SyncSpannerTransaction,
)
from vertebra.db.adapters.spanner.pipeline import (
    AsyncSpannerPipeline as DirectAsyncSpannerPipeline,
)
from vertebra.db.adapters.spanner.pipeline import (
    SyncSpannerPipeline as DirectSyncSpannerPipeline,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import AsyncPipelineCapable, DataError, SyncPipelineCapable
from vertebra.extensions.sqlspec.adapters.spanner.driver import (
    SpannerAsyncDriver as SQLSpecSpannerAsyncDriver,
)
from vertebra.extensions.sqlspec.adapters.spanner.driver import (
    SpannerSyncDriver as SQLSpecSpannerSyncDriver,
)
from vertebra.storage import SyncObjectStore
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError, VertebraError
from vertebra.utils.serializers import decode_json


class _SingerRow(FrozenBaseStruct, frozen=True, gc=False):
    """Typed singer record for Spanner struct hydration tests."""

    singer_id: int
    """Unique singer identifier."""

    name: str
    """Singer display name."""


class _CamelSingerRow(FrozenBaseStruct, frozen=True, gc=False, rename="camel"):
    """CamelCase-renamed singer record for `to_schema` hydration tests."""

    singer_id: int
    """Unique singer identifier."""

    name: str
    """Singer display name."""


def test_sync_spanner_driver_crud_transactions_and_mutations() -> None:
    """Verify SyncSpannerDriver DDL, queries, snapshots, transactions, BatchDML, PartitionedDML, and mutations."""
    cfg = SpannerConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="test-db",
    )
    driver = SyncSpannerDriver(cfg, client=FakeSpannerClient())
    driver.update_ddl(
        [
            """
            CREATE TABLE singers (
                singer_id INT64 NOT NULL,
                name STRING(256) NOT NULL,
                active BOOL
            ) PRIMARY KEY (singer_id)
            """
        ]
    )

    driver.execute(
        "INSERT INTO singers (singer_id, name, active) VALUES (@id, @name, @active)",
        {"id": 1, "name": "Alice", "active": 1},
    )
    counts = driver.execute_batch_dml(
        [
            (
                "INSERT INTO singers (singer_id, name, active) VALUES (@id, @name, @active)",
                {"id": 2, "name": "Bob", "active": 1},
            ),
            (
                "INSERT INTO singers (singer_id, name, active) VALUES (@id, @name, @active)",
                {"id": 3, "name": "Carol", "active": 0},
            ),
        ]
    )
    assert counts == [1, 1]

    rows = driver.select("SELECT singer_id, name FROM singers ORDER BY singer_id ASC", schema_type=_SingerRow)
    assert len(rows) == 3
    assert rows[0] == _SingerRow(singer_id=1, name="Alice")

    camel_rows = driver.select(
        "SELECT singer_id, name FROM singers ORDER BY singer_id ASC",
        schema_type=_CamelSingerRow,
    )
    assert len(camel_rows) == 3
    assert camel_rows[0] == _CamelSingerRow(singer_id=1, name="Alice")
    assert driver.select_value("SELECT active FROM singers WHERE singer_id = @id", {"id": 1}, value_type=bool) is True

    with driver.snapshot(StalenessBound.exact_staleness(1000)) as snap:
        snap_row = snap.query_one("SELECT singer_id, name FROM singers WHERE singer_id = @id", {"id": 2})
        assert snap_row["name"] == "Bob"

    attempts = 0

    def _tx_fn(tx: object) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise SpannerAbortedError("Transaction ABORTED by Spanner")
        assert isinstance(tx, SyncSpannerTransaction)
        tx.execute("UPDATE singers SET name = @name WHERE singer_id = @id", {"name": "Bobby", "id": 2})
        tx.insert_or_update("singers", ("singer_id", "name", "active"), [(4, "Dave", 1)])
        return "committed"

    outcome = driver.run_in_transaction(_tx_fn)
    assert outcome == "committed"
    assert attempts == 2
    assert driver.select_value("SELECT name FROM singers WHERE singer_id = @id", {"id": 2}) == "Bobby"
    assert driver.select_value("SELECT name FROM singers WHERE singer_id = @id", {"id": 4}) == "Dave"

    driver.apply_mutations(
        [
            Mutation.update("singers", ("singer_id", "name"), [(4, "David")]),
            Mutation.delete("singers", [3]),
        ]
    )
    batch_results = driver.batch_write(
        [
            MutationGroup((Mutation.insert_or_update("singers", ("singer_id", "name", "active"), [(5, "Eve", 1)]),)),
        ]
    )
    assert len(batch_results) == 1
    assert driver.select_value("SELECT COUNT(*) FROM singers") == 4

    pdml_updated = driver.execute_partitioned_dml("UPDATE singers SET active = 1 WHERE active = 0")
    assert pdml_updated >= 0
    driver.close()


def test_sync_spanner_arrow_and_object_store_roundtrip() -> None:
    """Verify SyncSpannerDriver select_to_arrow with data_boost=True and ObjectStore export/load."""
    cfg = SpannerConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="arrow-db",
    )
    driver = SyncSpannerDriver(cfg, client=FakeSpannerClient())
    driver.update_ddl(
        [
            """
            CREATE TABLE metrics (
                metric_id INT64 NOT NULL,
                label STRING(128) NOT NULL
            ) PRIMARY KEY (metric_id)
            """
        ]
    )
    driver.load_from_arrow(
        "metrics",
        [
            {"metric_id": 10, "label": "cpu"},
            {"metric_id": 20, "label": "mem"},
        ],
    )
    cursor = driver.select_to_arrow(
        "SELECT metric_id, label FROM metrics ORDER BY metric_id ASC", data_boost_enabled=True
    )
    assert len(cursor) == 2
    assert cursor.to_pylist()[0]["label"] == "cpu"

    store = SyncObjectStore("memory://")
    export_meta = driver.export_to_object_store(
        "SELECT metric_id, label FROM metrics ORDER BY metric_id ASC",
        store,
        "exports/metrics.parquet",
        format="parquet",
        data_boost_enabled=True,
    )
    assert export_meta["rows_exported"] == 2
    assert export_meta["data_boost_enabled"] is True

    driver.update_ddl(
        [
            """
            CREATE TABLE metrics_copy (
                metric_id INT64 NOT NULL,
                label STRING(128) NOT NULL
            ) PRIMARY KEY (metric_id)
            """
        ]
    )
    loaded = driver.load_from_object_store("metrics_copy", store, "exports/metrics.parquet", format="parquet")
    assert loaded == 2
    assert driver.select_value("SELECT COUNT(*) FROM metrics_copy") == 2
    driver.close()


@pytest.mark.anyio
async def test_async_spanner_driver_and_embedder_and_datafusion() -> None:
    """Verify AsyncSpannerDriver, SpannerEmbeddingPushdown SQL/slab pushdown, and DataFusionEngine registration."""
    cfg = SpannerConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="async-db",
    )
    fake_sync = FakeSpannerClient()
    fake_client = FakeAsyncSpannerClient(fake_sync)
    driver = AsyncSpannerDriver(cfg, client=fake_client)
    await driver.update_ddl(
        [
            """
            CREATE TABLE docs (
                doc_id STRING(64) NOT NULL,
                title STRING(256) NOT NULL
            ) PRIMARY KEY (doc_id)
            """
        ]
    )
    await driver.execute(
        "INSERT INTO docs (doc_id, title) VALUES (@id, @title)",
        {"id": "d1", "title": "Spanner TrueTime"},
    )
    async with driver.snapshot(StalenessBound.strong()) as snap:
        row = await snap.query_one("SELECT doc_id, title FROM docs WHERE doc_id = @id", {"id": "d1"})
        assert row["title"] == "Spanner TrueTime"

    embedder = SpannerEmbeddingPushdown(driver, model="gemini-embedding-001", dimensions=16)
    assert "ML.PREDICT" in embedder.build_generate_embedding_sql()
    ai_embedder = SpannerEmbeddingPushdown(driver, model="gemini-embedding-001", dimensions=16, use_ai_function=True)
    assert "AI.GENERATE_EMBEDDING" in ai_embedder.build_generate_embedding_sql()
    search_sql = embedder.build_vector_search_sql("docs", approximate=True, num_leaves_to_search=20)
    assert "APPROX_COSINE_DISTANCE" in search_sql
    assert "num_leaves_to_search" in search_sql

    sync_driver = SyncSpannerDriver(cfg, client=fake_sync)
    sync_driver.execute("INSERT INTO docs (doc_id, title) VALUES ('d2', 'DataBoost')", None)
    engine = DataFusionEngine()
    cursor_table = sync_driver.select_to_arrow("docs", data_boost_enabled=True)
    reg_table = engine.register_arrow_table("df_docs", cursor_table)
    assert reg_table.name == "df_docs"
    cursor_query = sync_driver.select_to_arrow("SELECT doc_id, title FROM docs", data_boost_enabled=True)
    reg_query = engine.register_arrow_table("df_docs_query", cursor_query)
    assert reg_query.name == "df_docs_query"
    await driver.close()
    sync_driver.close()


class _StubSpannerSelectDriver:
    """Spanner driver stand-in that returns fixed rows or raises from select."""

    def __init__(self, rows: list[dict[str, Any]] | None = None, error: Exception | None = None) -> None:
        self.rows = list(rows or [])
        self.error = error
        self.calls: list[tuple[str, Any]] = []

    def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        self.calls.append((sql, parameters))
        if self.error is not None:
            raise self.error
        return list(self.rows)


@pytest.mark.anyio
async def test_spanner_embedder_propagates_driver_errors() -> None:
    """Driver failures surface to the caller instead of becoming synthetic vectors."""
    driver = _StubSpannerSelectDriver(error=RuntimeError("model endpoint unavailable"))
    embedder = SpannerEmbeddingPushdown(driver, dimensions=2, normalize=False)
    with pytest.raises(RuntimeError, match="model endpoint unavailable"):
        await embedder.embed_documents(["alpha", "beta"])


@pytest.mark.anyio
@pytest.mark.parametrize(
    "rows",
    [[{"embedding": [0.6, 0.8]}], [{"embedding": [0.6, 0.8]}, {"other": 1}]],
    ids=["missing-row", "row-without-vector"],
)
async def test_spanner_embedder_rejects_row_count_mismatch(rows: list[dict[str, Any]]) -> None:
    """Missing rows or rows without a vector raise DataError."""
    embedder = SpannerEmbeddingPushdown(_StubSpannerSelectDriver(rows=rows), dimensions=2, normalize=False)
    with pytest.raises(DataError):
        await embedder.embed_documents(["alpha", "beta"])


@pytest.mark.anyio
async def test_spanner_embedder_returns_driver_vectors() -> None:
    """Rows map to texts in order, including the nested ``values`` shape."""
    driver = _StubSpannerSelectDriver(rows=[{"embedding": [0.6, 0.8]}, {"embedding": {"values": [0.0, 1.0]}}])
    embedder = SpannerEmbeddingPushdown(driver, dimensions=2, normalize=False)
    batch = await embedder.embed_documents(["alpha", "beta"])
    assert batch.to_list() == [pytest.approx([0.6, 0.8]), pytest.approx([0.0, 1.0])]
    assert driver.calls[0][1] == {"texts": ["alpha", "beta"]}


def test_spanner_embedder_builders_reject_invalid_identifiers() -> None:
    """Spanner SQL builders reject model, table, column, and distance values that are not identifiers."""
    driver = _StubSpannerSelectDriver()
    with pytest.raises(ValueError, match="model_endpoint"):
        SpannerEmbeddingPushdown(driver, model_endpoint="m, (SELECT 1)) --").build_generate_embedding_sql()
    embedder = SpannerEmbeddingPushdown(driver)
    with pytest.raises(ValueError, match="base_table"):
        embedder.build_vector_search_sql("docs; DROP TABLE docs")
    with pytest.raises(ValueError, match="embedding_column"):
        embedder.build_vector_search_sql("docs", embedding_column="embedding) --")
    bad_dist: Any = "MANHATTAN"
    with pytest.raises(ValueError, match="distance_type"):
        embedder.build_vector_search_sql("docs", distance_type=bad_dist)


@pytest.mark.parametrize("use_ai_function", [False, True], ids=["ml-predict", "ai-generate"])
def test_spanner_embedder_generate_sql_orders_rows_by_input_index(use_ai_function: bool) -> None:
    """The generated SQL carries the input offset through the model and orders the output by it."""
    sql = SpannerEmbeddingPushdown(
        _StubSpannerSelectDriver(), use_ai_function=use_ai_function
    ).build_generate_embedding_sql()
    assert sql.startswith("SELECT embeddings.values AS embedding, idx FROM ")
    assert "(SELECT content, idx FROM UNNEST(@texts) AS content WITH OFFSET AS idx)" in sql
    assert sql.endswith(") ORDER BY idx")


def test_spanner_client_invalid_params_raise_typed_error() -> None:
    """Sync binding raises SpannerError with INVALID_ARGUMENT for malformed parameters."""
    client = SyncSpannerClient(database="projects/p/instances/i/databases/d", endpoint="http://127.0.0.1:9")
    with pytest.raises(SpannerError) as excinfo:
        client.query("SELECT 1", "not json")
    assert excinfo.value.code == 3
    assert excinfo.value.code_name == "INVALID_ARGUMENT"
    assert isinstance(excinfo.value, VertebraError)


@pytest.mark.anyio
async def test_spanner_client_invalid_params_raise_typed_error_async() -> None:
    """Async binding raises the same SpannerError as the sync binding."""
    client = AsyncSpannerClient(database="projects/p/instances/i/databases/d", endpoint="http://127.0.0.1:9")
    with pytest.raises(SpannerError) as excinfo:
        await client.query("SELECT 1", "not json")
    assert excinfo.value.code == 3


@pytest.mark.parametrize(
    ("code", "expected"),
    [(3, True), (7, True), (9, True), (12, True), (14, True), (5, False), (10, False)],
)
def test_partitioned_query_fallback_uses_status_codes(code: int, expected: bool) -> None:
    """Fallback decisions use canonical codes, not message text."""
    err = SpannerError("partition failure")
    err.code = code
    assert SpannerCore.is_partitioned_query_fallback_error(err) is expected


def test_partitioned_query_fallback_ignores_untyped_errors() -> None:
    """A RuntimeError mentioning a status name is not a fallback signal."""
    assert SpannerCore.is_partitioned_query_fallback_error(RuntimeError("PERMISSION_DENIED")) is False


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "bad_uri",
    [
        "exports/metrics.parquet",
        "memory://exports/metrics.parquet",
        "gs://",
    ],
)
async def test_spanner_staging_rejects_missing_or_ephemeral_memory_store(
    asynchronous: bool,
    bad_uri: str,
) -> None:
    """Spanner ObjectStore export/load rejects relative, memory://, or malformed URIs when store is None."""
    backing = FakeSpannerClient()
    backing.update_ddl(
        ["CREATE TABLE metrics (metric_id INT64 NOT NULL, label STRING(64) NOT NULL) PRIMARY KEY (metric_id)"]
    )
    backing.execute_dml("INSERT INTO metrics (metric_id, label) VALUES (1, 'cpu')")
    if asynchronous:
        driver = AsyncSpannerDriver(SpannerConfig(), client=FakeAsyncSpannerClient(backing))
        try:
            with pytest.raises(ImproperConfigurationError):
                await driver.export_to_object_store("SELECT metric_id, label FROM metrics", None, bad_uri)
            with pytest.raises(ImproperConfigurationError):
                await driver.load_from_object_store("metrics", None, bad_uri)
        finally:
            await driver.close()
    else:
        sync_driver = SyncSpannerDriver(SpannerConfig(), client=backing)
        try:
            with pytest.raises(ImproperConfigurationError):
                sync_driver.export_to_object_store("SELECT metric_id, label FROM metrics", None, bad_uri)
            with pytest.raises(ImproperConfigurationError):
                sync_driver.load_from_object_store("metrics", None, bad_uri)
        finally:
            sync_driver.close()


@pytest.mark.anyio
async def test_spanner_pushdown_ai_function_binds_and_embed_batch() -> None:
    """SpannerEmbeddingPushdown exposes embed_batch and binds AI.GENERATE_EMBEDDING options when enabled."""
    ai_driver = _StubSpannerSelectDriver(rows=[{"embedding": [1.0, 2.0]}, {"embedding": [3.0, 4.0]}])
    ai_embedder = SpannerEmbeddingPushdown(ai_driver, dimensions=2, use_ai_function=True, normalize=False)
    ai_sql = ai_embedder.build_generate_embedding_sql()
    assert (
        "STRUCT(TRUE AS flatten_json_output, @task_type AS task_type, @output_dimensionality AS output_dimensionality)"
        in ai_sql
    )

    batch = await ai_embedder.embed_batch(["alpha", "beta"], task="document")
    assert batch.to_list() == [[1.0, 2.0], [3.0, 4.0]]
    assert ai_driver.calls[0][1] == {
        "texts": ["alpha", "beta"],
        "task_type": "RETRIEVAL_DOCUMENT",
        "output_dimensionality": 2,
    }

    query_driver = _StubSpannerSelectDriver(rows=[{"embedding": [0.5, 1.5]}])
    query_ai = SpannerEmbeddingPushdown(query_driver, dimensions=2, use_ai_function=True, normalize=False)
    await query_ai.embed_query("find me")
    assert query_driver.calls[0][1] == {
        "texts": ["find me"],
        "task_type": "RETRIEVAL_QUERY",
        "output_dimensionality": 2,
    }

    ml_driver = _StubSpannerSelectDriver(rows=[{"embedding": [0.5, 1.5]}])
    ml_embedder = SpannerEmbeddingPushdown(ml_driver, dimensions=2, use_ai_function=False, normalize=False)
    assert "STRUCT(" not in ml_embedder.build_generate_embedding_sql()
    await ml_embedder.embed_query("find me")
    assert ml_driver.calls[0][1] == {"texts": ["find me"]}


@pytest.mark.anyio
@pytest.mark.parametrize("bad_top_k", [0, -1])
async def test_spanner_pushdown_rejects_non_positive_top_k(bad_top_k: int) -> None:
    """SpannerEmbeddingPushdown.similarity_search rejects non-positive top_k."""
    embedder = SpannerEmbeddingPushdown(_StubSpannerSelectDriver(rows=[]), dimensions=2, normalize=False)
    with pytest.raises(ValueError, match="top_k must be positive"):
        await embedder.similarity_search([1.0, 0.0], table="docs", top_k=bad_top_k)


@pytest.mark.anyio
@pytest.mark.parametrize("bad_task", ["", "   ", "unknown_task", "translate"])
@pytest.mark.parametrize("use_ai_function", [True, False])
async def test_spanner_pushdown_rejects_unsupported_task(bad_task: str, use_ai_function: bool) -> None:
    """SpannerEmbeddingPushdown.embed_documents rejects unknown embedding task names before issuing SQL."""
    driver = _StubSpannerSelectDriver(rows=[])
    embedder = SpannerEmbeddingPushdown(driver, dimensions=2, use_ai_function=use_ai_function, normalize=False)
    with pytest.raises(ValueError, match="Unsupported embedding task"):
        await embedder.embed_documents(["alpha"], task=bad_task)
    assert driver.calls == []


@pytest.mark.anyio
@pytest.mark.parametrize("bad_vec", [[True, False], [1.0], [1.0, 2.0, 3.0]])
async def test_spanner_pushdown_rejects_invalid_vector_rows(bad_vec: list[Any]) -> None:
    """SpannerEmbeddingPushdown rejects boolean elements and dimension drift with DataError."""
    bad_embedder = SpannerEmbeddingPushdown(
        _StubSpannerSelectDriver(rows=[{"embedding": bad_vec}]),
        dimensions=2,
        normalize=False,
    )
    with pytest.raises(DataError, match="Spanner embedding row"):
        await bad_embedder.embed_documents(["alpha"])


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("mode", "awaitable_close"),
    [
        pytest.param("sync", False, id="sync"),
        pytest.param("async", False, id="async-sync_close"),
        pytest.param("async", True, id="async-awaitable_close"),
    ],
)
@pytest.mark.parametrize(
    ("with_tx", "fail_rollback", "fail_close"),
    [
        (False, False, False),
        (True, False, False),
        (True, True, False),
        (False, False, True),
        (True, False, True),
    ],
)
async def test_spanner_driver_close_invokes_client_close_and_clears_state(
    mode: Literal["sync", "async"],
    awaitable_close: bool,
    with_tx: bool,
    fail_rollback: bool,
    fail_close: bool,
) -> None:
    """Verify SpannerDriver.close rolls back active tx before client.close, handles sync/async close, and clears state."""
    events: list[tuple[str, bool]] = []
    driver_ref: list[Any] = []

    def _record_rollback() -> None:
        events.append(("rollback", driver_ref[0]._client is not None))
        if fail_rollback:
            msg = "rollback boom"
            raise RuntimeError(msg)

    def _record_close() -> None:
        events.append(("close", driver_ref[0]._client is not None))
        if fail_close:
            msg = "close boom"
            raise RuntimeError(msg)

    class _SpySyncTx:
        @property
        def transaction_id(self) -> bytes:
            return b"spy-tx"

        def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def execute_dml(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        def execute_batch_dml(self, *args: Any, **kwargs: Any) -> list[int]:
            _ = (args, kwargs)
            return []

        def commit(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def rollback(self) -> None:
            _record_rollback()

    class _SpyAsyncTx:
        @property
        def transaction_id(self) -> bytes:
            return b"spy-async-tx"

        async def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def execute_dml(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        async def execute_batch_dml(self, *args: Any, **kwargs: Any) -> list[int]:
            _ = (args, kwargs)
            return []

        async def commit(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def rollback(self) -> None:
            _record_rollback()

    class _SpySyncSpannerClient:
        def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def execute_dml(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        def execute_batch_dml(self, *args: Any, **kwargs: Any) -> list[int]:
            _ = (args, kwargs)
            return []

        def execute_partitioned_dml(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        def apply_mutations(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def load_from_arrow(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        def batch_write(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            _ = (args, kwargs)
            return []

        def update_ddl(self, *args: Any, **kwargs: Any) -> str:
            _ = (args, kwargs)
            return ""

        def partitioned_query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        def begin_read_write_transaction(self, *args: Any, **kwargs: Any) -> _SpySyncTx:
            _ = (args, kwargs)
            return _SpySyncTx()

        def close(self) -> None:
            _record_close()

    class _SpyAsyncSpannerClient:
        async def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def execute_dml(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        async def execute_batch_dml(self, *args: Any, **kwargs: Any) -> list[int]:
            _ = (args, kwargs)
            return []

        async def execute_partitioned_dml(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        async def apply_mutations(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def load_from_arrow(self, *args: Any, **kwargs: Any) -> int:
            _ = (args, kwargs)
            return 0

        async def batch_write(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            _ = (args, kwargs)
            return []

        async def update_ddl(self, *args: Any, **kwargs: Any) -> str:
            _ = (args, kwargs)
            return ""

        async def partitioned_query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def begin_read_write_transaction(self, *args: Any, **kwargs: Any) -> _SpyAsyncTx:
            _ = (args, kwargs)
            return _SpyAsyncTx()

        def close(self) -> Any:
            if awaitable_close:

                async def _finish() -> None:
                    _record_close()

                return _finish()
            _record_close()
            return None

    spy_cls: Any = {"sync": _SpySyncSpannerClient, "async": _SpyAsyncSpannerClient}[mode]
    driver_cls: Any = {"sync": SyncSpannerDriver, "async": AsyncSpannerDriver}[mode]
    spy: Any = spy_cls()
    driver = driver_cls(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="test-db"),
        client=spy,
    )
    driver_ref.append(driver)
    if with_tx:
        await settle(mode, driver.begin())

    if fail_close:
        with pytest.raises(RuntimeError, match="close boom"):
            await settle(mode, driver.close())
    else:
        await settle(mode, driver.close())

    expected: list[tuple[str, bool]] = []
    if with_tx:
        expected.append(("rollback", True))
    expected.append(("close", True))
    assert events == expected
    assert driver._client is None
    assert driver._active_transaction is None
    assert driver._closed is True

    await settle(mode, driver.close())
    assert events == expected


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "method_name",
    [
        "query",
        "execute_dml",
        "execute_batch_dml",
        "execute_partitioned_dml",
        "apply_mutations",
        "batch_write",
        "update_ddl",
        "partitioned_query",
        "begin_read_write_transaction",
    ],
)
async def test_spanner_native_client_close_is_idempotent_and_rejects_operations(
    mode: Literal["sync", "async"],
    method_name: str,
) -> None:
    """Verify native Spanner client close is idempotent and subsequent operations raise SpannerError."""
    client_cls: Any = {"sync": SyncSpannerClient, "async": AsyncSpannerClient}[mode]
    client = client_cls(database="projects/p/instances/i/databases/d", endpoint="http://127.0.0.1:9")
    client.close()
    client.close()

    with pytest.raises(SpannerError) as excinfo:
        if method_name == "query":
            await settle(mode, client.query("SELECT 1"))
        elif method_name == "execute_dml":
            await settle(mode, client.execute_dml("DELETE FROM t WHERE true"))
        elif method_name == "execute_batch_dml":
            await settle(mode, client.execute_batch_dml("[]"))
        elif method_name == "execute_partitioned_dml":
            await settle(mode, client.execute_partitioned_dml("DELETE FROM t WHERE true"))
        elif method_name == "apply_mutations":
            await settle(mode, client.apply_mutations("[]"))
        elif method_name == "batch_write":
            await settle(mode, client.batch_write("[]"))
        elif method_name == "update_ddl":
            await settle(mode, client.update_ddl([]))
        elif method_name == "partitioned_query":
            await settle(mode, client.partitioned_query("SELECT 1"))
        else:
            await settle(mode, client.begin_read_write_transaction())
    assert excinfo.value.code == 9
    assert "Spanner client is closed" in str(excinfo.value)


@pytest.mark.anyio
@pytest.mark.parametrize("source_kind", ["table", "reader", "stream_capsule", "arrow_cursor"])
async def test_spanner_load_from_arrow_routes_c_data_interface_and_wire_commit(source_kind: str) -> None:
    """Verify sync and async Spanner load_from_arrow stream Arrow C Data Interface inputs natively."""
    base_table = pa.table(
        {
            "metric_id": pa.array([101, 102], type=pa.int64()),
            "label": pa.array(["cpu", "mem"], type=pa.string()),
        }
    )

    def _make_source() -> Any:
        if source_kind == "table":
            return base_table
        if source_kind == "reader":
            return pa.RecordBatchReader.from_batches(base_table.schema, base_table.to_batches())
        if source_kind == "stream_capsule":
            return base_table.__arrow_c_stream__()
        return ArrowCursor.from_rows([(101, "cpu"), (102, "mem")], columns=("metric_id", "label"))

    cfg = SpannerConfig(project_id="p", instance_id="i", database_id="d")
    fake_sync = FakeSpannerClient()
    sync_driver = SyncSpannerDriver(cfg, client=fake_sync)
    sync_driver.update_ddl(
        ["CREATE TABLE metrics (metric_id INT64 NOT NULL, label STRING(64)) PRIMARY KEY (metric_id)"]
    )
    assert sync_driver.load_from_arrow("metrics", _make_source(), columns=("metric_id", "label"), upsert=True) == 2
    assert sync_driver.select("SELECT metric_id, label FROM metrics ORDER BY metric_id") == [
        {"metric_id": 101, "label": "cpu"},
        {"metric_id": 102, "label": "mem"},
    ]

    fake_async = FakeAsyncSpannerClient()
    async_driver = AsyncSpannerDriver(cfg, client=fake_async)
    await async_driver.update_ddl(
        ["CREATE TABLE metrics (metric_id INT64 NOT NULL, label STRING(64)) PRIMARY KEY (metric_id)"]
    )
    assert (
        await async_driver.load_from_arrow("metrics", _make_source(), columns=("metric_id", "label"), upsert=False) == 2
    )
    assert await async_driver.select("SELECT metric_id, label FROM metrics ORDER BY metric_id") == [
        {"metric_id": 101, "label": "cpu"},
        {"metric_id": 102, "label": "mem"},
    ]

    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        wire_cfg = SpannerConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        wire_driver = SyncSpannerDriver(wire_cfg)
        try:
            assert wire_driver.load_from_arrow("metrics", _make_source(), columns=("metric_id", "label")) == 2
            assert len(handler.commit_requests) == 1
            mutations = handler.commit_requests[0].mutations
            assert len(mutations) == 2
            assert mutations[0].insert_or_update.table == "metrics"
            assert list(mutations[0].insert_or_update.columns) == ["metric_id", "label"]
        finally:
            wire_driver.close()


@contextlib.contextmanager
def _lazy_wire_server() -> Iterator[tuple[str, str, Any, dict[str, list[Any]]]]:
    """Wrap the in-process Spanner wire server to record Begin/Rollback and emit streaming inline tx metadata."""
    with _in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        tracked: dict[str, list[Any]] = {
            "begin_requests": [],
            "rollback_requests": [],
        }
        orig_begin = handler._begin_transaction
        orig_rollback = handler._rollback
        orig_streaming = handler._execute_streaming_sql

        def _wrapped_begin(request_bytes: bytes, context: Any) -> bytes:
            req = handler._spanner_pb.BeginTransactionRequest.deserialize(request_bytes)
            with handler.lock:
                tracked["begin_requests"].append(req)
            return bytes(orig_begin(request_bytes, context))

        def _wrapped_rollback(request_bytes: bytes, context: Any) -> bytes:
            req = handler._spanner_pb.RollbackRequest.deserialize(request_bytes)
            with handler.lock:
                tracked["rollback_requests"].append(req)
            return bytes(orig_rollback(request_bytes, context))

        def _wrapped_streaming(request_bytes: bytes, context: Any) -> Any:
            pb = handler._spanner_pb
            req = pb.ExecuteSqlRequest.deserialize(request_bytes)
            selector = req.transaction._pb.WhichOneof("selector")
            if selector != "begin":
                yield from orig_streaming(request_bytes, context)
                return
            meta, values, row_count_exact = handler._handle_sql_common(req, context)
            if meta is None:
                meta = pb.ResultSetMetadata(transaction=pb.Transaction(id=b"tx-stream-1"))
            else:
                meta.transaction = pb.Transaction(id=b"tx-stream-1")
            stats = pb.ResultSetStats(row_count_exact=row_count_exact) if row_count_exact is not None else None
            chunk = pb.PartialResultSet(metadata=meta, stats=stats)
            chunk._pb.values.extend(values)
            yield bytes(pb.PartialResultSet.serialize(chunk))

        handler._begin_transaction = _wrapped_begin
        handler._rollback = _wrapped_rollback
        handler._execute_streaming_sql = _wrapped_streaming
        yield endpoint, admin_endpoint, handler, tracked


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("outcome", ["commit", "rollback"])
async def test_spanner_driver_cursor_lazy_begin_lifecycle(
    mode: Literal["sync", "async"],
    outcome: Literal["commit", "rollback"],
) -> None:
    """Verify driver.cursor(lazy_begin=True) avoids BeginTransaction, sends inline begin, and commits or rolls back."""
    driver_cls: Any = {"sync": SyncSpannerDriver, "async": AsyncSpannerDriver}[mode]
    with _lazy_wire_server() as (endpoint, admin_endpoint, handler, tracked):
        cfg = SpannerConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        driver = driver_cls(cfg)
        cur = None
        cur2 = None
        noop_cur = None
        try:
            cur = driver.cursor(lazy_begin=True, transaction_tag="drv-lazy-tag")
            assert handler.rpc_count == 0
            assert tracked["begin_requests"] == []
            assert driver.active_transaction is not None
            assert driver.active_transaction.lazy_begin is True
            assert driver.transaction_id == b""

            await settle(mode, cur.execute("UPDATE t SET v = 1 WHERE true"))
            assert cur.rowcount == 2
            assert tracked["begin_requests"] == []
            first_req = handler.sql_requests[-1]
            assert first_req.transaction._pb.WhichOneof("selector") == "begin"
            assert first_req.transaction.begin._pb.WhichOneof("mode") == "read_write"
            assert first_req.request_options.transaction_tag == "drv-lazy-tag"
            assert driver.transaction_id == b"tx-inline-1"

            cur2 = driver.cursor(lazy_begin=True, request_tag="req-reuse")
            await settle(mode, cur2.execute("SELECT @a AS a, 'x' AS b", {"a": 7}))
            assert await settle(mode, cur2.fetchall()) == [(7, "x")]
            follow_req = handler.sql_requests[-1]
            assert follow_req.transaction._pb.WhichOneof("selector") == "id"
            assert follow_req.transaction.id == b"tx-inline-1"
            assert follow_req.request_options.request_tag == "req-reuse"
            assert tracked["begin_requests"] == []

            if outcome == "commit":
                await settle(mode, driver.commit())
                committed_tx = driver.active_transaction
                assert committed_tx is None
                assert handler.commit_requests[-1].transaction_id == b"tx-inline-1"
            else:
                await settle(mode, driver.rollback())
                rolled_back_tx = driver.active_transaction
                assert rolled_back_tx is None
                assert tracked["rollback_requests"][-1].transaction_id == b"tx-inline-1"

            rpc_before = handler.rpc_count
            commits_before = len(handler.commit_requests)
            rollbacks_before = len(tracked["rollback_requests"])
            noop_cur = driver.cursor(lazy_begin=True)
            noop_tx = driver.active_transaction
            assert noop_tx is not None
            if outcome == "commit":
                await settle(mode, driver.commit())
            else:
                await settle(mode, driver.rollback())
            cleared_tx = driver.active_transaction
            assert cleared_tx is None
            assert handler.rpc_count == rpc_before
            assert len(handler.commit_requests) == commits_before
            assert len(tracked["rollback_requests"]) == rollbacks_before
            assert tracked["begin_requests"] == []
        finally:
            for c in (cur, cur2, noop_cur):
                if c is not None:
                    await settle(mode, c.close())
            await settle(mode, driver.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "staleness_factory",
    [
        lambda: StalenessBound.max_staleness(5000),
        lambda: StalenessBound.exact_staleness(1000),
    ],
    ids=["max-staleness", "exact-staleness"],
)
async def test_spanner_driver_cursor_lazy_begin_rejects_non_strong_staleness(
    mode: Literal["sync", "async"],
    staleness_factory: Callable[[], StalenessBound],
) -> None:
    """Verify driver.cursor(lazy_begin=True) rejects non-strong staleness bounds."""
    driver_cls: Any = {"sync": SyncSpannerDriver, "async": AsyncSpannerDriver}[mode]
    with _lazy_wire_server() as (endpoint, admin_endpoint, handler, _tracked):
        cfg = SpannerConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            endpoint=endpoint,
            admin_endpoint=admin_endpoint,
        )
        driver = driver_cls(cfg)
        try:
            with pytest.raises(NotSupportedError, match="lazy_begin"):
                driver.cursor(staleness=staleness_factory(), lazy_begin=True)
            assert driver.active_transaction is None
            assert handler.rpc_count == 0
        finally:
            await settle(mode, driver.close())


class _RecordingSyncReadWriteTx(FakeSyncReadWriteTransaction):
    """FakeSyncReadWriteTransaction recording DML, batch-DML, and commit calls."""

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> int:
        cast_client = self._client
        assert isinstance(cast_client, _RecordingSpannerClient)
        cast_client.dml_calls.append(("tx_dml", sql))
        return super().execute_dml(sql, params_json, request_tag)

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
    ) -> list[int]:
        cast_client = self._client
        assert isinstance(cast_client, _RecordingSpannerClient)
        decoded = decode_json(statements_json) if statements_json else []
        cast_client.dml_calls.append(("tx_batch_dml", [str(item.get("sql", "")) for item in decoded]))
        return super().execute_batch_dml(statements_json, request_tag)

    def commit(self, mutations_json: str | None = None) -> dict[str, Any]:
        cast_client = self._client
        assert isinstance(cast_client, _RecordingSpannerClient)
        cast_client.tx_commits.append(self._transaction_id)
        return super().commit(mutations_json)


class _RecordingSpannerClient(FakeSpannerClient):
    """FakeSpannerClient recording client-level and transaction-level DML/batch/commit calls."""

    def __init__(self) -> None:
        super().__init__()
        self.dml_calls: list[tuple[str, Any]] = []
        self.tx_commits: list[bytes] = []

    def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> FakeSyncReadWriteTransaction:
        with self._lock:
            self._tx_counter += 1
            tx_id = f"fake-tx-{self._tx_counter}".encode()
            self.begin_tx_calls.append(
                {
                    "transaction_id": tx_id,
                    "transaction_tag": transaction_tag,
                    "previous_transaction_id": previous_transaction_id,
                    "exclude_txn_from_change_streams": exclude_txn_from_change_streams,
                    "max_commit_delay_ms": max_commit_delay_ms,
                }
            )
            return _RecordingSyncReadWriteTx(
                self,
                tx_id,
                max_commit_delay_ms=max_commit_delay_ms,
            )

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> int:
        self.dml_calls.append(("client_dml", sql))
        return super().execute_dml(sql, params_json, request_tag, transaction_tag)

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> list[int]:
        decoded = decode_json(statements_json) if statements_json else []
        self.dml_calls.append(("client_batch_dml", [str(item.get("sql", "")) for item in decoded]))
        return super().execute_batch_dml(statements_json, request_tag, transaction_tag)


def _make_recording_spanner_driver(mode: Literal["sync", "async"]) -> tuple[Any, _RecordingSpannerClient]:
    cfg = SpannerConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="pipe-db",
    )
    sync_client = _RecordingSpannerClient()
    driver: Any = (
        SyncSpannerDriver(cfg, client=sync_client)
        if mode == "sync"
        else AsyncSpannerDriver(cfg, client=FakeAsyncSpannerClient(sync_client))
    )
    return driver, sync_client


def test_spanner_pipeline_package_exports_and_capabilities() -> None:
    """Spanner pipeline classes export identically from package root and satisfy pipeline protocols."""
    assert SyncSpannerPipeline is DirectSyncSpannerPipeline
    assert AsyncSpannerPipeline is DirectAsyncSpannerPipeline
    cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="cap-db")
    sync_driver = SyncSpannerDriver(cfg, client=FakeSpannerClient())
    async_driver = AsyncSpannerDriver(cfg, client=FakeAsyncSpannerClient())
    try:
        assert isinstance(sync_driver, SyncPipelineCapable)
        assert isinstance(async_driver, AsyncPipelineCapable)
        assert isinstance(sync_driver.pipeline(), SyncSpannerPipeline)
        assert isinstance(async_driver.pipeline(), AsyncSpannerPipeline)
    finally:
        sync_driver.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_pipeline_coalesces_contiguous_dml_and_preserves_order(
    mode: Literal["sync", "async"],
) -> None:
    """Contiguous DML operations coalesce into execute_batch_dml while single ops, DDL, and selects keep FIFO order."""
    driver, rec = _make_recording_spanner_driver(mode)
    try:
        await settle(
            mode,
            driver.update_ddl(
                [
                    """
                    CREATE TABLE singers (
                        singer_id INT64 NOT NULL,
                        name STRING(256) NOT NULL
                    ) PRIMARY KEY (singer_id)
                    """
                ]
            ),
        )

        if mode == "sync":
            with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO singers (singer_id, name) VALUES (@id, @name)", {"id": 1, "name": "Ada"})
                pipe.execute("INSERT INTO singers (singer_id, name) VALUES (@id, @name)", {"id": 2, "name": "Grace"})
                pipe.select("SELECT singer_id, name FROM singers ORDER BY singer_id", schema_type=_SingerRow)
                pipe.execute("UPDATE singers SET name = @name WHERE singer_id = @id", {"id": 1, "name": "Ada L."})
                pipe.select("SELECT singer_id, name FROM singers WHERE singer_id = @id", {"id": 1})
                results = pipe.results()
        else:
            async with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO singers (singer_id, name) VALUES (@id, @name)", {"id": 1, "name": "Ada"})
                pipe.execute("INSERT INTO singers (singer_id, name) VALUES (@id, @name)", {"id": 2, "name": "Grace"})
                pipe.select("SELECT singer_id, name FROM singers ORDER BY singer_id", schema_type=_SingerRow)
                pipe.execute("UPDATE singers SET name = @name WHERE singer_id = @id", {"id": 1, "name": "Ada L."})
                pipe.select("SELECT singer_id, name FROM singers WHERE singer_id = @id", {"id": 1})
                results = await pipe.results()

        assert results == [
            1,
            1,
            [_SingerRow(singer_id=1, name="Ada"), _SingerRow(singer_id=2, name="Grace")],
            1,
            [{"singer_id": 1, "name": "Ada L."}],
        ]
        assert rec.dml_calls == [
            (
                "tx_batch_dml",
                [
                    "INSERT INTO singers (singer_id, name) VALUES (@id, @name)",
                    "INSERT INTO singers (singer_id, name) VALUES (@id, @name)",
                ],
            ),
            ("tx_dml", "UPDATE singers SET name = @name WHERE singer_id = @id"),
        ]

        rec.dml_calls.clear()
        begin_before = len(rec.begin_tx_calls)
        if mode == "sync":
            with driver.pipeline(transaction=False) as ddl_pipe:
                ddl_pipe.execute("CREATE TABLE albums (album_id INT64 NOT NULL) PRIMARY KEY (album_id)")
                ddl_pipe.execute("INSERT INTO albums (album_id) VALUES (@id)", {"id": 10})
                ddl_pipe.execute("INSERT INTO albums (album_id) VALUES (@id)", {"id": 20})
        else:
            async with driver.pipeline(transaction=False) as ddl_pipe:
                ddl_pipe.execute("CREATE TABLE albums (album_id INT64 NOT NULL) PRIMARY KEY (album_id)")
                ddl_pipe.execute("INSERT INTO albums (album_id) VALUES (@id)", {"id": 10})
                ddl_pipe.execute("INSERT INTO albums (album_id) VALUES (@id)", {"id": 20})

        assert len(rec.begin_tx_calls) == begin_before
        assert rec.dml_calls == [
            ("client_dml", "INSERT INTO albums (album_id) VALUES (@id)"),
            ("client_dml", "INSERT INTO albums (album_id) VALUES (@id)"),
        ]
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM albums")) == 2
    finally:
        await settle(mode, driver.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_pipeline_transaction_lifecycle(
    mode: Literal["sync", "async"],
) -> None:
    """Pipeline opens RW transactions lazily, commits on clean exit, rolls back on error, and joins outer txs."""
    driver, rec = _make_recording_spanner_driver(mode)
    try:
        await settle(
            mode,
            driver.update_ddl(
                [
                    """
                    CREATE TABLE singers (
                        singer_id INT64 NOT NULL,
                        name STRING(256) NOT NULL
                    ) PRIMARY KEY (singer_id)
                    """
                ]
            ),
        )

        if mode == "sync":
            with driver.pipeline() as empty_pipe:
                assert empty_pipe.results() == []
        else:
            async with driver.pipeline() as empty_pipe:
                assert await empty_pipe.results() == []
        assert rec.begin_tx_calls == []
        assert rec.tx_commits == []
        assert rec.tx_rollbacks == []
        assert not driver.in_transaction

        if mode == "sync":
            with driver.pipeline(
                transaction_tag="pipe-tag",
                max_commit_delay_ms=25,
                exclude_txn_from_change_streams=True,
            ) as lazy_pipe:
                lazy_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (1, 'Ada')")
                assert not bool(driver.in_transaction)
                assert rec.begin_tx_calls == []
                assert lazy_pipe.results() == [1]
                assert bool(driver.in_transaction)
        else:
            async with driver.pipeline(
                transaction_tag="pipe-tag",
                max_commit_delay_ms=25,
                exclude_txn_from_change_streams=True,
            ) as lazy_pipe:
                lazy_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (1, 'Ada')")
                assert not bool(driver.in_transaction)
                assert rec.begin_tx_calls == []
                assert await lazy_pipe.results() == [1]
                assert bool(driver.in_transaction)

        assert not bool(driver.in_transaction)
        assert len(rec.begin_tx_calls) == 1
        assert rec.begin_tx_calls[0]["transaction_tag"] == "pipe-tag"
        assert rec.begin_tx_calls[0]["max_commit_delay_ms"] == 25
        assert rec.begin_tx_calls[0]["exclude_txn_from_change_streams"] is True
        assert len(rec.tx_commits) == 1

        if mode == "sync":
            with pytest.raises(RuntimeError, match="abort-body"), driver.pipeline() as err_pipe:
                err_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (2, 'RolledBack')")
                assert err_pipe.results() == [1]
                raise RuntimeError("abort-body")
        else:
            with pytest.raises(RuntimeError, match="abort-body"):
                async with driver.pipeline() as err_pipe:
                    err_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (2, 'RolledBack')")
                    assert await err_pipe.results() == [1]
                    raise RuntimeError("abort-body")
        assert not bool(driver.in_transaction)
        assert len(rec.tx_rollbacks) == 1
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM singers")) == 1

        if mode == "sync":
            with driver.pipeline() as sql_err_pipe:
                sql_err_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (3, 'PreFail')")
                sql_err_pipe.execute("INSERT INTO missing_table (id) VALUES (1)")
                with pytest.raises(sqlite3.OperationalError, match="missing_table"):
                    sql_err_pipe.results()
                sql_err_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (4, 'NeverRuns')")
                assert sql_err_pipe.results() == []
        else:
            async with driver.pipeline() as sql_err_pipe:
                sql_err_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (3, 'PreFail')")
                sql_err_pipe.execute("INSERT INTO missing_table (id) VALUES (1)")
                with pytest.raises(sqlite3.OperationalError, match="missing_table"):
                    await sql_err_pipe.results()
                sql_err_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (4, 'NeverRuns')")
                assert await sql_err_pipe.results() == []
        assert not bool(driver.in_transaction)
        assert len(rec.tx_rollbacks) == 2
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM singers")) == 1

        begins_before_outer = len(rec.begin_tx_calls)
        commits_before_outer = len(rec.tx_commits)
        if mode == "sync":
            with driver.transaction():
                assert bool(driver.in_transaction)
                with driver.pipeline() as nested_pipe:
                    nested_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (5, 'OuterA')")
                    nested_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (6, 'OuterB')")
                assert bool(driver.in_transaction)
                assert len(rec.tx_commits) == commits_before_outer
        else:
            async with driver.transaction():
                assert bool(driver.in_transaction)
                async with driver.pipeline() as nested_pipe:
                    nested_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (5, 'OuterA')")
                    nested_pipe.execute("INSERT INTO singers (singer_id, name) VALUES (6, 'OuterB')")
                assert bool(driver.in_transaction)
                assert len(rec.tx_commits) == commits_before_outer

        assert not bool(driver.in_transaction)
        assert len(rec.begin_tx_calls) == begins_before_outer + 1
        assert len(rec.tx_commits) == commits_before_outer + 1
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM singers")) == 3
    finally:
        await settle(mode, driver.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_pipeline_sqlspec_execute_stack_integration(
    mode: Literal["sync", "async"],
) -> None:
    """SQLSpec execute_stack routes mixed StatementStacks through driver.pipeline() and coalesces contiguous DML."""
    driver, rec = _make_recording_spanner_driver(mode)
    sqlspec_driver: Any = (
        SQLSpecSpannerSyncDriver(driver, read_only=False)
        if mode == "sync"
        else SQLSpecSpannerAsyncDriver(driver, read_only=False)
    )
    try:
        await settle(
            mode,
            driver.update_ddl(
                [
                    """
                    CREATE TABLE items (
                        id INT64 NOT NULL,
                        label STRING(128) NOT NULL
                    ) PRIMARY KEY (id)
                    """
                ]
            ),
        )
        stack = (
            StatementStack()
            .push_execute("INSERT INTO items (id, label) VALUES (1, 'alpha')")
            .push_execute("INSERT INTO items (id, label) VALUES (2, 'beta')")
            .push_execute("SELECT id, label FROM items ORDER BY id")
            .push_execute("UPDATE items SET label = 'gamma' WHERE id = 1")
            .push_execute("SELECT id, label FROM items WHERE id = 1")
        )
        results = await settle(mode, sqlspec_driver.execute_stack(stack))
        assert len(results) == 5
        assert results[0].rows_affected == 1
        assert results[1].rows_affected == 1
        assert results[2].get_result().get_data() == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]
        assert results[3].rows_affected == 1
        assert results[4].get_result().get_data() == [{"id": 1, "label": "gamma"}]
        assert rec.dml_calls == [
            (
                "tx_batch_dml",
                [
                    "INSERT INTO items (id, label) VALUES (1, 'alpha')",
                    "INSERT INTO items (id, label) VALUES (2, 'beta')",
                ],
            ),
            ("tx_dml", "UPDATE items SET label = 'gamma' WHERE id = 1"),
        ]
        assert len(rec.begin_tx_calls) == 1
        assert len(rec.tx_commits) == 1
        assert driver.in_transaction is False
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("INSERT INTO t (id) VALUES (1)", True),
        ("  -- lead\n@{FORCE_INDEX=idx} /* c */ UPDATE t SET v = 1 WHERE true", True),
        ("DELETE FROM t WHERE id = @id", True),
        ("WITH cte AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM cte", True),
        (
            "@{OPTIMIZER_VERSION=1} WITH RECURSIVE c(id) AS (SELECT 1), \"update\" AS (SELECT ')' AS p, $$RETURNING$$ AS q) DELETE FROM t WHERE id IN (SELECT id FROM c)",
            True,
        ),
        ("UPDATE t SET note = 'THEN RETURN id RETURNING *' WHERE id = 1", True),
        ("SELECT 1", False),
        ("WITH cte AS (SELECT 1) SELECT * FROM cte", False),
        ("WITH cte AS (INSERT INTO t (id) VALUES (1) RETURNING id) SELECT * FROM cte", False),
        ("@{LOCK_SCANNED_RANGES=exclusive} CREATE TABLE t2 (id INT64) PRIMARY KEY (id)", False),
        ("ALTER TABLE t ADD COLUMN c STRING(MAX)", False),
        ("DROP INDEX idx", False),
        ("INSERT INTO t (id) VALUES (1) THEN RETURN id", False),
        ("UPDATE t SET v = 1 WHERE true THEN RETURN v", False),
        ("DELETE FROM t WHERE id = 1 RETURNING id", False),
        ("WITH cte AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM cte THEN RETURN id", False),
    ],
)
def test_spanner_pipeline_batch_dml_classifier(sql: str, expected: bool) -> None:
    """Positive batch-DML classifier accepts only non-returning top-level DML and excludes selects, returning DML, and hinted DDL."""
    from vertebra.db.adapters.spanner.pipeline import _is_batch_dml_eligible

    assert _is_batch_dml_eligible(sql) is expected


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_pipeline_excludes_select_returning_dml_and_hinted_ddl_from_batch_dml(
    mode: Literal["sync", "async"],
) -> None:
    """Pipeline runs SELECT, THEN RETURN/RETURNING, and hinted DDL outside execute_batch_dml while batching plain DML."""
    from vertebra.db.adapters.spanner.pipeline import _partition_pipeline_ops

    ops = [
        ("execute", "INSERT INTO t (id) VALUES (@a)", {"a": 1}, None),
        ("execute", "WITH c AS (SELECT 2 AS id) INSERT INTO t (id) SELECT id FROM c", None, None),
        ("execute", "SELECT 1", None, None),
        ("execute", "INSERT INTO t (id) VALUES (@a)", {"a": 3}, None),
        ("execute", "UPDATE t SET v = 1 WHERE id = @a THEN RETURN id", {"a": 3}, None),
        ("execute", "DELETE FROM t WHERE id = @a RETURNING id", {"a": 4}, None),
        ("execute", "@{OPTIMIZER_VERSION=1} CREATE TABLE extra (id INT64) PRIMARY KEY (id)", None, None),
        ("execute", "UPDATE t SET note = 'RETURNING' WHERE id = @a", {"a": 5}, None),
        ("execute", "DELETE FROM t WHERE id = @a", {"a": 6}, None),
    ]
    steps = _partition_pipeline_ops(ops, batch_dml=True)
    assert [(kind, first if kind != "batch_dml" else [s for s, _ in first]) for kind, first, _, _ in steps] == [
        (
            "batch_dml",
            ["INSERT INTO t (id) VALUES (@a)", "WITH c AS (SELECT 2 AS id) INSERT INTO t (id) SELECT id FROM c"],
        ),
        ("execute", "SELECT 1"),
        ("execute", "INSERT INTO t (id) VALUES (@a)"),
        ("execute", "UPDATE t SET v = 1 WHERE id = @a THEN RETURN id"),
        ("execute", "DELETE FROM t WHERE id = @a RETURNING id"),
        ("execute", "@{OPTIMIZER_VERSION=1} CREATE TABLE extra (id INT64) PRIMARY KEY (id)"),
        ("batch_dml", ["UPDATE t SET note = 'RETURNING' WHERE id = @a", "DELETE FROM t WHERE id = @a"]),
    ]

    driver, rec = _make_recording_spanner_driver(mode)
    try:
        await settle(
            mode,
            driver.update_ddl(["CREATE TABLE items (id INT64 NOT NULL, label STRING(128)) PRIMARY KEY (id)"]),
        )
        if mode == "sync":
            with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO items (id, label) VALUES (1, 'a')")
                pipe.execute("INSERT INTO items (id, label) VALUES (2, 'b')")
                pipe.execute("SELECT id, label FROM items ORDER BY id")
                pipe.execute("INSERT INTO items (id, label) VALUES (3, 'c') RETURNING id")
                pipe.execute("UPDATE items SET label = 'd' WHERE id = 1")
                pipe.execute("DELETE FROM items WHERE id = 2")
                _ = pipe.results()
        else:
            async with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO items (id, label) VALUES (1, 'a')")
                pipe.execute("INSERT INTO items (id, label) VALUES (2, 'b')")
                pipe.execute("SELECT id, label FROM items ORDER BY id")
                pipe.execute("INSERT INTO items (id, label) VALUES (3, 'c') RETURNING id")
                pipe.execute("UPDATE items SET label = 'd' WHERE id = 1")
                pipe.execute("DELETE FROM items WHERE id = 2")
                _ = await pipe.results()

        assert rec.dml_calls == [
            (
                "tx_batch_dml",
                [
                    "INSERT INTO items (id, label) VALUES (1, 'a')",
                    "INSERT INTO items (id, label) VALUES (2, 'b')",
                ],
            ),
            ("tx_dml", "INSERT INTO items (id, label) VALUES (3, 'c') RETURNING id"),
            (
                "tx_batch_dml",
                [
                    "UPDATE items SET label = 'd' WHERE id = 1",
                    "DELETE FROM items WHERE id = 2",
                ],
            ),
        ]
    finally:
        await settle(mode, driver.close())
