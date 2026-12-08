"""Unit tests for DuckDB savepoints, delayed-commit pipelines, schema hydration, and resolution identity."""

from __future__ import annotations

import importlib
from typing import Literal

import msgspec
import pytest

from tests.unit.db._pipeline_contract import (
    PIPELINE_EXIT_SCENARIOS,
    PipelineExitScenario,
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from vertebra.db import (
    AsyncPipelineCapable,
    InterfaceError,
    NotFoundError,
    ProgrammingError,
    SyncPipelineCapable,
)
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    AsyncDuckDBPipeline,
    DuckDBConfig,
    DuckDBSecretConfig,
    SyncDuckDBDriver,
    SyncDuckDBPipeline,
)


class _PipelineAbortError(RuntimeError):
    """Sentinel error used to verify delayed-commit pipeline rollback."""


@pytest.mark.anyio
async def test_duckdb_savepoint_and_nested_transaction_lifecycle() -> None:
    """Sync and async drivers support savepoint creation, partial rollback, release, and nested `transaction()`."""
    sync_driver = SyncDuckDBDriver()
    async_driver = AsyncDuckDBDriver()
    try:
        sync_driver.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, note VARCHAR)")
        with pytest.raises((InterfaceError, ProgrammingError)):
            sync_driver.savepoint("sp_outside_tx")

        with sync_driver.transaction():
            sync_driver.execute("INSERT INTO ledger VALUES (1, 'root')")
            sync_driver.savepoint("sp1")
            sync_driver.execute("INSERT INTO ledger VALUES (2, 'branch_a')")
            sync_driver.rollback_to_savepoint("sp1")
            sync_driver.release_savepoint("sp1")
            with pytest.raises(_PipelineAbortError), sync_driver.transaction():
                sync_driver.execute("INSERT INTO ledger VALUES (3, 'nested_aborted')")
                raise _PipelineAbortError("rollback nested savepoint")
            with sync_driver.transaction():
                sync_driver.execute("INSERT INTO ledger VALUES (4, 'nested_kept')")

        assert sync_driver.execute_tuples("SELECT id, note FROM ledger ORDER BY id") == [
            (1, "root"),
            (4, "nested_kept"),
        ]

        await async_driver.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, note VARCHAR)")
        with pytest.raises((InterfaceError, ProgrammingError)):
            await async_driver.savepoint("sp_outside_tx")

        async with async_driver.transaction():
            await async_driver.execute("INSERT INTO ledger VALUES (10, 'async_root')")
            await async_driver.savepoint("sp_async")
            await async_driver.execute("INSERT INTO ledger VALUES (20, 'async_rolled_back')")
            await async_driver.rollback_to_savepoint("sp_async")
            await async_driver.release_savepoint("sp_async")
            with pytest.raises((NotFoundError, ProgrammingError)):
                await async_driver.rollback_to_savepoint("sp_unknown")
            with pytest.raises(_PipelineAbortError):
                async with async_driver.transaction():
                    await async_driver.execute("INSERT INTO ledger VALUES (30, 'async_nested_aborted')")
                    raise _PipelineAbortError("abort async nested")
            async with async_driver.transaction():
                await async_driver.execute("INSERT INTO ledger VALUES (40, 'async_nested_kept')")

        assert await async_driver.execute_tuples("SELECT id, note FROM ledger ORDER BY id") == [
            (10, "async_root"),
            (40, "async_nested_kept"),
        ]
    finally:
        sync_driver.close()
        await async_driver.close()


@pytest.mark.anyio
async def test_duckdb_delayed_commit_sync_and_async_pipelines() -> None:
    """`SyncDuckDBPipeline` and `AsyncDuckDBPipeline` batch operations, nest via savepoints, and roll back on error."""
    sync_driver = SyncDuckDBDriver()
    async_driver = AsyncDuckDBDriver()
    try:
        assert isinstance(sync_driver, SyncPipelineCapable)
        assert isinstance(async_driver, AsyncPipelineCapable)
        sync_driver.execute("CREATE TABLE pipe_items (id INTEGER PRIMARY KEY, label VARCHAR)")

        with sync_driver.pipeline() as pipe:
            assert isinstance(pipe, SyncDuckDBPipeline)
            pipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (1, "one"))
            pipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (2, "two"))
            pipe.select("SELECT id, label FROM pipe_items ORDER BY id")
            out = pipe.results()
        assert out == [1, 1, [{"id": 1, "label": "one"}, {"id": 2, "label": "two"}]]

        with sync_driver.transaction():
            sync_driver.execute("INSERT INTO pipe_items VALUES (3, 'outer_kept')")
            with pytest.raises(_PipelineAbortError), sync_driver.pipeline() as nested_pipe:
                nested_pipe.execute("INSERT INTO pipe_items VALUES (4, 'inner_aborted')")
                nested_pipe.results()
                raise _PipelineAbortError("abort inner pipeline")

        assert sync_driver.execute_tuples("SELECT id, label FROM pipe_items ORDER BY id") == [
            (1, "one"),
            (2, "two"),
            (3, "outer_kept"),
        ]

        await async_driver.execute("CREATE TABLE pipe_items (id INTEGER PRIMARY KEY, label VARCHAR)")
        async with async_driver.pipeline() as apipe:
            assert isinstance(apipe, AsyncDuckDBPipeline)
            apipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (10, "ten"))
            apipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (20, "twenty"))
            apipe.select("SELECT id, label FROM pipe_items ORDER BY id")
            aout = await apipe.results()
        assert aout == [1, 1, [{"id": 10, "label": "ten"}, {"id": 20, "label": "twenty"}]]

        async with async_driver.transaction():
            await async_driver.execute("INSERT INTO pipe_items VALUES (30, 'async_outer_kept')")
            with pytest.raises(_PipelineAbortError):
                async with async_driver.pipeline() as anested_pipe:
                    anested_pipe.execute("INSERT INTO pipe_items VALUES (40, 'async_inner_aborted')")
                    await anested_pipe.results()
                    raise _PipelineAbortError("abort async inner pipeline")

        assert await async_driver.execute_tuples("SELECT id, label FROM pipe_items ORDER BY id") == [
            (10, "ten"),
            (20, "twenty"),
            (30, "async_outer_kept"),
        ]
    finally:
        sync_driver.close()
        await async_driver.close()


class _PipeRow(msgspec.Struct, frozen=True):
    """Typed row struct for verifying pipeline `schema_type` hydration."""

    id: int
    label: str


@pytest.mark.anyio
async def test_duckdb_secret_escaping_notfound_and_pipeline_schema() -> None:
    """Verify secret SQL escaping, native NotFoundError, and pipeline schema_type."""
    escaped_secret = DuckDBSecretConfig(
        name="s3_escaped",
        secret_type="s3",
        provider="config",
        value={
            "key_id": "kid'quote",
            "secret": "sec'quote",
            "region": "us-east-1",
            "endpoint": "127.0.0.1:9000/a'b",
            "use_ssl": False,
        },
        scope=("s3://bucket-a/", "s3://bucket-b/"),
        persistent=False,
        replace=False,
    ).to_create_secret_sql()
    assert escaped_secret.startswith("CREATE TEMPORARY SECRET IF NOT EXISTS s3_escaped (")
    assert "PROVIDER config" in escaped_secret
    assert "KEY_ID 'kid''quote'" in escaped_secret
    assert "SECRET 'sec''quote'" in escaped_secret
    assert "ENDPOINT '127.0.0.1:9000/a''b'" in escaped_secret
    assert "USE_SSL false" in escaped_secret
    assert "SCOPE ['s3://bucket-a/', 's3://bucket-b/']" in escaped_secret

    mapped = DuckDBSecretConfig.from_mapping(
        {
            "name": "mapped_r2",
            "secret_type": "r2",
            "value": {"key_id": "k1", "secret": "s1", "account_id": "acct1"},
            "scope": ["r2://lake/"],
        }
    )
    assert "ACCOUNT_ID 'acct1'" in mapped.to_create_secret_sql()
    assert "SCOPE 'r2://lake/'" in mapped.to_create_secret_sql()

    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(name="bad; DROP TABLE x", value={"secret": "s"}).to_create_secret_sql()
    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(
            name="valid_name",
            secret_type="S3); DROP TABLE x; --",
            value={"secret": "s"},
        ).to_create_secret_sql()
    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(name="valid_name", value={"secret": "line1\nline2"}).to_create_secret_sql()
    with pytest.raises(InterfaceError):
        DuckDBSecretConfig(name="valid_name", value={"bad;key": "v"}).to_create_secret_sql()

    sync_driver = SyncDuckDBDriver()
    async_driver = AsyncDuckDBDriver()
    try:
        sync_driver.execute("CREATE TABLE typed_rows (id INTEGER, label VARCHAR, payload VARCHAR)")
        sync_driver.execute("INSERT INTO typed_rows VALUES (?, ?, ?)", (1, "alpha", (10, 20)))

        assert sync_driver._client is not None
        assert async_driver._client is not None
        with pytest.raises(NotFoundError):
            sync_driver.select_one("SELECT id FROM typed_rows WHERE id = 999")
        with pytest.raises(NotFoundError):
            sync_driver.select_value("SELECT id FROM typed_rows WHERE id = 999")
        with pytest.raises(NotFoundError):
            await async_driver.select_one("SELECT 1 WHERE 1 = 0")
        with pytest.raises(NotFoundError):
            await async_driver.select_value("SELECT 1 WHERE 1 = 0")

        with sync_driver.pipeline() as pipe:
            pipe.select("SELECT id, label FROM typed_rows ORDER BY id", schema_type=_PipeRow)
            typed_sync = pipe.results()
        assert typed_sync == [[_PipeRow(id=1, label="alpha")]]

        await async_driver.execute("CREATE TABLE typed_rows (id INTEGER, label VARCHAR)")
        await async_driver.execute("INSERT INTO typed_rows VALUES (?, ?)", (2, "beta"))
        async with async_driver.pipeline() as apipe:
            apipe.select("SELECT id, label FROM typed_rows ORDER BY id", schema_type=_PipeRow)
            typed_async = await apipe.results()
        assert typed_async == [[_PipeRow(id=2, label="beta")]]

        gen = sync_driver.stream_arrow_batches("SELECT range AS v FROM range(10)", batch_size=2)
        first_batch = next(gen)
        assert len(first_batch) == 2
        gen.close()

        agen = async_driver.stream_arrow_batches("SELECT range AS v FROM range(10)", batch_size=2)
        afirst_batch = await agen.__anext__()
        assert len(afirst_batch) == 2
        await agen.aclose()
    finally:
        sync_driver.close()
        await async_driver.close()


@pytest.mark.parametrize(
    ("symbol_name", "target_module", "expected_module"),
    [
        ("SyncDuckDBDriver", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb._sync"),
        ("SyncDuckDBDriver", "vertebra.db.adapters.duckdb.driver", "vertebra.db.adapters.duckdb._sync"),
        ("SyncDuckDBDriver", "vertebra.db.adapters.duckdb._sync", "vertebra.db.adapters.duckdb._sync"),
        ("AsyncDuckDBDriver", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb._async"),
        ("AsyncDuckDBDriver", "vertebra.db.adapters.duckdb.driver", "vertebra.db.adapters.duckdb._async"),
        ("AsyncDuckDBDriver", "vertebra.db.adapters.duckdb._async", "vertebra.db.adapters.duckdb._async"),
        ("SyncDuckDBPipeline", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb.pipeline"),
        ("SyncDuckDBPipeline", "vertebra.db.adapters.duckdb.pipeline", "vertebra.db.adapters.duckdb.pipeline"),
        ("AsyncDuckDBPipeline", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb.pipeline"),
        ("AsyncDuckDBPipeline", "vertebra.db.adapters.duckdb.pipeline", "vertebra.db.adapters.duckdb.pipeline"),
    ],
)
def test_duckdb_driver_and_pipeline_resolution_identity(
    symbol_name: str,
    target_module: str,
    expected_module: str,
) -> None:
    """Verify DuckDB sync/async driver and pipeline classes resolve identically across import paths."""
    mod = importlib.import_module(target_module)
    exp_mod = importlib.import_module(expected_module)
    assert getattr(mod, symbol_name) is getattr(exp_mod, symbol_name)


_DUCKDB_SKIP_REASON = "vertebra._duckdb native extension is not built"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_duckdb_pipeline_exit_contract(
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """DuckDB pipelines honor flush, commit, discard, and caller transaction ownership."""
    pytest.importorskip("vertebra._duckdb", reason=_DUCKDB_SKIP_REASON)
    sql = PipelineSql(
        create="CREATE TABLE pipeline_exit (id INTEGER PRIMARY KEY, label VARCHAR)",
        insert="INSERT INTO pipeline_exit VALUES (?, ?)",
        select="SELECT id, label FROM pipeline_exit ORDER BY id",
    )
    config = DuckDBConfig(path=":memory:")
    if mode == "sync":
        driver = SyncDuckDBDriver(config)
        try:
            run_sync_pipeline_exit(driver, scenario, sql)
        finally:
            driver.close()
        return
    async_driver = AsyncDuckDBDriver(config)
    try:
        await run_async_pipeline_exit(async_driver, scenario, sql)
    finally:
        await async_driver.close()
