"""Unit tests for BigQuery Object Tables hydration, presigning, and Arrow ObjectStore integration."""

from __future__ import annotations

from pathlib import Path

import msgspec
import pytest

from tests.unit.db.adapters.bigquery._doubles import MockBigQueryRestServer
from vertebra.db import (
    ArrowCursor,
)
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    ObjectRef,
    ObjectTableConfig,
)
from vertebra.db.adapters.bigquery.object_tables import (
    hydrate_object_refs_async,
    hydrate_object_refs_sync,
)
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.storage import SigningConfig, SyncObjectStore


@pytest.mark.anyio
async def test_async_bigquery_driver_arrow_object_store_and_object_tables(tmp_path: Path) -> None:
    """Verify AsyncBigQueryDriver, ArrowCursor, multicloud ObjectStore stage/load, and ObjectRef presigning."""
    server = MockBigQueryRestServer()
    try:
        cfg = BigQueryConfig(
            project_id="test-proj",
            dataset_id="analytics",
            rest_endpoint=f"http://{server.host_port}",
        )
        store = SyncObjectStore(
            f"file://{tmp_path}",
            signing=SigningConfig(
                provider="hmac",
                hmac_secret="test-bq-signing-secret",
                endpoint="https://storage.example.com",
            ),
        )
        backend = ObjectStoreBackend(f"file://{tmp_path}/warehouse", store=store)

        async with AsyncBigQueryDriver(cfg) as driver:
            cursor = await driver.select_to_arrow("SELECT id, name, score FROM metrics")
            assert isinstance(cursor, ArrowCursor)
            assert cursor.row_count == 2
            assert cursor.to_pylist() == [
                {"id": 1, "name": "alpha", "score": 9.5},
                {"id": 2, "name": "beta", "score": 4.25},
            ]

            exported_count = await driver.export_to_object_store(
                "SELECT id, name, score FROM metrics",
                f"file://{tmp_path}/warehouse/exports/metrics.parquet",
                store=backend,
                format="parquet",
            )
            assert exported_count == 2

            loaded_count = await driver.load_from_object_store(
                "analytics.metrics",
                f"file://{tmp_path}/warehouse/exports/metrics.parquet",
                store=backend,
                format="parquet",
            )
            assert loaded_count == 2

            gcs_export_rows = await driver.export_to_object_store(
                "analytics.metrics",
                "gs://my-export-bucket/metrics/*.parquet",
                format="parquet",
                compression="ZSTD",
            )
            assert gcs_export_rows == 1

            obj_cfg = ObjectTableConfig(
                table_name="analytics.object_table_docs",
                connection_id="us.gcs-conn",
                uris=("gs://my-bucket/docs/*",),
                max_staleness="INTERVAL 1 HOUR",
                metadata_cache_mode="AUTOMATIC",
            )
            ddl = obj_cfg.create_object_table_sql()
            assert "CREATE EXTERNAL TABLE IF NOT EXISTS `analytics`.`object_table_docs`" in ddl
            assert "WITH CONNECTION `us.gcs-conn`" in ddl
            assert "WITH MAX STALENESS INTERVAL 1 HOUR" in ddl
            assert "object_metadata = 'SIMPLE'" in ddl

            hyphen_ddl = ObjectTableConfig(
                table_name="analytics.object-table-docs",
                connection_id="us.gcs-conn",
                uris=("gs://my-bucket/docs/*",),
            ).create_object_table_sql()
            assert "CREATE EXTERNAL TABLE IF NOT EXISTS `analytics`.`object-table-docs`" in hyphen_ddl

            with pytest.raises(ValueError, match="table_name"):
                ObjectTableConfig(
                    table_name="bad-dataset.object_table_docs",
                    connection_id="us.gcs-conn",
                    uris=("gs://my-bucket/docs/*",),
                ).create_object_table_sql()

            with pytest.raises(ValueError, match="connection_id"):
                ObjectTableConfig(
                    table_name="analytics.object_table_docs",
                    connection_id="us.gcs-conn`; DROP TABLE x",
                    uris=("gs://my-bucket/docs/*",),
                ).create_object_table_sql()

            await driver.create_object_table(obj_cfg)
            refs: list[ObjectRef] = await driver.list_object_table_refs(
                obj_cfg,
                store=store,
                expires_in_secs=1800,
            )
            assert len(refs) == 1
            assert refs[0].uri == "gs://my-bucket/docs/report.pdf"
            assert refs[0].content_type == "application/pdf"
            assert refs[0].size == 2048
            assert refs[0].signed_url is not None
            assert "X-Vtb-Signature=" in refs[0].signed_url
    finally:
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_bigquery_object_table_hydration_and_presigning(
    tmp_path: Path,
    asynchronous: bool,
) -> None:
    """Verify ObjectTableConfig and module functions hydrate and presign ObjectRef entries."""
    signing = SigningConfig(
        provider="hmac",
        hmac_secret="test-secret-key-32-bytes-minimum!",
        endpoint="https://storage.example.com",
    )
    store = SyncObjectStore(f"file://{tmp_path}", signing=signing)
    raw_rows = [
        {
            "uri": "gs://test-bucket/docs/report.pdf",
            "generation": 101,
            "content_type": "application/pdf",
            "size": 2048,
            "md5_hash": "abc123md5",
            "updated": "2026-11-14T00:00:00Z",
        },
        {
            "uri": "gs://test-bucket/images/logo.png",
            "generation": 102,
            "content_type": "image/png",
            "size": 4096,
            "md5_hash": "def456md5",
            "updated": "2026-11-14T01:00:00Z",
        },
    ]
    cfg = ObjectTableConfig(
        table_name="analytics.docs_obj",
        connection_id="us.gcs-conn",
        uris=("gs://test-bucket/docs/*",),
    )
    try:
        if asynchronous:
            async_store = store.to_async()
            try:
                refs = await cfg.hydrate_object_refs_async(raw_rows, async_store)
                assert len(refs) == 2
                assert refs[0].signed_url is not None
                assert refs[0].signed_url.startswith("https://storage.example.com/")
                assert "docs/report.pdf" in refs[0].signed_url
                assert "X-Vtb-Signature=" in refs[0].signed_url
                assert refs[0].uri == "gs://test-bucket/docs/report.pdf"
                assert refs[0].size == 2048
                unsigned_refs = [msgspec.structs.replace(r, signed_url=None) for r in refs]
                fn_refs = await hydrate_object_refs_async(unsigned_refs, async_store)
                assert len(fn_refs) == 2
                assert fn_refs[1].signed_url is not None
                assert fn_refs[1].signed_url.startswith("https://storage.example.com/")
                assert "images/logo.png" in fn_refs[1].signed_url
                assert "X-Vtb-Signature=" in fn_refs[1].signed_url
                assert fn_refs[1].size == 4096
            finally:
                async_store.close()
        else:
            refs = cfg.hydrate_object_refs_sync(raw_rows, store)
            assert len(refs) == 2
            assert refs[0].signed_url is not None
            assert refs[0].signed_url.startswith("https://storage.example.com/")
            assert "docs/report.pdf" in refs[0].signed_url
            assert "X-Vtb-Signature=" in refs[0].signed_url
            assert refs[0].uri == "gs://test-bucket/docs/report.pdf"
            assert refs[0].size == 2048
            unsigned_refs = [msgspec.structs.replace(r, signed_url=None) for r in refs]
            fn_refs = hydrate_object_refs_sync(unsigned_refs, store)
            assert len(fn_refs) == 2
            assert fn_refs[1].signed_url is not None
            assert fn_refs[1].signed_url.startswith("https://storage.example.com/")
            assert "images/logo.png" in fn_refs[1].signed_url
            assert "X-Vtb-Signature=" in fn_refs[1].signed_url
            assert fn_refs[1].size == 4096
    finally:
        store.close()


def test_bigquery_object_table_limit_zero_and_empty_bucket_scheme(tmp_path: Path) -> None:
    """Verify list_from_store_sync respects limit=0 and empty-bucket URIs retain URL scheme."""
    store = SyncObjectStore(f"file://{tmp_path}")
    try:
        (tmp_path / "docs").mkdir()
        (tmp_path / "docs" / "sample.parquet").write_bytes(b"PAR1")
        cfg = ObjectTableConfig(
            table_name="analytics.local_docs",
            connection_id="us.file-conn",
            uris=(f"file://{tmp_path}/docs/*",),
        )
        assert cfg.list_from_store_sync(store, limit=0) == []
        row = ObjectTableConfig._normalize_store_item_to_row(
            {"path": "docs/sample.parquet", "size": 4},
            scheme="file",
            bucket="",
        )
        assert row["uri"] == "file://docs/sample.parquet"
        assert row["size"] == 4
    finally:
        store.close()
