"""Unit tests for BigQuery configuration, core validation, Arrow IPC coercion, imports, and token caches."""

import asyncio
import gc
import importlib
import sys
import weakref
from typing import Any, cast

import pyarrow as pa
import pytest

from vertebra._vertebra import (
    AsyncGcpTokenCache,
    SyncGcpTokenCache,
)
from vertebra.db import (
    ArrowCursor,
    DatabaseRegistry,
)
from vertebra.db.adapters.bigquery import (
    BigQueryConfig,
    BigQueryCore,
    ObjectTableConfig,
    SyncBigQueryDriver,
)
from vertebra.db.adapters.bigquery._native import (
    AsyncBigQueryClient,
    SyncBigQueryClient,
)
from vertebra.typing import (
    ImproperConfigurationError,
    reset_dependency_cache,
)


def test_bigquery_config_dsn_and_registry() -> None:
    """Verify BigQueryConfig.from_dsn, auth options, and DatabaseRegistry routing."""
    cfg = BigQueryConfig.from_dsn(
        "bigquery://analytics-proj/events_ds?location=EU&maximum_bytes_billed=10485760"
        "&priority=BATCH&pool_size=8&arrow_compression=ZSTD&quota_project_id=quota-proj"
    )
    assert cfg.effective_project_id() == "analytics-proj"
    assert cfg.effective_dataset_id() == "events_ds"
    assert cfg.location == "EU"
    assert cfg.maximum_bytes_billed == 10485760
    assert cfg.priority == "BATCH"
    assert cfg.pool_size == 8
    assert cfg.arrow_compression == "ZSTD"
    assert cfg.quota_project_id == "quota-proj"

    with pytest.raises(ImproperConfigurationError, match="Unsupported BigQuery DSN scheme"):
        BigQueryConfig.from_dsn("postgresql://localhost/db")

    reg = DatabaseRegistry()
    dsn = "bigquery://analytics-proj/events_ds?rest_endpoint=http://127.0.0.1:9050"
    reg.register("bq", dsn)
    fp = DatabaseRegistry.pool_fingerprint(dsn)
    assert fp is not None
    assert fp[0] == "bigquery"
    assert fp[1] == "analytics-proj"
    assert fp[2] == "events_ds"
    sync_drv = reg.get_sync_driver("bq")
    assert isinstance(sync_drv, SyncBigQueryDriver)
    assert sync_drv.project_id == "analytics-proj"
    assert sync_drv.dataset_id == "events_ds"


@pytest.mark.parametrize(
    ("raw_table", "expected_quoted"),
    [
        ("metrics", "`metrics`"),
        ("analytics.metrics-2026", "`analytics`.`metrics-2026`"),
        ("my-proj.analytics.metrics", "`my-proj`.`analytics`.`metrics`"),
        ("google.com:corp-proj.analytics.metrics", "`google.com:corp-proj`.`analytics`.`metrics`"),
        ("`google.com:corp-proj`.analytics.`metrics-1`", "`google.com:corp-proj`.`analytics`.`metrics-1`"),
        ("`my-proj.analytics.metrics`", "`my-proj`.`analytics`.`metrics`"),
        (
            "projects/google.com:corp-proj/datasets/analytics/tables/metrics-1",
            "`google.com:corp-proj`.`analytics`.`metrics-1`",
        ),
    ],
)
def test_bigquery_core_validate_and_quote_table_accepts_supported_shapes(
    raw_table: str,
    expected_quoted: str,
) -> None:
    """BigQueryCore and ObjectTableConfig normalize resource paths, domain projects, and backticks."""
    assert BigQueryCore.validate_and_quote_table(raw_table) == expected_quoted
    ddl = ObjectTableConfig(
        table_name=raw_table,
        connection_id="us.gcs-conn",
        uris=("gs://my-bucket/docs/*",),
    ).create_object_table_sql()
    assert f"CREATE EXTERNAL TABLE IF NOT EXISTS {expected_quoted}" in ddl


@pytest.mark.parametrize(
    "bad_table",
    [
        "",
        "   ",
        "analytics.metrics; DROP TABLE x",
        "analytics.metrics -- comment",
        "analytics.metrics /* comment */",
        "analytics.metrics other",
        "analytics.'metrics'",
        "projects/p/datasets/d",
        "projects/`p`/datasets/d/tables/t",
        "a:b:c.ds.tbl",
    ],
)
def test_bigquery_core_validate_and_quote_table_rejects_unsafe_identifiers(bad_table: str) -> None:
    """BigQueryCore.validate_and_quote_table rejects SQL injection tokens and malformed table references."""
    with pytest.raises(ValueError):
        BigQueryCore.validate_and_quote_table(bad_table)


def test_bigquery_core_arrow_ipc_coercion_preserves_bytes_casts_dictionaries_and_splits_oversized_batches() -> None:
    """coerce_arrow_ipc_bytes preserves bytes identity, casts dictionary columns, and splits >9 MiB batches."""
    small_table = pa.Table.from_pydict({"id": [1, 2], "name": ["alpha", "beta"]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, small_table.schema) as writer:
        writer.write_table(small_table)
    raw_bytes = sink.getvalue().to_pybytes()

    assert BigQueryCore.coerce_arrow_ipc_bytes(raw_bytes) is raw_bytes
    in_memory_cursor = ArrowCursor(raw_bytes, used_shm=False)
    assert BigQueryCore.coerce_arrow_ipc_bytes(in_memory_cursor) is raw_bytes

    dict_col = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0], type=pa.int32()),
        pa.array(["alpha", "beta"], type=pa.string()),
    )
    dict_table = pa.Table.from_arrays([pa.array([10, 20, 30]), dict_col], names=["id", "tag"])
    coerced_dict_ipc = BigQueryCore.coerce_arrow_ipc_bytes(dict_table)
    decoded_dict_table = pa.ipc.open_stream(coerced_dict_ipc).read_all()
    assert not pa.types.is_dictionary(decoded_dict_table.schema.field("tag").type)
    assert decoded_dict_table.to_pylist() == [
        {"id": 10, "tag": "alpha"},
        {"id": 20, "tag": "beta"},
        {"id": 30, "tag": "alpha"},
    ]

    row_payload = b"x" * 1024
    oversized_rows = 10_000
    oversized_table = pa.Table.from_pydict(
        {
            "id": list(range(oversized_rows)),
            "payload": [row_payload] * oversized_rows,
        }
    )
    coerced_oversized_ipc = BigQueryCore.coerce_arrow_ipc_bytes(oversized_table)
    reader = pa.ipc.open_stream(coerced_oversized_ipc)
    batches = list(reader)
    assert len(batches) >= 2
    assert sum(batch.num_rows for batch in batches) == oversized_rows
    for batch in batches:
        batch_sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(batch_sink, batch.schema) as batch_writer:
            batch_writer.write_batch(batch)
        assert batch_sink.getvalue().size <= 9 * 1024 * 1024


@pytest.mark.parametrize(
    ("symbol_name", "target_module", "expected_module"),
    [
        ("SyncBigQueryDriver", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.driver"),
        ("SyncBigQueryDriver", "vertebra.db.adapters.bigquery.driver", "vertebra.db.adapters.bigquery.driver"),
        ("SyncBigQueryDriver", "vertebra.db.adapters.bigquery.driver", "vertebra.db.adapters.bigquery.driver"),
        ("AsyncBigQueryDriver", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.driver"),
        ("AsyncBigQueryDriver", "vertebra.db.adapters.bigquery.driver", "vertebra.db.adapters.bigquery.driver"),
        ("AsyncBigQueryDriver", "vertebra.db.adapters.bigquery.driver", "vertebra.db.adapters.bigquery.driver"),
        ("BigQueryCore", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.core"),
        ("BigQueryTableIdentifier", "vertebra.db.adapters.bigquery.core", "vertebra.db.adapters.bigquery.core"),
        ("ObjectRef", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.object_tables"),
        ("ObjectTableConfig", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.object_tables"),
        (
            "hydrate_object_refs_sync",
            "vertebra.db.adapters.bigquery.object_tables",
            "vertebra.db.adapters.bigquery.object_tables",
        ),
        (
            "hydrate_object_refs_async",
            "vertebra.db.adapters.bigquery.object_tables",
            "vertebra.db.adapters.bigquery.object_tables",
        ),
    ],
)
def test_bigquery_submodule_import_identity(
    symbol_name: str,
    target_module: str,
    expected_module: str,
) -> None:
    """Verify BigQuery package exports resolve identically to their owning submodules."""
    mod = importlib.import_module(target_module)
    exp_mod = importlib.import_module(expected_module)
    assert getattr(mod, symbol_name) is getattr(exp_mod, symbol_name)


def test_bigquery_package_import_is_lazy() -> None:
    """Verify importing vertebra.db.adapters.bigquery defers driver and object_tables loading."""
    saved = {
        name: sys.modules.pop(name)
        for name in list(sys.modules)
        if name == "vertebra.db.adapters.bigquery"
        or name.startswith("vertebra.db.adapters.bigquery.")
        or name == "vertebra.db.adapters.bigquery._native"
    }
    reset_dependency_cache("vertebra.db.adapters.bigquery._native")
    try:
        fresh_pkg = importlib.import_module("vertebra.db.adapters.bigquery")
        assert "vertebra.db.adapters.bigquery.driver" not in sys.modules
        assert "vertebra.db.adapters.bigquery.object_tables" not in sys.modules
        assert "vertebra.db.adapters.bigquery._native" not in sys.modules
        assert fresh_pkg.ObjectRef is importlib.import_module("vertebra.db.adapters.bigquery.object_tables").ObjectRef
    finally:
        for name in list(sys.modules):
            if name == "vertebra.db.adapters.bigquery" or name.startswith("vertebra.db.adapters.bigquery."):
                sys.modules.pop(name, None)
        sys.modules.update(saved)
        reset_dependency_cache("vertebra.db.adapters.bigquery._native")


@pytest.mark.parametrize("cache_kind", ["sync", "async", "capsule"])
def test_bigquery_shared_token_cache_and_zero_row_arrow_append(cache_kind: str) -> None:
    """Verify shared GcpTokenCache forwarding, invalid cache rejection, and zero-row Arrow append no-op."""
    sync_cache = SyncGcpTokenCache(
        {"access_token": "bq-shared-tok", "quota_project_id": "bq-quota-proj"},
        ["https://www.googleapis.com/auth/bigquery"],
        allow_ambient_adc=False,
    )
    async_cache = AsyncGcpTokenCache(
        {"access_token": "bq-shared-tok", "quota_project_id": "bq-quota-proj"},
        ["https://www.googleapis.com/auth/bigquery"],
        allow_ambient_adc=False,
    )
    cache_arg: Any = (
        sync_cache if cache_kind == "sync" else async_cache if cache_kind == "async" else sync_cache._capsule()
    )

    sync_client = SyncBigQueryClient(
        project_id="proj-a",
        dataset_id="ds_a",
        rest_endpoint="http://127.0.0.1:9",
        storage_endpoint="http://127.0.0.1:9",
        token_cache=cache_arg,
    )
    async_client = AsyncBigQueryClient(
        project_id="proj-a",
        dataset_id="ds_a",
        rest_endpoint="http://127.0.0.1:9",
        storage_endpoint="http://127.0.0.1:9",
        token_cache=cache_arg,
    )
    try:
        empty_schema = pa.schema([pa.field("id", pa.int64())])
        empty_batch = pa.RecordBatch.from_arrays([pa.array([], type=pa.int64())], schema=empty_schema)
        empty_table = pa.Table.from_batches([empty_batch], schema=empty_schema)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, empty_schema) as writer:
            writer.write_batch(empty_batch)
        empty_ipc = sink.getvalue().to_pybytes()

        assert BigQueryCore.coerce_arrow_ipc_bytes(empty_table) == b""
        assert BigQueryCore.arrow_ipc_bytes_to_dicts(b"") == []
        assert sync_client.append_arrow("events", empty_ipc, "COMMITTED")["appended_rows"] == 0
        assert sync_client.append_arrow("events", empty_table, "COMMITTED")["appended_rows"] == 0

        async def _append_async_empty() -> Any:
            return await async_client.append_arrow("events", empty_ipc, "_default")

        assert asyncio.run(_append_async_empty())["appended_rows"] == 0
    finally:
        sync_client.close()
        async_client.close()

    if cache_kind in {"sync", "async"}:
        cfg = BigQueryConfig(
            project_id="proj-a",
            dataset_id="ds_a",
            rest_endpoint="http://127.0.0.1:9",
            storage_endpoint="http://127.0.0.1:9",
            token_cache=cache_arg,
        )
        cfg_sync = BigQueryCore.create_sync_rust_client(cfg)
        cfg_async = BigQueryCore.create_async_rust_client(cfg)
        cfg_sync.close()
        cfg_async.close()

    with pytest.raises(TypeError, match="token_cache"):
        SyncBigQueryClient(project_id="proj-a", rest_endpoint="http://127.0.0.1:9", token_cache="bad")


@pytest.mark.parametrize("kind", ["sync_client", "async_client", "sync_cursor", "async_cursor"])
def test_bigquery_native_weakref_support(kind: str) -> None:
    """Verify native BigQuery clients and cursors support weak references."""
    if kind == "sync_client":
        target: Any = SyncBigQueryClient(project_id="proj-a", rest_endpoint="http://127.0.0.1:9")
    elif kind == "async_client":
        target = AsyncBigQueryClient(project_id="proj-a", rest_endpoint="http://127.0.0.1:9")
    elif kind == "sync_cursor":
        client: Any = SyncBigQueryClient(project_id="proj-a", rest_endpoint="http://127.0.0.1:9")
        target = client.cursor()
        del client
    else:
        client = AsyncBigQueryClient(project_id="proj-a", rest_endpoint="http://127.0.0.1:9")
        target = client.cursor()
        del client
    ref = weakref.ref(target)
    assert ref() is target
    del target
    gc.collect()
    assert ref() is None


def test_bigquery_config_pool_key_isolates_distinct_token_caches() -> None:
    """Verify distinct token_cache objects produce distinct BigQueryConfig.pool_key() fingerprints."""
    cache_a = SyncGcpTokenCache({"access_token": "tok-a"})
    cache_b = SyncGcpTokenCache({"access_token": "tok-b"})
    cfg_a1 = BigQueryConfig(project_id="proj-a", token_cache=cache_a)
    cfg_a2 = BigQueryConfig(project_id="proj-a", token_cache=cache_a)
    cfg_b = BigQueryConfig(project_id="proj-a", token_cache=cache_b)
    cfg_none = BigQueryConfig(project_id="proj-a")

    assert cfg_a1.pool_key() == cfg_a2.pool_key()
    assert cfg_a1.pool_key() != cfg_b.pool_key()
    assert cfg_a1.pool_key() != cfg_none.pool_key()


@pytest.mark.parametrize(
    ("raw_profile", "expected"),
    [
        ("compatible", "compatible"),
        ("COMPATIBLE", "compatible"),
        ("strict", "strict"),
        (" Strict ", "strict"),
    ],
)
def test_bigquery_config_tls_profile_normalization_and_dsn(raw_profile: str, expected: str) -> None:
    """BigQueryConfig normalizes tls_profile from kwargs and DSN and reflects non-default values in pool_key."""
    default_cfg = BigQueryConfig(project_id="proj-a")
    assert default_cfg.tls_profile == "compatible"

    kw_cfg = BigQueryConfig(project_id="proj-a", tls_profile=cast("Any", raw_profile))
    assert kw_cfg.tls_profile == expected

    dsn_cfg = BigQueryConfig.from_dsn(f"bigquery://proj-a/ds_a?tls_profile={raw_profile.strip()}")
    assert dsn_cfg.tls_profile == expected

    if expected == "strict":
        assert kw_cfg.pool_key() != default_cfg.pool_key()
        assert kw_cfg.pool_key()[-1] == "strict"
    else:
        assert kw_cfg.pool_key() == default_cfg.pool_key()


@pytest.mark.parametrize("bad_profile", ["legacy", "tls13", ""])
def test_bigquery_config_tls_profile_rejects_invalid_values(bad_profile: str) -> None:
    """BigQueryConfig rejects unknown tls_profile values."""
    with pytest.raises(ImproperConfigurationError, match="invalid TLS profile"):
        BigQueryConfig(project_id="proj-a", tls_profile=cast("Any", bad_profile))


@pytest.mark.parametrize(
    ("rest_endpoint", "storage_endpoint", "match"),
    [
        ("http://127.0.0.1:9050", "https://bigquerystorage.googleapis.com:443", "rest_endpoint"),
        ("https://bigquery.googleapis.com", "http://127.0.0.1:9051", "storage_endpoint"),
    ],
)
def test_bigquery_config_strict_tls_profile_rejects_cleartext_endpoints(
    rest_endpoint: str,
    storage_endpoint: str,
    match: str,
) -> None:
    """BigQueryConfig rejects tls_profile='strict' when either endpoint uses cleartext http://."""
    with pytest.raises(ImproperConfigurationError, match=match):
        BigQueryConfig(
            project_id="proj-a",
            rest_endpoint=rest_endpoint,
            storage_endpoint=storage_endpoint,
            tls_profile="strict",
        )


@pytest.mark.parametrize("tls_profile", ["compatible", "strict"])
def test_bigquery_core_forwards_tls_profile_to_native_clients(tls_profile: str) -> None:
    """BigQueryCore forwards tls_profile into native SyncBigQueryClient and AsyncBigQueryClient."""
    cfg = BigQueryConfig(
        project_id="proj-a",
        dataset_id="ds_a",
        access_token="tok-a",
        tls_profile=cast("Any", tls_profile),
    )
    sync_client = BigQueryCore.create_sync_rust_client(cfg)
    async_client = BigQueryCore.create_async_rust_client(cfg)
    try:
        assert sync_client.tls_profile == tls_profile
        assert async_client.tls_profile == tls_profile
    finally:
        sync_client.close()
        async_client.close()
