"""Unit tests for DataFusionEngine configuration, table registration, object store reads, and memfd SCM_RIGHTS."""

import os
import re
import socket
import sys
import types
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.json as pa_json
import pyarrow.parquet as pq
import pytest

from vertebra.db import (
    ArrowCursor,
)
from vertebra.db.adapters.datafusion import (
    ARROW_STREAM_MEDIA_TYPE,
    DataFusionConfig,
    DataFusionCore,
    DataFusionEngine,
    TableRegistration,
)
from vertebra.db.driver import NotSupportedError
from vertebra.server.platform import SHMAllocationPolicy
from vertebra.storage import LocalConfig, MemoryConfig, SyncObjectStore
from vertebra.typing import ImproperConfigurationError, MissingDependencyError, reset_dependency_cache
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json

datafusion = import_optional("datafusion")


class _DeterministicDataFrame:
    """In-memory Arrow DataFrame stand-in for SessionContext contract tests."""

    __slots__ = ("_table", "_table_name")

    def __init__(self, table: pa.Table, *, table_name: str | None = None) -> None:
        self._table = table
        self._table_name = table_name

    def to_arrow_table(self) -> pa.Table:
        """Return the underlying normalized PyArrow table."""
        return self._table

    def logical_plan(self) -> str:
        """Return a deterministic logical plan representation."""
        if self._table_name is None:
            return "Projection: 1 AS ok\n  EmptyRelation"
        return f"Projection: *\n  TableScan: {self._table_name}"

    def execution_plan(self) -> str:
        """Return a deterministic physical execution plan representation."""
        if self._table_name is None:
            return "ProjectionExec: expr=[1 as ok]"
        return f"DataSourceExec: table={self._table_name} rows={self._table.num_rows}"

    def explain(self, verbose: bool = False, analyze: bool = False) -> None:
        """Mirror ``datafusion.DataFrame.explain`` returning None."""
        _ = (verbose, analyze)


class _DeterministicSessionContext:
    """Deterministic PyArrow-backed SessionContext double that fails closed on invalid SQL."""

    __slots__ = ("tables",)

    def __init__(self) -> None:
        self.tables: dict[str, pa.Table] = {}

    def register_table(self, name: str, table: Any) -> None:
        """Require a normalized pyarrow.Table during registration."""
        if not isinstance(table, pa.Table):
            msg = f"Expected pyarrow.Table, got {type(table)!r}"
            raise TypeError(msg)
        self.tables[name] = table

    def register_parquet(self, name: str, path: str) -> None:
        """Read a Parquet file into the in-memory session catalog."""
        self.tables[name] = pq.read_table(DataFusionCore.resolve_local_path(path))

    def register_csv(self, name: str, path: str) -> None:
        """Read a CSV file into the in-memory session catalog."""
        self.tables[name] = pa_csv.read_csv(DataFusionCore.resolve_local_path(path))

    def register_json(self, name: str, path: str) -> None:
        """Read an NDJSON file into the in-memory session catalog."""
        self.tables[name] = pa_json.read_json(DataFusionCore.resolve_local_path(path))

    def sql(self, query: str) -> _DeterministicDataFrame:
        """Evaluate supported test projections against registered PyArrow tables or raise."""
        normalized = " ".join(query.strip().split())
        if normalized.upper() == "SELECT 1 AS OK":
            return _DeterministicDataFrame(pa.Table.from_pylist([{"ok": 1}]))
        select_all = re.fullmatch(r"SELECT \* FROM ([A-Za-z_][A-Za-z0-9_]*)", normalized, flags=re.IGNORECASE)
        if select_all is not None:
            tbl_name = select_all.group(1)
            if tbl_name not in self.tables:
                msg = f"Table {tbl_name!r} not found in SessionContext"
                raise RuntimeError(msg)
            return _DeterministicDataFrame(self.tables[tbl_name], table_name=tbl_name)
        msg = f"Invalid or unsupported DataFusion SQL: {query}"
        raise RuntimeError(msg)


def test_embedded_datafusion_and_memfd_scm_rights(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify DataFusionEngine fail-closed execution, ctx injection, and anonymous memfd + SCM_RIGHTS."""
    events_path = tmp_path / "events_archive.parquet"
    pq.write_table(pa.Table.from_pylist([{"event_id": 1, "kind": "click"}]), events_path)

    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(mode="in_process"), ctx=ctx)
    assert engine.supports_cloud_run_ingress is True
    engine.register_table(TableRegistration(name="events_archive", uri=str(events_path), format="parquet"))
    plan = engine.explain_plan("SELECT * FROM events_archive")
    assert plan["media_type"] == ARROW_STREAM_MEDIA_TYPE
    assert plan["referenced_tables"] == ["events_archive"]
    assert "events_archive" in plan["logical_plan"]
    assert plan["physical_plan"]
    assert engine.execute_sql("SELECT 1 AS ok") == [{"ok": 1}]
    assert engine.execute_dicts("SELECT * FROM events_archive") == [{"event_id": 1, "kind": "click"}]

    cursor = ArrowCursor.from_rows([{"id": 10, "label": "ok"}])
    engine.register_arrow_table("cursor_tbl", cursor)
    assert engine.execute_dicts("SELECT * FROM cursor_tbl") == [{"id": 10, "label": "ok"}]
    with pytest.raises(Exception, match="missing_datafusion_table"):
        engine.execute_dicts("SELECT * FROM missing_datafusion_table")
    with pytest.raises(Exception, match="missing_datafusion_table"):
        engine.explain_plan("SELECT * FROM missing_datafusion_table")

    monkeypatch.setitem(sys.modules, "datafusion", None)
    reset_dependency_cache("datafusion")
    try:
        with pytest.raises(MissingDependencyError):
            DataFusionEngine().execute_dicts("SELECT 1")
        with pytest.raises(MissingDependencyError):
            DataFusionEngine().execute_arrow("SELECT 1")
    finally:
        reset_dependency_cache("datafusion")

    fd, _backend = SHMAllocationPolicy.allocate_fd("ring-test", 4096)
    try:
        os.write(fd, b"VERTEBRA_MEMFD")
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            SHMAllocationPolicy.send_fd(s1, fd, b"HELLO")
            recv_fd = SHMAllocationPolicy.recv_fd(s2)
            try:
                os.lseek(recv_fd, 0, os.SEEK_SET)
                assert os.read(recv_fd, 14) == b"VERTEBRA_MEMFD"
            finally:
                os.close(recv_fd)
        finally:
            s1.close()
            s2.close()
    finally:
        os.close(fd)


@pytest.mark.parametrize(
    ("url", "expected_partitions", "expected_memory_mb"),
    [
        ("datafusion://in_process", 4, 512),
        ("datafusion://in_process?target_partitions=8&memory_limit_mb=1024", 8, 1024),
        ("datafusion://?target_partitions=2&memory_limit_mb=256", 2, 256),
    ],
)
def test_datafusion_config_from_url_valid(
    url: str,
    expected_partitions: int,
    expected_memory_mb: int,
) -> None:
    """Verify DataFusionConfig.from_url succeeds for supported in-process configurations."""
    cfg = DataFusionConfig.from_url(url)
    assert cfg.mode == "in_process"
    assert cfg.target_partitions == expected_partitions
    assert cfg.memory_limit_mb == expected_memory_mb
    assert cfg.pool_key() == ("datafusion", "in_process", expected_partitions, expected_memory_mb)


@pytest.mark.parametrize(
    "bad_url",
    [
        "datafusion://pgwire_fdw",
        "datafusion://localhost:5432",
        "datafusion://127.0.0.1:5434",
        "datafusion://in_process?mode=pgwire_fdw",
        "datafusion://in_process?pgwire_host=127.0.0.1",
        "datafusion://in_process?pgwire_host=",
        "datafusion://in_process?pgwire_port=5434",
        "datafusion://in_process?require_mtls_for_pgwire=true",
        "datafusion://in_process?require_mtls_for_pgwire=",
        "datafusion:///pgwire_fdw",
        "postgresql://in_process",
        "datafusion://in_process?target_partitions=0",
        "datafusion://in_process?target_partitions=-1",
        "datafusion://in_process?memory_limit_mb=0",
        "datafusion://in_process?memory_limit_mb=-512",
    ],
)
def test_datafusion_config_from_url_rejects_unsupported_params(bad_url: str) -> None:
    """Verify DataFusionConfig.from_url raises ImproperConfigurationError on unsupported URLs and params."""
    with pytest.raises(ImproperConfigurationError):
        DataFusionConfig.from_url(bad_url)


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"mode": "pgwire_fdw"},
        {"target_partitions": 0},
        {"target_partitions": False},
        {"target_partitions": True},
        {"memory_limit_mb": -1},
        {"memory_limit_mb": False},
        {"memory_limit_mb": True},
    ],
)
def test_datafusion_config_post_init_validation(bad_kwargs: dict[str, Any]) -> None:
    """Verify DataFusionConfig.__post_init__ rejects invalid modes, non-positive bounds, and booleans."""
    with pytest.raises(ImproperConfigurationError):
        DataFusionConfig(**bad_kwargs)


def test_datafusion_session_config_propagates_partitions_and_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DataFusionEngine passes target_partitions and memory_limit_mb bytes to SessionContext builders."""
    observed: dict[str, Any] = {}

    class _FakeSessionConfig:
        def __init__(self) -> None:
            self.partitions: int | None = None

        def with_target_partitions(self, partitions: int) -> "_FakeSessionConfig":
            self.partitions = partitions
            return self

    class _FakeRuntimeEnvBuilder:
        def __init__(self) -> None:
            self.memory_bytes: int | None = None

        def with_fair_spill_pool(self, size_bytes: int) -> "_FakeRuntimeEnvBuilder":
            self.memory_bytes = size_bytes
            return self

    class _FakeSessionContext(_DeterministicSessionContext):
        def __init__(self, session_config: _FakeSessionConfig, runtime_env: _FakeRuntimeEnvBuilder) -> None:
            super().__init__()
            observed["partitions"] = session_config.partitions
            observed["memory_bytes"] = runtime_env.memory_bytes

    fake_mod: Any = types.ModuleType("datafusion")
    fake_mod.SessionConfig = _FakeSessionConfig
    fake_mod.RuntimeEnvBuilder = _FakeRuntimeEnvBuilder
    fake_mod.SessionContext = _FakeSessionContext
    monkeypatch.setitem(sys.modules, "datafusion", fake_mod)
    reset_dependency_cache("datafusion")
    try:
        engine = DataFusionEngine(DataFusionConfig(target_partitions=2, memory_limit_mb=128))
        assert observed == {"partitions": 2, "memory_bytes": 128 * 1024 * 1024}
        assert engine.execute_sql("SELECT 1 AS ok") == [{"ok": 1}]
    finally:
        reset_dependency_cache("datafusion")


@pytest.mark.parametrize("source_format", ["parquet", "csv", "ndjson"])
def test_datafusion_register_table_file_sources(
    tmp_path: Path,
    source_format: Literal["parquet", "csv", "ndjson"],
) -> None:
    """Verify DataFusionEngine registers Parquet, CSV, and NDJSON sources and plans queries."""
    rows = [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
    if source_format == "parquet":
        src_path = tmp_path / "items.parquet"
        pq.write_table(pa.Table.from_pylist(rows), src_path)
    elif source_format == "csv":
        src_path = tmp_path / "items.csv"
        src_path.write_text("id,name\n1,alpha\n2,beta\n", encoding="utf-8")
    else:
        src_path = tmp_path / "items.ndjson"
        src_path.write_text('{"id": 1, "name": "alpha"}\n{"id": 2, "name": "beta"}\n', encoding="utf-8")

    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(target_partitions=2, memory_limit_mb=128), ctx=ctx)
    reg = engine.register_table(TableRegistration(name="items_src", uri=src_path.as_uri(), format=source_format))
    assert reg.format == source_format
    plan = engine.explain_plan("SELECT * FROM items_src")
    assert plan["referenced_tables"] == ["items_src"]
    assert "items_src" in plan["logical_plan"]
    assert plan["physical_plan"]
    assert engine.execute_dicts("SELECT * FROM items_src") == rows


def test_datafusion_register_table_rejects_unsupported_formats() -> None:
    """Verify unsupported formats raise NotSupportedError and invalid relational/lakehouse/arrow registrations fail closed."""
    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
    with pytest.raises(NotSupportedError):
        engine.register_table(TableRegistration(name="bad_tbl", uri="file:///tmp/bad.dat", format="vortex"))
    with pytest.raises(NotSupportedError):
        engine.register_lake_table(
            "bad_lake_fmt",
            TableRegistration(name="bad_lake_fmt", uri="file:///tmp/bad.dat", format="vortex"),
        )
    relational_formats: tuple[
        Literal["duckdb", "postgres", "oracle", "bigquery", "snowflake", "spanner"],
        ...,
    ] = ("duckdb", "postgres", "oracle", "bigquery", "snowflake", "spanner")
    for rel_format in relational_formats:
        with pytest.raises(ImproperConfigurationError):
            engine.register_table(
                TableRegistration(
                    name=f"bad_{rel_format}",
                    uri="file:///tmp/bad.dat",
                    format=rel_format,
                )
            )
    with pytest.raises(ImproperConfigurationError, match="source table name"):
        engine.register_table(
            TableRegistration(
                name="missing_source_table",
                uri="duckdb:///:memory:",
                format="duckdb",
            )
        )
    with pytest.raises(ImproperConfigurationError):
        engine.register_table(TableRegistration(name="missing_arrow", uri="arrow://missing", format="arrow"))


@pytest.mark.parametrize("store_kind", ["memory", "local"])
def test_datafusion_register_parquet_from_store_and_query(
    tmp_path: Path,
    store_kind: str,
) -> None:
    """Verify register_parquet_from_store works across MemoryConfig and LocalConfig stores."""
    rows = [{"order_id": 101, "amount": 42}, {"order_id": 102, "amount": 88}]
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows), sink)
    parquet_bytes = sink.getvalue().to_pybytes()

    store = SyncObjectStore(MemoryConfig()) if store_kind == "memory" else SyncObjectStore(LocalConfig(root=tmp_path))
    try:
        store.put("datasets/orders.parquet", parquet_bytes)
        ctx = None if datafusion is not None else _DeterministicSessionContext()
        engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
        reg = engine.register_parquet_from_store("orders_tbl", store, "datasets/orders.parquet")
        assert reg.name == "orders_tbl"
        assert reg.format == "parquet"
        assert engine.execute_dicts("SELECT * FROM orders_tbl") == rows
        plan = engine.explain_plan("SELECT * FROM orders_tbl")
        assert plan["referenced_tables"] == ["orders_tbl"]
    finally:
        store.close()


def test_datafusion_lightweight_ctx_fallback_without_file_methods(tmp_path: Path) -> None:
    """Verify lightweight ctx doubles implementing only register_table and sql still register file sources."""

    class _TableOnlyContext:
        def __init__(self) -> None:
            self.tables: dict[str, pa.Table] = {}

        def register_table(self, name: str, table: pa.Table) -> None:
            self.tables[name] = table

        def sql(self, query: str) -> _DeterministicDataFrame:
            tbl_name = query.strip().split()[-1]
            if tbl_name not in self.tables:
                raise RuntimeError(f"Unknown table: {tbl_name}")
            return _DeterministicDataFrame(self.tables[tbl_name], table_name=tbl_name)

    csv_path = tmp_path / "fallback.csv"
    csv_path.write_text("k,v\n1,one\n", encoding="utf-8")
    engine = DataFusionEngine(DataFusionConfig(), ctx=_TableOnlyContext())
    engine.register_table(TableRegistration(name="fallback_csv", uri=str(csv_path), format="csv"))
    assert engine.execute_dicts("SELECT * FROM fallback_csv") == [{"k": 1, "v": "one"}]


def _encode_dataset_payload(rows: list[dict[str, Any]], fmt: Literal["parquet", "csv", "ndjson"]) -> bytes:
    """Serialize sample rows into Parquet, CSV, or NDJSON bytes."""
    if fmt == "parquet":
        sink = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist(rows), sink)
        return bytes(sink.getvalue().to_pybytes())
    if fmt == "csv":
        headers = list(rows[0].keys())
        lines = [",".join(headers), *(",".join(str(row[col]) for col in headers) for row in rows)]
        return ("\n".join(lines) + "\n").encode("utf-8")
    return ("\n".join(encode_json(row) for row in rows) + "\n").encode("utf-8")


@pytest.mark.parametrize("scheme", ["s3", "gs", "az", "r2", "oci"])
@pytest.mark.parametrize("fmt", ["parquet", "csv", "ndjson"])
def test_datafusion_remote_object_store_register_table_and_query(
    scheme: str,
    fmt: Literal["parquet", "csv", "ndjson"],
) -> None:
    """Verify DataFusionEngine registers and queries remote object-store URIs across all supported schemes and formats."""
    rows = [{"id": 1, "label": "north"}, {"id": 2, "label": "south"}]
    payload = _encode_dataset_payload(rows, fmt)
    store = SyncObjectStore(MemoryConfig())
    try:
        key = f"datasets/events.{fmt}"
        store.put(key, payload)
        ctx = None if datafusion is not None else _DeterministicSessionContext()
        engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
        prefix = f"{scheme}://analytics-bucket"
        engine.register_object_store(prefix, store)
        table_name = f"remote_{scheme}_{fmt}"
        reg = engine.register_table(TableRegistration(name=table_name, uri=f"{prefix}/{key}", format=fmt))
        assert reg.format == fmt
        assert engine.execute_dicts(f"SELECT * FROM {table_name}") == rows
        plan = engine.explain_plan(f"SELECT * FROM {table_name}")
        assert plan["referenced_tables"] == [table_name]
    finally:
        store.close()


@pytest.mark.parametrize("scheme", ["s3", "gs", "az", "r2", "oci"])
@pytest.mark.parametrize("fmt", ["parquet", "csv", "ndjson"])
def test_datafusion_custom_store_double_single_arg_registration(
    scheme: str,
    fmt: Literal["parquet", "csv", "ndjson"],
) -> None:
    """Verify single-argument register_object_store(store) works with custom SyncObjectStore doubles."""
    rows = [{"id": 7, "kind": "metric"}]
    payload = _encode_dataset_payload(rows, fmt)

    class _CustomStoreDouble:
        def __init__(self, base_url: str, data_map: dict[str, bytes]) -> None:
            self.url = base_url
            self.scheme = scheme
            self._data = data_map
            self.closed = False

        def get(self, key: str) -> bytes:
            return self._data[key]

        def close(self) -> None:
            self.closed = True

    key = f"nested/items.{fmt}"
    double: Any = _CustomStoreDouble(f"{scheme}://tenant-bucket", {key: payload})
    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
    engine.register_object_store(double)
    tbl = f"double_{scheme}_{fmt}"
    engine.register_table(TableRegistration(name=tbl, uri=f"{scheme}://tenant-bucket/{key}", format=fmt))
    assert engine.execute_dicts(f"SELECT * FROM {tbl}") == rows
    assert double.closed is False


@pytest.mark.parametrize("store_kind", ["memory", "local"])
@pytest.mark.parametrize("fmt", ["parquet", "csv", "ndjson"])
def test_datafusion_register_store_source_across_backends_and_formats(
    tmp_path: Path,
    store_kind: str,
    fmt: Literal["parquet", "csv", "ndjson"],
) -> None:
    """Verify register_store_source handles Parquet, CSV, and NDJSON across MemoryConfig and LocalConfig."""
    rows = [{"order_id": 101, "amount": 42}, {"order_id": 102, "amount": 88}]
    payload = _encode_dataset_payload(rows, fmt)
    store = SyncObjectStore(MemoryConfig()) if store_kind == "memory" else SyncObjectStore(LocalConfig(root=tmp_path))
    try:
        key = f"datasets/orders.{fmt}"
        store.put(key, payload)
        ctx = None if datafusion is not None else _DeterministicSessionContext()
        engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
        reg = engine.register_store_source("orders_src", store, key, format=fmt)
        assert reg.name == "orders_src"
        assert reg.format == fmt
        assert engine.execute_dicts("SELECT * FROM orders_src") == rows
        plan = engine.explain_plan("SELECT * FROM orders_src")
        assert plan["referenced_tables"] == ["orders_src"]
    finally:
        store.close()


def test_datafusion_lazy_ensure_context_registers_remote_and_local_stores(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify DataFusionEngine retains registered stores and tables across lazy _ensure_context()."""
    rows = [{"id": 11, "name": "lazy"}]
    parquet_bytes = _encode_dataset_payload(rows, "parquet")
    csv_bytes = _encode_dataset_payload(rows, "csv")

    mem_store = SyncObjectStore(MemoryConfig())
    local_store = SyncObjectStore(LocalConfig(root=tmp_path))
    try:
        mem_store.put("lazy/data.parquet", parquet_bytes)
        local_store.put("lazy/data.csv", csv_bytes)

        monkeypatch.setattr("vertebra.db.adapters.datafusion.driver.import_optional", lambda _name: None)
        if datafusion is None:
            fake_mod: Any = types.ModuleType("datafusion")
            fake_mod.SessionContext = _DeterministicSessionContext
            monkeypatch.setitem(sys.modules, "datafusion", fake_mod)
            reset_dependency_cache("datafusion")

        engine = DataFusionEngine(DataFusionConfig())
        assert engine._ctx is None
        engine.register_object_store("gs://lazy-bucket", mem_store)
        engine.register_table(
            TableRegistration(name="lazy_remote", uri="gs://lazy-bucket/lazy/data.parquet", format="parquet")
        )
        engine.register_store_source("lazy_local", local_store, "lazy/data.csv", format="csv")

        assert engine.execute_dicts("SELECT * FROM lazy_remote") == rows
        assert engine.execute_dicts("SELECT * FROM lazy_local") == rows
    finally:
        reset_dependency_cache("datafusion")
        mem_store.close()
        local_store.close()


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("s3://bucket/path.parquet", True),
        ("gs://bucket/path.csv", True),
        ("az://container@account/path.ndjson", True),
        ("r2://bucket/path.parquet", True),
        ("oci://bucket@ns/path.parquet", True),
        ("S3://bucket/upper.parquet", True),
        ("file:///tmp/local.parquet", False),
        ("http://example.com/data.parquet", False),
        ("ftp://example.com/data.parquet", False),
        ("/tmp/local.parquet", False),
        ("", False),
    ],
)
def test_datafusion_is_remote_object_store_uri(uri: str, expected: bool) -> None:
    """Verify is_remote_object_store_uri identifies supported remote schemes exclusively."""
    assert DataFusionCore.is_remote_object_store_uri(uri) is expected


@pytest.mark.parametrize(
    ("bad_uri", "exc_type"),
    [
        ("ftp://bucket/file.parquet", NotSupportedError),
        ("http://example.com/file.parquet", NotSupportedError),
        ("https://example.com/file.parquet", NotSupportedError),
        ("abfs://container@account/file.parquet", NotSupportedError),
        ("s3://bucket", ImproperConfigurationError),
        ("s3:///missing-bucket.parquet", ImproperConfigurationError),
        ("://missing-scheme/file.parquet", ImproperConfigurationError),
        ("   ", ImproperConfigurationError),
    ],
)
def test_datafusion_rejects_unsupported_and_invalid_remote_uris(
    bad_uri: str,
    exc_type: type[Exception],
) -> None:
    """Verify register_table and split_object_store_uri reject unsupported schemes and malformed URIs."""
    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
    with pytest.raises(exc_type):
        engine.register_table(TableRegistration(name="bad_remote", uri=bad_uri, format="parquet"))


def test_datafusion_register_object_store_validation() -> None:
    """Verify register_object_store rejects invalid argument combinations and unsupported schemes."""
    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
    store = SyncObjectStore(MemoryConfig())
    try:
        with pytest.raises(ImproperConfigurationError):
            engine.register_object_store("s3://bucket", None)
        with pytest.raises(ImproperConfigurationError):
            engine.register_object_store(store, store)
        with pytest.raises(NotSupportedError):
            engine.register_object_store("ftp://bucket", store)
        with pytest.raises(ImproperConfigurationError):
            engine.register_object_store("s3://", store)
    finally:
        store.close()


def test_datafusion_resolve_remote_store_ephemeral_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify unregistered remote URIs construct an ephemeral SyncObjectStore with options and close it in finally."""
    recorded: dict[str, Any] = {"closed": False}

    class _EphemeralStore:
        def __init__(self, url: str, *, options: dict[str, str] | None = None) -> None:
            recorded["url"] = url
            recorded["options"] = options
            self.url = url
            self.scheme = "s3"

        def get(self, key: str) -> bytes:
            recorded["key"] = key
            raise RuntimeError("simulated network error")

        def close(self) -> None:
            recorded["closed"] = True

    monkeypatch.setattr("vertebra.db.adapters.datafusion.core.SyncObjectStore", _EphemeralStore)
    store, key, ephemeral = DataFusionCore.resolve_remote_store(
        "s3://ephemeral-bucket/sub/file.parquet",
        storage_options={"region": "us-west-2", "allow_http": True},
    )
    assert ephemeral is True
    assert key == "sub/file.parquet"
    assert recorded["url"] == "s3://ephemeral-bucket"
    assert recorded["options"] == {"region": "us-west-2", "allow_http": "true"}
    store.close()
    assert recorded["closed"] is True

    recorded["closed"] = False
    ctx = _DeterministicSessionContext()
    with pytest.raises(RuntimeError, match="simulated network error"):
        DataFusionCore.register_file_source(
            ctx,
            TableRegistration(name="ephemeral_tbl", uri="s3://ephemeral-bucket/sub/file.parquet", format="parquet"),
            storage_options={"region": "us-west-2"},
        )
    assert recorded["closed"] is True


@pytest.mark.parametrize("uri_style", ["local_triple_slash", "local_localhost", "local_upper_scheme"])
@pytest.mark.parametrize("fmt", ["parquet", "csv", "ndjson"])
def test_datafusion_local_scheme_supported_across_helpers(
    tmp_path: Path,
    uri_style: str,
    fmt: Literal["parquet", "csv", "ndjson"],
) -> None:
    """Verify local:// URIs work across resolve_local_path, validate_table_registration, register_file_source, and register_store_source."""
    rows = [{"id": 1, "label": "local-a"}, {"id": 2, "label": "local-b"}]
    payload = _encode_dataset_payload(rows, fmt)
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    file_path = data_dir / f"items.{fmt}"
    file_path.write_bytes(payload)

    posix_path = file_path.as_posix()
    root_posix = data_dir.as_posix()
    if uri_style == "local_triple_slash":
        file_uri = f"local://{posix_path}"
        store_uri = f"local://{root_posix}"
    elif uri_style == "local_localhost":
        file_uri = f"local://localhost{posix_path}"
        store_uri = f"local://localhost{root_posix}"
    else:
        file_uri = f"LOCAL://{posix_path}"
        store_uri = f"LOCAL://{root_posix}"

    assert DataFusionCore.resolve_local_path(file_uri) == str(file_path)
    reg = TableRegistration(name="local_items", uri=file_uri, format=fmt)
    DataFusionCore.validate_table_registration(reg)

    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
    engine.register_table(reg)
    assert engine.execute_dicts("SELECT * FROM local_items") == rows

    store = SyncObjectStore(store_uri)
    try:
        store_reg = engine.register_store_source("local_store_items", store, f"items.{fmt}", format=fmt)
        assert store_reg.format == fmt
        assert engine.execute_dicts("SELECT * FROM local_store_items") == rows
    finally:
        store.close()


def test_datafusion_local_scheme_rejects_remote_host() -> None:
    """Verify local:// URIs with non-localhost authorities are rejected."""
    with pytest.raises(ImproperConfigurationError, match="non-local file URI host"):
        DataFusionCore.resolve_local_path("local://remote-host/tmp/items.parquet")
    with pytest.raises(ImproperConfigurationError, match="non-local file URI host"):
        DataFusionCore.validate_table_registration(
            TableRegistration(name="bad_local", uri="local://remote-host/tmp/items.parquet", format="parquet")
        )


@pytest.mark.parametrize(
    "bad_key",
    [
        "../outside.parquet",
        "nested/../../outside.parquet",
        "%2e%2e/outside.parquet",
        "%2E%2E/outside.parquet",
        "nested/%2e%2e/%2e%2e/outside.parquet",
        "%252e%252e/outside.parquet",
        "..\\outside.parquet",
        "%2e%2e%5coutside.parquet",
        "%2fetc%2fpasswd",
        "nested/bad\x00.parquet",
        "nested/bad%00.parquet",
        ".",
    ],
)
@pytest.mark.parametrize("store_scheme", ["file", "local"])
def test_datafusion_register_store_source_rejects_path_traversal(
    tmp_path: Path,
    store_scheme: str,
    bad_key: str,
) -> None:
    """Verify register_store_source rejects path traversal, encoded dots, NUL bytes, and root escapes."""
    root_dir = tmp_path / "root"
    root_dir.mkdir(parents=True, exist_ok=True)
    outside_file = tmp_path / "outside.parquet"
    outside_file.write_bytes(_encode_dataset_payload([{"id": 99}], "parquet"))

    store = (
        SyncObjectStore(LocalConfig(root=root_dir))
        if store_scheme == "file"
        else SyncObjectStore(f"local://{root_dir.as_posix()}")
    )
    try:
        ctx = None if datafusion is not None else _DeterministicSessionContext()
        engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
        with pytest.raises(ValueError):
            engine.register_store_source("escaped_tbl", store, bad_key, format="parquet")
    finally:
        store.close()


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX symlink creation")
def test_datafusion_register_store_source_rejects_symlink_escape(tmp_path: Path) -> None:
    """Verify register_store_source rejects symlinks inside local root that resolve outside the root."""
    root_dir = tmp_path / "root"
    root_dir.mkdir(parents=True, exist_ok=True)
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir(parents=True, exist_ok=True)
    outside_file = outside_dir / "secret.parquet"
    outside_file.write_bytes(_encode_dataset_payload([{"id": 42}], "parquet"))
    (root_dir / "escape").symlink_to(outside_dir)

    store = SyncObjectStore(LocalConfig(root=root_dir))
    try:
        ctx = None if datafusion is not None else _DeterministicSessionContext()
        engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
        with pytest.raises(ImproperConfigurationError, match="Path traversal"):
            engine.register_store_source("symlink_tbl", store, "escape/secret.parquet", format="parquet")
    finally:
        store.close()


def test_resolve_partition_cols_converts_arrow_types_and_rejects_unknown() -> None:
    """Verify DataFusionCore._resolve_partition_cols maps string names to pyarrow.DataType and rejects invalid types."""
    resolved = DataFusionCore._resolve_partition_cols(
        [
            ("year", "int32"),
            ("event_id", "int64"),
            ("region", "utf8"),
            ("country", "string"),
            ("day", "date32"),
            ("active", "boolean"),
            ("ratio", "float64"),
            ("already_pa", pa.int16()),
        ]
    )
    assert resolved == [
        ("year", pa.int32()),
        ("event_id", pa.int64()),
        ("region", pa.string()),
        ("country", pa.string()),
        ("day", pa.date32()),
        ("active", pa.bool_()),
        ("ratio", pa.float64()),
        ("already_pa", pa.int16()),
    ]
    assert DataFusionCore._resolve_partition_cols(()) == []

    with pytest.raises(ImproperConfigurationError):
        DataFusionCore._resolve_partition_cols([("year", "nonexistent_type")])
    with pytest.raises(ValueError):
        DataFusionCore._resolve_partition_cols([("", "int32")])
    with pytest.raises(ValueError):
        DataFusionCore._resolve_partition_cols([("year.month", "int32")])
    with pytest.raises(ValueError):
        DataFusionCore._resolve_partition_cols([("bad;col", "int32")])
    with pytest.raises(ImproperConfigurationError, match="Duplicate"):
        DataFusionCore._resolve_partition_cols([("year", "int32"), ("year", "int64")])


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_partitioned_listing_table_scans_parquet_csv_ndjson_without_pyarrow_download(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Hive-partitioned Parquet, CSV, and NDJSON directories scan natively with partition pruning."""
    for yr, region, val in ((2025, "us", 10), (2026, "eu", 20)):
        pq_dir = tmp_path / "events_pq" / f"year={yr}" / f"region={region}"
        pq_dir.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist([{"val": val}]), pq_dir / "part-0.parquet")

        csv_dir = tmp_path / "events_csv" / f"year={yr}" / f"region={region}"
        csv_dir.mkdir(parents=True)
        (csv_dir / "part-0.csv").write_text(f"val\n{val}\n", encoding="utf-8")

        json_dir = tmp_path / "events_ndjson" / f"year={yr}" / f"region={region}"
        json_dir.mkdir(parents=True)
        (json_dir / "part-0.ndjson").write_text(f'{{"val": {val}}}\n', encoding="utf-8")

    def _forbid_pq_read(*args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        raise AssertionError("pyarrow.parquet.read_table must not be called for native listing scans")

    monkeypatch.setattr(pq, "read_table", _forbid_pq_read)

    engine = DataFusionEngine(DataFusionConfig())
    partition_cols = (("year", "int32"), ("region", "utf8"))
    engine.register_table(
        TableRegistration(
            name="part_pq",
            uri=str(tmp_path / "events_pq"),
            format="parquet",
            table_partition_cols=partition_cols,
        )
    )
    engine.register_table(
        TableRegistration(
            name="part_csv",
            uri=str(tmp_path / "events_csv"),
            format="csv",
            table_partition_cols=partition_cols,
            file_extension=".csv",
        )
    )
    engine.register_table(
        TableRegistration(
            name="part_ndjson",
            uri=str(tmp_path / "events_ndjson"),
            format="ndjson",
            table_partition_cols=partition_cols,
            file_extension=".ndjson",
        )
    )

    assert engine.execute_dicts("SELECT year, region, val FROM part_pq WHERE year = 2025") == [
        {"year": 2025, "region": "us", "val": 10}
    ]
    assert engine.execute_dicts("SELECT year, region, val FROM part_csv WHERE year = 2026") == [
        {"year": 2026, "region": "eu", "val": 20}
    ]
    assert engine.execute_dicts("SELECT year, region, val FROM part_ndjson ORDER BY year") == [
        {"year": 2025, "region": "us", "val": 10},
        {"year": 2026, "region": "eu", "val": 20},
    ]

    plan = engine.explain_plan("SELECT year, val FROM part_pq WHERE year = $yr", param_values={"yr": 2025})
    assert plan["logical_plan"]
    assert plan["physical_plan"]
    assert "year=2025" in plan["physical_plan"]
    assert "year=2026" not in plan["physical_plan"]
    assert engine.execute_arrow(
        "SELECT year, val FROM part_pq WHERE year = $yr", param_values={"yr": 2025}
    ).to_pylist() == [{"year": 2025, "val": 10}]


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_build_native_object_stores_and_explicit_http_opt_in() -> None:
    """Verify build_native_object_store constructs all 5 native backends and explicit Http opt-in overrides fail-closed."""
    s3_scheme, s3_host, s3_store = DataFusionCore.build_native_object_store(
        "s3://analytics-lake",
        options={"region": "us-east-1", "allow_http": True, "endpoint": "http://127.0.0.1:9000"},
    )
    assert (s3_scheme, s3_host) == ("s3://", "analytics-lake")
    assert type(s3_store).__name__ == "AmazonS3"

    r2_scheme, r2_host, r2_store = DataFusionCore.build_native_object_store(
        "r2://edge-bucket",
        options={"account_id": "acct123"},
    )
    assert (r2_scheme, r2_host) == ("s3://", "edge-bucket")
    assert type(r2_store).__name__ == "AmazonS3"

    gs_scheme, gs_host, gs_store = DataFusionCore.build_native_object_store("gs://gcp-bucket")
    assert (gs_scheme, gs_host) == ("gs://", "gcp-bucket")
    assert type(gs_store).__name__ == "GoogleCloud"

    az_scheme, az_host, az_store = DataFusionCore.build_native_object_store(
        "az://lake-container@storageacct",
        options={"allow_http": True},
    )
    assert (az_scheme, az_host) == ("az://", "lake-container@storageacct")
    assert type(az_store).__name__ == "MicrosoftAzure"

    http_scheme, http_host, http_store = DataFusionCore.build_native_object_store("https://cdn.example.com")
    assert (http_scheme, http_host) == ("https://", "cdn.example.com")
    assert type(http_store).__name__ == "Http"

    local_scheme, local_host, local_store = DataFusionCore.build_native_object_store("file:///tmp")
    assert (local_scheme, local_host) == ("file://", None)
    assert type(local_store).__name__ == "LocalFileSystem"

    recorded_stores: list[tuple[str, Any, str | None]] = []
    recorded_listings: list[tuple[str, str, Any, str]] = []

    class _RecordingNativeContext:
        def register_object_store(self, schema: str, store: Any, host: str | None = None) -> None:
            recorded_stores.append((schema, store, host))

        def register_listing_table(
            self,
            name: str,
            path: str,
            table_partition_cols: Any = None,
            file_extension: str = ".parquet",
        ) -> None:
            recorded_listings.append((name, path, table_partition_cols, file_extension))

    engine = DataFusionEngine(DataFusionConfig(), ctx=_RecordingNativeContext())
    with pytest.raises(NotSupportedError):
        engine.register_table(TableRegistration(name="unreg_http", uri="https://cdn.example.com/data.parquet"))

    engine.register_object_store("https://cdn.example.com", http_store)
    engine.register_object_store("s3://analytics-lake", {"region": "us-east-1"})
    engine.register_table(
        TableRegistration(
            name="cdn_events",
            uri="https://cdn.example.com/events/",
            format="parquet",
            table_partition_cols=(("year", "int32"),),
        )
    )
    engine.register_table(
        TableRegistration(
            name="s3_events",
            uri="s3://analytics-lake/events/",
            format="parquet",
            table_partition_cols=(("region", "utf8"),),
        )
    )

    assert len(recorded_stores) == 2
    assert recorded_stores[0][0] == "https://"
    assert recorded_stores[0][2] == "cdn.example.com"
    assert recorded_stores[1][0] == "s3://"
    assert recorded_stores[1][2] == "analytics-lake"
    assert recorded_listings == [
        ("cdn_events", "https://cdn.example.com/events/", [("year", pa.int32())], ".parquet"),
        ("s3_events", "s3://analytics-lake/events/", [("region", pa.string())], ".parquet"),
    ]


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_register_lake_table_lazy_scan_snapshots_and_missing_dependency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify LakeTableDataset lazy snapshot scanning and MissingDependencyError when vertebra-lake is absent."""
    lake_schema = pa.schema([pa.field("id", pa.int64()), pa.field("tier", pa.string())])
    scan_calls: list[dict[str, Any]] = []
    closed_handles: list[bool] = []

    class _FakeScanBuilder:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def to_arrow_batches(self) -> Any:
            def _gen() -> Any:
                try:
                    for row in self._rows:
                        yield pa.RecordBatch.from_pylist([row], schema=lake_schema)
                finally:
                    closed_handles.append(True)

            return _gen()

    class _FakeLakeTable:
        format = "iceberg"
        uri = "iceberg://warehouse/db/events"

        def __init__(self) -> None:
            self._snapshots: dict[int | None, list[dict[str, Any]]] = {
                None: [{"id": 1, "tier": "gold"}, {"id": 2, "tier": "silver"}],
                42: [{"id": 1, "tier": "gold"}],
            }

        @property
        def schema(self) -> pa.Schema:
            return lake_schema

        def scan(
            self,
            *,
            columns: list[str] | None = None,
            snapshot_id: int | None = None,
            batch_size: int = 8192,
        ) -> _FakeScanBuilder:
            scan_calls.append({"columns": columns, "snapshot_id": snapshot_id, "batch_size": batch_size})
            return _FakeScanBuilder(self._snapshots[snapshot_id])

    lake_table = _FakeLakeTable()
    engine = DataFusionEngine(DataFusionConfig())
    reg = engine.register_lake_table("lake_events", lake_table, snapshot_id=42)
    assert reg.format == "iceberg"
    assert reg.snapshot_id == 42

    plan = engine.explain_plan("SELECT id, tier FROM lake_events")
    assert "DatasetExec" in plan["physical_plan"]
    assert scan_calls == []

    rows = engine.execute_dicts("SELECT id, tier FROM lake_events WHERE tier = 'gold'")
    assert rows == [{"id": 1, "tier": "gold"}]
    assert len(scan_calls) == 1
    assert scan_calls[0]["snapshot_id"] == 42
    assert closed_handles == [True]

    monkeypatch.setitem(sys.modules, "vertebra.db.lake._native", None)
    reset_dependency_cache("vertebra.db.lake._native")
    try:
        for lake_fmt in ("iceberg", "ducklake"):
            with pytest.raises(MissingDependencyError) as exc_info:
                engine.register_table(
                    TableRegistration(
                        name=f"missing_{lake_fmt}",
                        uri=f"{lake_fmt}://warehouse/events",
                        format=lake_fmt,
                    )
                )
            assert exc_info.value.install_package == "vertebra-core[lake]"
    finally:
        reset_dependency_cache("vertebra.db.lake._native")


def test_table_registration_repr_redacts_secrets_and_storage_options() -> None:
    """Verify TableRegistration.__repr__ and engine.tables never expose passwords, tokens, or option values."""
    reg = TableRegistration(
        name="secure_tbl",
        uri="https://admin:super_secret_pw@cdn.example.com/data.parquet?token=tok_xyz&sig=sig_123&sas=sas_val",
        format="parquet",
        storage_options={"secret_access_key": "AWS_SECRET_999", "region": "us-east-1"},
        catalog_uri="postgres://cat_user:cat_secret@db.internal/cat?api_key=key_777",
    )
    rendered = repr(reg)
    for leaked in ("super_secret_pw", "tok_xyz", "sig_123", "sas_val", "AWS_SECRET_999", "cat_secret", "key_777"):
        assert leaked not in rendered
    assert "storage_option_keys=['region', 'secret_access_key']" in rendered

    engine = DataFusionEngine(DataFusionConfig(), ctx=_DeterministicSessionContext())
    engine._tables["secure_tbl"] = reg
    tables_repr = repr(engine.tables)
    assert "super_secret_pw" not in tables_repr
    assert "AWS_SECRET_999" not in tables_repr
    assert "cat_secret" not in tables_repr


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_native_object_store_prefix_security_and_edge_cases() -> None:
    """Verify native prefix traversal/NUL/query rejection, case-insensitive HTTP hostnames, az container, and type check."""
    assert datafusion is not None
    assert DataFusionCore.is_native_object_store(datafusion.SessionContext()) is False

    with pytest.raises(ImproperConfigurationError, match="Azure container"):
        DataFusionCore.build_native_object_store("az://@storageacct")

    engine = DataFusionEngine(DataFusionConfig())
    engine.register_object_store("https://cdn.example.com/public", {})
    engine.register_object_store("s3://analytics-bucket/prefix", {"region": "us-east-1"})

    matched = DataFusionCore._match_native_store_prefix(
        "https://CDN.EXAMPLE.COM/public/part-0.parquet",
        engine._native_stores,
    )
    assert matched is not None

    for bad_uri in (
        "https://cdn.example.com/public/../secret.parquet",
        "https://cdn.example.com/public/%2e%2e/secret.parquet",
        "https://cdn.example.com/public/bad\x00.parquet",
        "https://cdn.example.com/public/part.parquet?sig=1",
        "https://cdn.example.com/public/part.parquet#frag",
        "s3://analytics-bucket/prefix/../secret.parquet",
        "s3://analytics-bucket/prefix/%2e%2e/secret.parquet",
        "s3://analytics-bucket/prefix/bad%00.parquet",
        "file:///tmp/root/../outside.parquet",
        "local:///tmp/root/%2e%2e/outside.parquet",
    ):
        with pytest.raises(ImproperConfigurationError):
            engine.register_table(TableRegistration(name="bad_sec", uri=bad_uri, format="parquet"))

    assert DataFusionCore._infer_json_extension("s3://my.bucket.v1/events.v2/") == ".ndjson"
    assert DataFusionCore._infer_json_extension("s3://my.bucket.v1/events.v2") == ".ndjson"
    assert DataFusionCore._infer_json_extension("s3://my.bucket.v1/events/part.jsonl") == ".jsonl"


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_native_local_filesystem_file_and_local_schemes_end_to_end(tmp_path: Path) -> None:
    """Verify unprefixed LocalFileSystem scans file:// and local:// directories and files across distinct prefixes."""
    dir1 = tmp_path / "dir1"
    dir2 = tmp_path / "dir2"
    outside = tmp_path / "outside"
    outside.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{"val": 999}]), outside / "secret.parquet")

    for yr, val in ((2025, 10), (2026, 20)):
        pq_part = dir1 / "events_pq" / f"year={yr}"
        pq_part.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist([{"val": val}]), pq_part / "part-0.parquet")

        csv_part = dir1 / "events_csv" / f"year={yr}"
        csv_part.mkdir(parents=True)
        (csv_part / "part-0.csv").write_text(f"val\n{val}\n", encoding="utf-8")

        json_part = dir1 / "events_json" / f"year={yr}"
        json_part.mkdir(parents=True)
        (json_part / "part-0.ndjson").write_text(f'{{"val": {val}}}\n', encoding="utf-8")

    dir2.mkdir(parents=True)
    single_pq = dir2 / "single.parquet"
    pq.write_table(pa.Table.from_pylist([{"val": 77}]), single_pq)

    engine = DataFusionEngine(DataFusionConfig())
    engine.register_object_store(f"file://{dir1.as_posix()}", {})
    engine.register_object_store(f"local://{dir2.as_posix()}", {})

    engine.register_table(
        TableRegistration(
            name="native_file_pq",
            uri=f"file://{(dir1 / 'events_pq').as_posix()}",
            format="parquet",
            table_partition_cols=(("year", "int32"),),
        )
    )
    engine.register_table(
        TableRegistration(
            name="native_local_csv",
            uri=f"local://{(dir1 / 'events_csv').as_posix()}",
            format="csv",
            table_partition_cols=(("year", "int32"),),
        )
    )
    engine.register_table(
        TableRegistration(
            name="native_local_json",
            uri=f"local://{(dir1 / 'events_json').as_posix()}",
            format="ndjson",
            table_partition_cols=(("year", "int32"),),
        )
    )
    engine.register_table(
        TableRegistration(
            name="native_dir2_single",
            uri=f"local://{single_pq.as_posix()}",
            format="parquet",
        )
    )

    assert engine.execute_dicts("SELECT year, val FROM native_file_pq WHERE year = 2025") == [{"year": 2025, "val": 10}]
    assert engine.execute_dicts("SELECT year, val FROM native_local_csv WHERE year = 2026") == [
        {"year": 2026, "val": 20}
    ]
    assert engine.execute_dicts("SELECT year, val FROM native_local_json ORDER BY year") == [
        {"year": 2025, "val": 10},
        {"year": 2026, "val": 20},
    ]
    assert engine.execute_dicts("SELECT val FROM native_dir2_single") == [{"val": 77}]

    if sys.platform != "win32":
        (dir1 / "escape_link").symlink_to(outside)
        with pytest.raises(ImproperConfigurationError, match="Path traversal"):
            engine.register_table(
                TableRegistration(
                    name="escaped_native",
                    uri=f"file://{(dir1 / 'escape_link' / 'secret.parquet').as_posix()}",
                    format="parquet",
                )
            )


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_lake_table_subset_projection_count_limit_to_arrow_table_and_snapshot_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify LakeTableDataset subset projection, COUNT(*), LIMIT early-stop, to_arrow_table()-only, unsupported snapshot_id, and catalog cleanup."""
    lake_schema = pa.schema([pa.field("id", pa.int64()), pa.field("tier", pa.string())])

    class _TableOnlyLake:
        format = "iceberg"
        uri = "iceberg://wh/table_only"

        @property
        def schema(self) -> pa.Schema:
            return lake_schema

        def to_arrow_table(self) -> pa.Table:
            return pa.Table.from_pylist(
                [{"id": 1, "tier": "gold"}, {"id": 2, "tier": "silver"}, {"id": 3, "tier": "bronze"}],
                schema=lake_schema,
            )

    class _StreamingLake:
        format = "ducklake"
        uri = "ducklake://wh/streaming"

        def __init__(self) -> None:
            self.batches_yielded = 0
            self.closed = False

        @property
        def schema(self) -> pa.Schema:
            return lake_schema

        def scan(self) -> Any:
            table_ref = self

            class _Builder:
                def to_arrow_batches(self) -> Any:
                    def _gen() -> Any:
                        try:
                            for idx in range(1, 40):
                                table_ref.batches_yielded += 1
                                yield pa.RecordBatch.from_pylist(
                                    [{"id": idx, "tier": "gold"}],
                                    schema=lake_schema,
                                )
                        finally:
                            table_ref.closed = True

                    return _gen()

            return _Builder()

    engine = DataFusionEngine(DataFusionConfig())
    engine.register_lake_table("tbl_only", _TableOnlyLake())
    assert engine.execute_dicts("SELECT id FROM tbl_only ORDER BY id") == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert engine.execute_dicts("SELECT COUNT(*) AS cnt FROM tbl_only") == [{"cnt": 3}]

    engine.register_lake_table("tbl_only_snap", _TableOnlyLake(), snapshot_id=99)
    with pytest.raises(Exception, match="snapshot_id"):
        engine.execute_dicts("SELECT id FROM tbl_only_snap")

    stream_lake = _StreamingLake()
    engine.register_lake_table("stream_lake", stream_lake)
    assert engine.execute_dicts("SELECT id FROM stream_lake LIMIT 3") == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert stream_lake.batches_yielded < 10
    assert stream_lake.closed is True

    engine.register_lake_table("stream_lake_snap", stream_lake, snapshot_id=7)
    with pytest.raises(Exception, match="snapshot_id"):
        engine.execute_dicts("SELECT id FROM stream_lake_snap")

    open_count = 0
    closed_catalogs: list[bool] = []

    class _FakeCatalog:
        def __init__(self, _cfg: Any) -> None:
            nonlocal open_count
            open_count += 1

        def load_table(self, _name: str) -> Any:
            return _TableOnlyLake()

        def close(self) -> None:
            closed_catalogs.append(True)

    fake_lake_native: Any = types.ModuleType("vertebra.db.lake._native")
    fake_lake_mod: Any = types.ModuleType("vertebra.db.lake")
    fake_lake_mod.IcebergCatalogConfig = lambda **kw: kw
    fake_lake_mod.SyncLakeCatalog = _FakeCatalog
    monkeypatch.setitem(sys.modules, "vertebra.db.lake._native", fake_lake_native)
    monkeypatch.setitem(sys.modules, "vertebra.db.lake", fake_lake_mod)
    reset_dependency_cache("vertebra.db.lake._native")
    reset_dependency_cache("vertebra.db.lake")
    try:
        lazy_engine = DataFusionEngine(DataFusionConfig())
        lazy_engine._ctx = None
        lazy_engine.register_table(
            TableRegistration(
                name="lazy_lake",
                uri="iceberg://wh/lazy",
                format="iceberg",
                source_table="events",
            )
        )
        assert open_count == 1
        assert lazy_engine.execute_dicts("SELECT COUNT(*) AS cnt FROM lazy_lake") == [{"cnt": 3}]
        assert open_count == 1
        lazy_engine.close()
        assert closed_catalogs == [True]
    finally:
        reset_dependency_cache("vertebra.db.lake._native")
        reset_dependency_cache("vertebra.db.lake")


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_reregistration_deregisters_and_evicts_stale_state(tmp_path: Path) -> None:
    """Verify re-registering an alias deregisters existing tables, evicts stale dicts, and clears opposite store maps."""
    p1 = tmp_path / "p1.parquet"
    p2 = tmp_path / "p2.parquet"
    pq.write_table(pa.Table.from_pylist([{"v": 1}]), p1)
    pq.write_table(pa.Table.from_pylist([{"v": 2}]), p2)

    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("shared", pa.Table.from_pylist([{"v": 0}]))
    assert "shared" in engine._arrow_tables
    engine.register_table(TableRegistration(name="shared", uri=str(p1), format="parquet"))
    assert "shared" not in engine._arrow_tables
    assert engine.execute_dicts("SELECT v FROM shared") == [{"v": 1}]

    engine.register_table(TableRegistration(name="shared", uri=str(p2), format="parquet"))
    assert engine.execute_dicts("SELECT v FROM shared") == [{"v": 2}]

    class _DummySyncStore:
        url = "s3://swap-bucket"

        def get(self, key: str) -> bytes:
            _ = key
            return b""

    engine.register_object_store("s3://swap-bucket", {"region": "us-east-1"})
    assert "s3://swap-bucket" in engine._native_stores
    engine.register_object_store("s3://swap-bucket", _DummySyncStore())
    assert "s3://swap-bucket" not in engine._native_stores
    assert "s3://swap-bucket" in engine._stores
    engine.register_object_store("s3://swap-bucket", {"region": "us-east-1"})
    assert "s3://swap-bucket" not in engine._stores
    assert "s3://swap-bucket" in engine._native_stores


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_explain_plan_referenced_tables_ignores_string_literals_and_preserves_special_aliases() -> None:
    """Verify explain_plan returns [] for literal-only queries and preserves $/# in TableScan aliases."""
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("APEX_ORDERS", pa.Table.from_pylist([{"id": 1}]))
    engine.register_arrow_table("ORDERS$1", pa.Table.from_pylist([{"id": 2}]))

    literal_plan = engine.explain_plan("SELECT 'APEX_ORDERS' AS lbl")
    assert literal_plan["logical_plan"]
    assert literal_plan["referenced_tables"] == []

    special_plan = engine.explain_plan("SELECT id FROM ORDERS$1")
    assert special_plan["referenced_tables"] == ["orders$1"]

    presigned_reg = TableRegistration(
        name="presigned_tbl",
        uri=(
            "https://s3.example.com/data.parquet?X-Amz-Signature=s3_sig"
            "&X-Amz-Security-Token=s3_tok&X-Amz-Credential=s3_cred"
            "&X-Goog-Signature=gcs_sig&X-Goog-Credential=gcs_cred"
            "&session_token=st1&bearer_token=bt1&client_secret=cs1"
            "&access_key=ak1&secret_key=sk1&apikey=ak2&auth=a1"
        ),
        format="parquet",
    )
    rendered = repr(presigned_reg)
    for leaked in (
        "s3_sig",
        "s3_tok",
        "s3_cred",
        "gcs_sig",
        "gcs_cred",
        "st1",
        "bt1",
        "cs1",
        "ak1",
        "sk1",
        "ak2",
        "a1",
    ):
        assert leaked not in rendered


@pytest.mark.skipif(datafusion is None, reason="datafusion package is not installed")
def test_live_vertebra_lake_iceberg_and_ducklake_federation(tmp_path: Path) -> None:
    """Verify DataFusionEngine queries real vertebra.db.lake Iceberg and DuckLake tables with snapshot time travel."""
    pytest.importorskip("vertebra.db.lake._native")
    from vertebra.db.lake import DuckLakeCatalogConfig, IcebergCatalogConfig, SyncLakeCatalog

    ib_wh = (tmp_path / "iceberg_wh").as_uri()
    dl_data = (tmp_path / "ducklake_data").as_uri()
    dl_meta = f"sqlite:///{tmp_path / 'ducklake.sqlite'}"

    ib_cat = SyncLakeCatalog(IcebergCatalogConfig(mode="storage", warehouse=ib_wh))
    dl_cat = SyncLakeCatalog(DuckLakeCatalogConfig(data_path=dl_data, metadata_url=dl_meta))
    engine = DataFusionEngine(DataFusionConfig())
    try:
        ib_cat.create_namespace("analytics")
        ib_tbl = ib_cat.create_table(
            "analytics.orders",
            [("id", "int64", False), ("amount", "int64", False)],
        )
        s1 = ib_tbl.append(pa.table({"id": [1, 2], "amount": [100, 200]}))
        ib_tbl.append(pa.table({"id": [3], "amount": [300]}))

        dl_tbl = dl_cat.create_table(
            "main.tiers",
            [("id", "int64", False), ("tier", "string", False)],
        )
        dl_tbl.append(pa.table({"id": [1, 2, 3], "tier": ["gold", "silver", "platinum"]}))

        engine.register_lake_table("orders_v1", ib_tbl, snapshot_id=s1.snapshot_id)
        engine.register_table(
            TableRegistration(
                name="orders_latest",
                uri=ib_wh,
                format="iceberg",
                source_table="analytics.orders",
            )
        )
        engine.register_table(
            TableRegistration(
                name="tiers_dl",
                uri=dl_data,
                catalog_uri=dl_meta,
                format="ducklake",
                source_table="main.tiers",
            )
        )

        v1_rows = engine.execute_dicts("SELECT id, amount FROM orders_v1 ORDER BY id")
        assert v1_rows == [{"id": 1, "amount": 100}, {"id": 2, "amount": 200}]

        joined = engine.execute_dicts(
            "SELECT o.id, o.amount, t.tier "
            "FROM orders_latest o JOIN tiers_dl t ON o.id = t.id "
            "WHERE o.amount >= 200 ORDER BY o.id"
        )
        assert joined == [
            {"id": 2, "amount": 200, "tier": "silver"},
            {"id": 3, "amount": 300, "tier": "platinum"},
        ]
    finally:
        engine.close()
        ib_cat.close()
        dl_cat.close()
