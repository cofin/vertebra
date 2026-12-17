"""Unit tests for DataFusionEngine configuration, table registration, object store reads, and memfd SCM_RIGHTS."""

import json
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
        return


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


@pytest.mark.parametrize("bad_format", ["vortex", "duckdb", "oracle"])
def test_datafusion_register_table_rejects_unsupported_formats(
    bad_format: Literal["vortex", "duckdb", "oracle"],
) -> None:
    """Verify unsupported non-Arrow formats raise NotSupportedError and empty arrow raises ImproperConfigurationError."""
    ctx = None if datafusion is not None else _DeterministicSessionContext()
    engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
    with pytest.raises(NotSupportedError):
        engine.register_table(TableRegistration(name="bad_tbl", uri="file:///tmp/bad.dat", format=bad_format))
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
    return ("\n".join(json.dumps(row) for row in rows) + "\n").encode("utf-8")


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
