"""Unit tests for DataFusionEngine configuration, table registration, object store reads, and memfd SCM_RIGHTS."""

from __future__ import annotations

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
        return None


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

        def with_target_partitions(self, partitions: int) -> _FakeSessionConfig:
            self.partitions = partitions
            return self

    class _FakeRuntimeEnvBuilder:
        def __init__(self) -> None:
            self.memory_bytes: int | None = None

        def with_fair_spill_pool(self, size_bytes: int) -> _FakeRuntimeEnvBuilder:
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
