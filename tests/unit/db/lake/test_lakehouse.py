"""Unit and integration tests for the `vertebra.db.lake` Python lakehouse package."""

import asyncio
import concurrent.futures
import contextvars
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from vertebra.db.lake import (
    AsyncLakeCatalog,
    DuckLakeCatalogConfig,
    IcebergCatalogConfig,
    LakeScanOptions,
    LakeWriteOptions,
    SyncLakeCatalog,
    project_ducklake_to_iceberg,
    project_iceberg_to_ducklake,
)
from vertebra.db.lake.catalog import (
    _arrow_field_type_str,
    _infer_dialect,
    _is_async_driver,
    _normalize_schema,
    _parse_identifier,
    _parse_namespace,
    _serialize_filter,
    _StdlibSqliteBridge,
    _strip_sqlite_uri,
    _VertebraAsyncDriverBridge,
    _VertebraSyncDriverBridge,
)
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import import_optional, reset_dependency_cache


class _RecordingSyncDriver:
    """In-memory sync driver recording cursor closes, ContextVar state, and commit failures."""

    def __init__(self, *, fail_next_commit: bool = False) -> None:
        self._conn = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
        self.fail_next_commit = fail_next_commit
        self.rollback_count = 0
        self.commit_count = 0
        self.closed_cursors = 0
        self.closed_driver = False
        self.tx_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("tx_token", default=None)
        self.seen_tokens: list[str | None] = []
        self.seen_thread_ids: set[int] = set()

    def begin(self) -> None:
        self.seen_thread_ids.add(threading.get_ident())
        self.tx_var.set("active-tx")
        self._conn.execute("BEGIN IMMEDIATE")

    def cursor(self) -> Any:
        self.seen_thread_ids.add(threading.get_ident())
        self.seen_tokens.append(self.tx_var.get())
        raw_cur = self._conn.cursor()
        parent = self

        class _TrackedCursor:
            @property
            def description(self) -> Any:
                return raw_cur.description

            def execute(self, sql: str, params: Any = None) -> Any:
                return raw_cur.execute(sql, params or ())

            def fetchall(self) -> list[Any]:
                return raw_cur.fetchall()

            def close(self) -> None:
                parent.closed_cursors += 1
                raw_cur.close()

        return _TrackedCursor()

    def execute(self, sql: str, params: Any = None) -> int:
        self.seen_thread_ids.add(threading.get_ident())
        self.seen_tokens.append(self.tx_var.get())
        cur = self._conn.execute(sql, params or ())
        try:
            return max(0, int(cur.rowcount or 0))
        finally:
            cur.close()

    def commit(self) -> None:
        self.seen_thread_ids.add(threading.get_ident())
        self.seen_tokens.append(self.tx_var.get())
        if self.fail_next_commit:
            self.fail_next_commit = False
            msg = "simulated commit failure"
            raise RuntimeError(msg)
        self._conn.commit()
        self.commit_count += 1
        self.tx_var.set(None)

    def rollback(self) -> None:
        self.seen_thread_ids.add(threading.get_ident())
        self.rollback_count += 1
        self._conn.rollback()
        self.tx_var.set(None)

    def close(self) -> None:
        self.closed_driver = True
        self._conn.close()


class _RecordingAsyncDriver:
    """In-memory async SQL driver backed by sqlite3 for testing `_VertebraAsyncDriverBridge`."""

    def __init__(self, *, fail_next_commit: bool = False) -> None:
        self._conn = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
        self.fail_next_commit = fail_next_commit
        self.rollback_count = 0
        self.closed_driver = False
        self.tx_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("async_tx_token", default=None)
        self.seen_tokens: list[str | None] = []

    async def begin(self) -> None:
        self.tx_var.set("async-active")
        self._conn.execute("BEGIN IMMEDIATE")

    async def execute(self, sql: str, params: Any = None) -> int:
        self.seen_tokens.append(self.tx_var.get())
        cur = self._conn.execute(sql, params or ())
        try:
            return max(0, int(cur.rowcount or 0))
        finally:
            cur.close()

    async def execute_with_description(
        self,
        sql: str,
        params: Any = None,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        self.seen_tokens.append(self.tx_var.get())
        cur = self._conn.execute(sql, params or ())
        try:
            cols = tuple(desc[0] for desc in (cur.description or ()))
            rows = [tuple(r) for r in cur.fetchall()]
            return rows, cols
        finally:
            cur.close()

    async def commit(self) -> None:
        self.seen_tokens.append(self.tx_var.get())
        if self.fail_next_commit:
            self.fail_next_commit = False
            msg = "simulated async commit failure"
            raise RuntimeError(msg)
        self._conn.commit()
        self.tx_var.set(None)

    async def rollback(self) -> None:
        self.rollback_count += 1
        self._conn.rollback()
        self.tx_var.set(None)

    async def close(self) -> None:
        self.closed_driver = True
        self._conn.close()


def test_iceberg_config_validation_and_secret_redaction() -> None:
    """Validate IcebergCatalogConfig boundaries, auth exclusivity, and URL/secret redaction."""
    with pytest.raises(ValueError, match="requires a non-empty 'warehouse'"):
        IcebergCatalogConfig(mode="storage")

    with pytest.raises(ValueError, match="requires a non-empty 'uri'"):
        IcebergCatalogConfig(mode="rest")

    with pytest.raises(ValueError, match="timeout_secs must be >= 1"):
        IcebergCatalogConfig(mode="storage", warehouse="memory://wh", timeout_secs=0)

    with pytest.raises(ValueError, match="oauth2_client_id and oauth2_client_secret"):
        IcebergCatalogConfig(
            mode="rest",
            uri="https://catalog.example.com",
            oauth2_client_id="client-1",
        )

    with pytest.raises(ValueError, match="oauth2_scope and oauth2_token_url"):
        IcebergCatalogConfig(
            mode="rest",
            uri="https://catalog.example.com",
            oauth2_scope="PRINCIPAL_ROLE:ALL",
        )

    with pytest.raises(ValueError, match="sigv4_service"):
        IcebergCatalogConfig(
            mode="rest",
            uri="https://catalog.example.com",
            sigv4_service="glue",
            sigv4_region="us-east-1",
        )

    with pytest.raises(ValueError, match="sigv4_service"):
        IcebergCatalogConfig(
            mode="rest",
            uri="https://catalog.example.com",
            sigv4_session_token="orphan-session-token",
        )

    with pytest.raises(ValueError, match="at most one"):
        IcebergCatalogConfig(
            mode="rest",
            uri="https://catalog.example.com",
            bearer_token="tok",
            oauth2_client_id="cid",
            oauth2_client_secret="csec",
        )

    cfg = IcebergCatalogConfig(
        mode="rest",
        uri="https://admin:super-secret-urlpass@polaris.example.com/api?token=url-query-secret",
        warehouse="s3://user:wh-pass@my-bucket/wh?sig=wh-query",
        oauth2_client_id="cid",
        oauth2_client_secret="super-secret-oauth",
        oauth2_token_url="https://authuser:authpass@idp.example.com/token?secret=qs",
        storage_options={"secret_access_key": "super-secret-s3"},
        headers={"X-Api-Key": "super-secret-header"},
    )
    rendered = repr(cfg)
    assert "super-secret-urlpass" not in rendered
    assert "url-query-secret" not in rendered
    assert "wh-pass" not in rendered
    assert "wh-query" not in rendered
    assert "authpass" not in rendered
    assert "super-secret-oauth" not in rendered
    assert "super-secret-s3" not in rendered
    assert "super-secret-header" not in rendered
    assert "<redacted>" in rendered


def test_ducklake_and_scan_write_config_validation() -> None:
    """Validate DuckLakeCatalogConfig, dialect precedence, LakeScanOptions, and LakeWriteOptions."""
    with pytest.raises(ValueError, match="non-empty 'data_path'"):
        DuckLakeCatalogConfig(data_path="", metadata_url="sqlite:///:memory:")

    with pytest.raises(ValueError, match="must not be empty or whitespace"):
        DuckLakeCatalogConfig(data_path="memory://dl", metadata_url="   ")

    with pytest.raises(ValueError, match="either 'metadata_url' or 'driver'"):
        DuckLakeCatalogConfig(data_path="memory://dl")

    with pytest.raises(ValueError, match="data_inlining_row_limit must be >= 0"):
        DuckLakeCatalogConfig(
            data_path="memory://dl",
            metadata_url="sqlite:///:memory:",
            data_inlining_row_limit=-1,
        )

    class _FakePostgresDriver:
        pass

    driver_first = DuckLakeCatalogConfig(
        data_path="s3://bucket/dl",
        metadata_url="sqlite:///:memory:",
        driver=_FakePostgresDriver(),
    )
    assert _infer_dialect(driver_first) == "postgres"

    cfg = DuckLakeCatalogConfig(
        data_path="s3://user:data-secret@bucket/dl",
        metadata_url="postgresql://user:super-secret-pass@db.example.com/catalog",
        storage_options={"secret_access_key": "top-secret"},
        data_inlining_row_limit=100,
    )
    rendered = repr(cfg)
    assert "super-secret-pass" not in rendered
    assert "data-secret" not in rendered
    assert "top-secret" not in rendered
    assert "<redacted>" in rendered
    assert _infer_dialect(cfg) == "postgres"

    with pytest.raises(ValueError, match="cannot specify both snapshot_id and as_of_timestamp_ms"):
        LakeScanOptions(snapshot_id=1, as_of_timestamp_ms=1000)

    with pytest.raises(ValueError, match="batch_size must be >= 1"):
        LakeScanOptions(batch_size=0)

    with pytest.raises(ValueError, match="max_row_group_size must be >= 1"):
        LakeWriteOptions(max_row_group_size=0)


def test_helpers_sync_and_async_bridges_rollback_and_cursor_cleanup() -> None:
    """Verify namespace parsing, cursor cleanup, ContextVar retention, and commit-failure recovery."""
    assert _parse_identifier("analytics.events") == (["analytics"], "events")
    assert _parse_identifier(["db", "schema", "tbl"]) == (["db", "schema"], "tbl")
    assert _parse_namespace("org.analytics") == ["org", "analytics"]
    assert _parse_namespace(["org", "analytics"]) == ["org", "analytics"]
    with pytest.raises(ValueError, match="must not be empty"):
        _parse_identifier("")
    with pytest.raises(ValueError, match="must not be empty"):
        _parse_namespace("   ")

    assert _strip_sqlite_uri("sqlite:///:memory:") == ":memory:"
    assert _strip_sqlite_uri("sqlite:////tmp/cat.db") == "/tmp/cat.db"

    norm = _normalize_schema([("id", "int64", False), ("name", "string")])
    assert norm == [("id", "int64", False), ("name", "string", True)]
    assert _arrow_field_type_str("timestamp[us, tz=UTC]") == "timestamptz"
    assert _arrow_field_type_str("decimal128(10, 2)") == "decimal(10, 2)"

    encoded = _serialize_filter({"op": "eq", "column": "id", "value": 42})
    assert encoded is not None
    assert '"eq"' in encoded
    assert _serialize_filter(None) is None

    bridge = _StdlibSqliteBridge(":memory:")
    tx = bridge.begin()
    tx.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)", [])
    tx.execute("INSERT INTO items (id, name) VALUES (?, ?)", [1, "alpha"])
    tx.commit()

    tx2 = bridge.begin()
    cols, rows = tx2.query("SELECT id, name FROM items", [])
    assert cols == ["id", "name"]
    assert rows == [[1, "alpha"]]
    tx2.execute("INSERT INTO items (id, name) VALUES (?, ?)", [2, "rolled-back"])
    tx2.rollback()

    tx3 = bridge.begin()
    _, rows_after = tx3.query("SELECT id FROM items", [])
    assert rows_after == [[1]]
    tx3.commit()
    bridge.close()

    sync_driver = _RecordingSyncDriver(fail_next_commit=True)
    sync_bridge = _VertebraSyncDriverBridge(sync_driver)
    tx_fail = sync_bridge.begin()
    tx_fail.execute("CREATE TABLE rec (id INTEGER)", [])
    tx_fail.execute("INSERT INTO rec (id) VALUES (?)", [1])
    with pytest.raises(RuntimeError, match="simulated commit failure"):
        tx_fail.commit()
    assert sync_driver.rollback_count == 1

    tx_ok = sync_bridge.begin()
    tx_ok.execute("CREATE TABLE IF NOT EXISTS rec (id INTEGER)", [])
    tx_ok.execute("INSERT INTO rec (id) VALUES (?)", [7])
    q_cols, q_rows = tx_ok.query("SELECT id FROM rec", [])
    assert q_cols == ["id"]
    assert q_rows == [[7]]
    tx_ok.commit()
    assert sync_driver.closed_cursors >= 1
    assert all(tok == "active-tx" for tok in sync_driver.seen_tokens)
    sync_driver.close()

    async_driver = _RecordingAsyncDriver(fail_next_commit=True)
    assert _is_async_driver(async_driver) is True
    async_bridge = _VertebraAsyncDriverBridge(async_driver, prefer_running_loop=False)
    try:
        atx_fail = async_bridge.begin()
        atx_fail.execute("CREATE TABLE arec (id INTEGER)", [])
        atx_fail.execute("INSERT INTO arec (id) VALUES (?)", [10])
        with pytest.raises(RuntimeError, match="simulated async commit failure"):
            atx_fail.commit()
        assert async_driver.rollback_count == 1

        atx_ok = async_bridge.begin()
        atx_ok.execute("CREATE TABLE IF NOT EXISTS arec (id INTEGER)", [])
        atx_ok.execute("INSERT INTO arec (id) VALUES (?)", [42])
        acols, arows = atx_ok.query("SELECT id FROM arec", [])
        assert acols == ["id"]
        assert arows == [[42]]
        atx_ok.commit()
        assert all(tok == "async-active" for tok in async_driver.seen_tokens)
    finally:
        async_bridge.close()
        assert async_driver.closed_driver is False


def test_async_driver_bridge_actor_cancellation_and_loop_stop_recovery() -> None:
    """Cancelling the async transaction actor rolls back cleanly and never deadlocks _dispatch or next begin."""
    async_driver = _RecordingAsyncDriver()
    bridge = _VertebraAsyncDriverBridge(async_driver, prefer_running_loop=False)
    try:
        tx = bridge.begin()
        tx.execute("CREATE TABLE cancel_rec (id INTEGER)", [])
        tx.execute("INSERT INTO cancel_rec (id) VALUES (?)", [1])

        tx._task_future.cancel()
        deadline = time.monotonic() + 5.0
        while not tx._task_future.done() and time.monotonic() < deadline:
            time.sleep(0.005)
        assert tx._task_future.done()

        with pytest.raises(RuntimeError, match="no longer running"):
            tx.query("SELECT id FROM cancel_rec", [])

        tx.rollback()
        assert async_driver.rollback_count == 1

        tx2 = bridge.begin()
        tx2.execute("CREATE TABLE IF NOT EXISTS cancel_rec (id INTEGER)", [])
        tx2.execute("INSERT INTO cancel_rec (id) VALUES (?)", [2])
        cols, rows = tx2.query("SELECT id FROM cancel_rec", [])
        assert cols == ["id"]
        assert rows == [[2]]
        tx2.commit()
    finally:
        bridge.close()

    with pytest.raises(RuntimeError, match="closed"):
        bridge.begin()


def test_missing_native_extension_raises_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Opening a catalog without `vertebra.db.lake._native` raises MissingDependencyError."""
    monkeypatch.setitem(sys.modules, "vertebra.db.lake._native", None)
    reset_dependency_cache("vertebra.db.lake._native")
    try:
        cfg = IcebergCatalogConfig(mode="storage", warehouse="memory://wh")
        with pytest.raises(MissingDependencyError) as exc_info:
            SyncLakeCatalog(cfg)
        assert exc_info.value.package == "vertebra-core[lake]"
        assert exc_info.value.install_package == "vertebra-core[lake]"
    finally:
        reset_dependency_cache("vertebra.db.lake._native")


def test_native_iceberg_ducklake_roundtrip_projection_and_concurrency(tmp_path: Path) -> None:
    """Run full native Iceberg, DuckLake, projection, Arrow/Polars, and concurrency checks."""
    native = import_optional("vertebra.db.lake._native")
    if native is None:
        pytest.skip("vertebra.db.lake._native extension not compiled in this environment")
    pa = pytest.importorskip("pyarrow")
    from vertebra._vertebra import NotSupportedError, SerializationFailure

    assert native.GIL_USED is False

    shared_root = f"file://{tmp_path / 'shared_store'}"
    db_file = tmp_path / "ducklake.sqlite"
    (tmp_path / "shared_store").mkdir(parents=True, exist_ok=True)

    with (
        SyncLakeCatalog(IcebergCatalogConfig(mode="storage", warehouse=shared_root)) as ib_cat,
        SyncLakeCatalog(
            DuckLakeCatalogConfig(
                data_path=shared_root,
                metadata_url=f"sqlite:///{db_file}",
                data_inlining_row_limit=2,
            )
        ) as dl_cat,
    ):
        ib_cat.create_namespace("org.analytics")
        table = ib_cat.create_table(
            "org.analytics.events",
            [("id", "int64", False), ("label", "string", True)],
        )
        assert ib_cat.list_tables("org.analytics") == [(["org", "analytics"], "events")]

        stale_table = ib_cat.load_table("org.analytics.events")
        b1 = pa.table({"id": pa.array([1, 2, 3], type=pa.int64()), "label": ["a", "b", "c"]})
        s1 = table.append(b1, options=LakeWriteOptions(compression="snappy", max_row_group_size=1024))
        assert s1.snapshot_id > 0

        time.sleep(0.01)
        between_ms = int(time.time() * 1000)
        time.sleep(0.01)

        b2 = pa.table({"id": pa.array([4, 5], type=pa.int64()), "label": ["d", "e"]})
        s2 = table.append(b2)
        assert s2.snapshot_id > s1.snapshot_id

        with pytest.raises(SerializationFailure):
            stale_table.append(b1)

        assert table.scan(snapshot_id=s1.snapshot_id).to_arrow_table().column("id").to_pylist() == [1, 2, 3]
        assert table.scan(as_of_timestamp_ms=between_ms).to_arrow_table().column("id").to_pylist() == [1, 2, 3]

        filtered = table.scan(columns=["id"], filter={"op": "ge", "column": "id", "value": 4}).to_arrow_table()
        assert filtered.column("id").to_pylist() == [4, 5]

        cursor = table.scan(columns=["id"]).to_arrow_cursor()
        assert sorted(row["id"] for row in cursor.to_pylist()) == [1, 2, 3, 4, 5]

        scan_for_capsule = table.scan(columns=["id"])
        same_schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
        capsule = scan_for_capsule.__arrow_c_stream__(same_schema)
        assert capsule is not None

        wrong_schema = pa.schema([pa.field("id", pa.string())])
        with pytest.raises(NotImplementedError):
            table.scan(columns=["id"]).__arrow_c_stream__(wrong_schema)

        released_capsule = same_schema.__arrow_c_schema__()
        _ = pa.Schema._import_from_c_capsule(released_capsule)
        with pytest.raises(ValueError, match="released"):
            table.scan(columns=["id"]).__arrow_c_stream__(released_capsule)

        pl = import_optional("polars")
        if pl is not None:
            df = table.scan(columns=["id"]).to_polars()
            assert sorted(df["id"].to_list()) == [1, 2, 3, 4, 5]

        proj = project_iceberg_to_ducklake(table, dl_cat, "main.from_iceberg")
        assert proj.bytes_copied == 0
        dl_from_ib = dl_cat.load_table("main.from_iceberg")
        assert sorted(dl_from_ib.scan().to_arrow_table().column("id").to_pylist()) == [1, 2, 3, 4, 5]

        proj_back = project_ducklake_to_iceberg(dl_from_ib, ib_cat, "org.analytics.roundtripped")
        assert proj_back.bytes_copied == 0
        ib_back = ib_cat.load_table("org.analytics.roundtripped")
        assert sorted(ib_back.scan().to_arrow_table().column("id").to_pylist()) == [1, 2, 3, 4, 5]

        dl_from_ib.append(pa.table({"id": pa.array([99], type=pa.int64()), "label": ["inline"]}))
        with pytest.raises(NotSupportedError):
            project_ducklake_to_iceberg(dl_from_ib, ib_cat, "org.analytics.fail_inline", flush_inlined=False)

        with pytest.raises(ValueError, match="not an Iceberg catalog"):
            project_ducklake_to_iceberg(dl_from_ib, dl_cat, "main.invalid_target")

        flushed = dl_from_ib.flush_inlined_data()
        assert flushed is not None
        proj_again = project_ducklake_to_iceberg(dl_from_ib, ib_cat, "org.analytics.roundtripped")
        assert proj_again.bytes_copied == 0
        assert sorted(
            ib_cat.load_table("org.analytics.roundtripped").scan().to_arrow_table().column("id").to_pylist()
        ) == [1, 2, 3, 4, 5, 99]

        def _worker(idx: int) -> list[int]:
            return sorted(table.scan(columns=["id"]).to_arrow_table().column("id").to_pylist())

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(_worker, range(8)))
        assert all(r == [1, 2, 3, 4, 5] for r in results)


def test_native_contextvar_sync_driver_and_async_catalog(tmp_path: Path) -> None:
    """Verify dedicated actor preserves ContextVar on sync drivers and async catalog works cleanly."""
    native = import_optional("vertebra.db.lake._native")
    if native is None:
        pytest.skip("vertebra.db.lake._native extension not compiled in this environment")
    pa = pytest.importorskip("pyarrow")

    sync_driver = _RecordingSyncDriver()
    data_root = f"file://{tmp_path / 'cv_store'}"
    (tmp_path / "cv_store").mkdir(parents=True, exist_ok=True)
    with SyncLakeCatalog(DuckLakeCatalogConfig(data_path=data_root, driver=sync_driver, dialect="sqlite")) as dl_cat:
        tbl = dl_cat.create_table("main.cv_tbl", [("id", "int64", False)])
        tbl.append(pa.table({"id": pa.array([11, 22], type=pa.int64())}))
        assert sorted(tbl.scan().to_arrow_table().column("id").to_pylist()) == [11, 22]

    assert sync_driver.closed_driver is False
    assert len(sync_driver.seen_thread_ids) == 1
    assert all(tok == "active-tx" for tok in sync_driver.seen_tokens)
    sync_driver.close()

    async def _run_async() -> None:
        async_driver = _RecordingAsyncDriver()
        async_root = f"file://{tmp_path / 'async_store'}"
        (tmp_path / "async_store").mkdir(parents=True, exist_ok=True)
        async with AsyncLakeCatalog(
            DuckLakeCatalogConfig(data_path=async_root, driver=async_driver, dialect="sqlite")
        ) as acat:
            atbl = await acat.create_table("main.async_tbl", [("id", "int64", False)])
            snap = await atbl.append(pa.table({"id": pa.array([100, 200], type=pa.int64())}))
            assert snap.snapshot_id > 0
            handle = await atbl.scan(columns=["id"])
            assert sorted(handle.to_arrow_table().column("id").to_pylist()) == [100, 200]
        assert async_driver.closed_driver is False
        await async_driver.close()

    asyncio.run(_run_async())


def test_native_cancelled_begin_and_sync_shutdown_handshake(tmp_path: Path) -> None:
    """Verify cancelled Begin never deadlocks SqlActorRunner and close() waits for shutdown handshake."""
    native = import_optional("vertebra.db.lake._native")
    if native is None:
        pytest.skip("vertebra.db.lake._native extension not compiled in this environment")

    events: list[str] = []
    block_second_begin = threading.Event()
    second_begin_entered = threading.Event()
    release_second_begin = threading.Event()
    begin_calls = 0

    class _GatedDriver(_RecordingSyncDriver):
        def begin(self) -> None:
            nonlocal begin_calls
            begin_calls += 1
            if block_second_begin.is_set():
                block_second_begin.clear()
                second_begin_entered.set()
                release_second_begin.wait(timeout=5.0)
            super().begin()

        def rollback(self) -> None:
            events.append("rollback")
            super().rollback()

        def close(self) -> None:
            events.append("driver_close")
            super().close()

    async def _run() -> None:
        driver = _GatedDriver()
        data_root = f"file://{tmp_path / 'cancel_begin_store'}"
        (tmp_path / "cancel_begin_store").mkdir(parents=True, exist_ok=True)
        cat = AsyncLakeCatalog(DuckLakeCatalogConfig(data_path=data_root, driver=driver, dialect="sqlite"))
        try:
            _ = await cat.list_namespaces()
            block_second_begin.set()
            cancelled_task = asyncio.create_task(cat.list_namespaces())
            await asyncio.to_thread(second_begin_entered.wait, 5.0)
            cancelled_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled_task
            release_second_begin.set()
            namespaces = await asyncio.wait_for(cat.list_namespaces(), timeout=5.0)
            assert isinstance(namespaces, list)
            assert "rollback" in events
        finally:
            await cat.aclose()
            driver.close()

    asyncio.run(_run())
    assert events[-1] == "driver_close"
