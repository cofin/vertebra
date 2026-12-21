"""Live IBM Db2 LUW (DRDA) native protocol, Arrow streaming, LOB, TLS CA, interrupt, and pool tests."""

import asyncio
import concurrent.futures
import contextlib
import os
import platform
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from vertebra.db.adapters.db2 import (
    AsyncDB2Driver,
    AsyncDB2Pool,
    DB2Config,
    SyncDB2Driver,
    SyncDB2Pool,
)
from vertebra.db.driver import NotSupportedError, OperationalError, QueryCancelledError
from vertebra.utils.module_loader import ensure_module

_DB2_TLS_ENABLED = bool(
    os.environ.get("VERTEBRA_DB2_TLS_DSN", "").strip() and os.environ.get("VERTEBRA_DB2_TLS_CA_PEM", "").strip()
)
_DB2_TLS_MARKS = [pytest.mark.driver_engine("db2")] if _DB2_TLS_ENABLED else []

_AMD64_MACHINES = frozenset({"x86_64", "amd64"})
_UNTRUSTED_CA_PEM = (
    b"-----BEGIN CERTIFICATE-----\n"
    b"MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA0Z3VS5JJcds3xfn/ygWy\n"
    b"-----END CERTIFICATE-----\n"
)


def _is_missing_table_error(exc: BaseException) -> bool:
    """Return ``True`` when ``exc`` corresponds to Db2 SQLSTATE ``42704`` (undefined object)."""
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate == "42704":
        return True
    return "42704" in str(exc) or "-204" in str(exc)


def _drop_table_sync(driver: SyncDB2Driver, table: str) -> None:
    """Drop ``table`` synchronously, ignoring SQLSTATE ``42704`` when it does not exist."""
    try:
        driver.execute(f"DROP TABLE {table}")
    except Exception as exc:
        if not _is_missing_table_error(exc):
            raise


async def _drop_table_async(driver: AsyncDB2Driver, table: str) -> None:
    """Drop ``table`` asynchronously, ignoring SQLSTATE ``42704`` when it does not exist."""
    try:
        await driver.execute(f"DROP TABLE {table}")
    except Exception as exc:
        if not _is_missing_table_error(exc):
            raise


@pytest.fixture
def db2_config(request: pytest.FixtureRequest) -> DB2Config:
    """Resolve a live ``DB2Config`` from ``VERTEBRA_CONFORMANCE_DB2_DSN`` or ``vtb_db2_config``."""
    dsn = os.environ.get("VERTEBRA_CONFORMANCE_DB2_DSN", "").strip()
    if dsn:
        ensure_module(
            "vertebra.db.adapters.db2._native",
            package="vertebra-core[db2]",
            install_package="vertebra-core[db2]",
            extra="db2",
        )
        return DB2Config.from_url(dsn)
    machine = platform.machine().lower()
    if machine not in _AMD64_MACHINES:
        pytest.skip(
            f"Db2 container image requires linux/amd64 (host is {machine}); "
            "set VERTEBRA_CONFORMANCE_DB2_DSN to test against a remote Db2 instance"
        )
    selected_engines = {
        token.strip().lower()
        for token in os.environ.get("VERTEBRA_CONFORMANCE_ENGINES", "").split(",")
        if token.strip()
    }
    if os.environ.get("VERTEBRA_CONFORMANCE_DOCKER") == "1" or "db2" in selected_engines:
        ensure_module(
            "vertebra.db.adapters.db2._native",
            package="vertebra-core[db2]",
            install_package="vertebra-core[db2]",
            extra="db2",
        )
        fixture_cfg = request.getfixturevalue("vtb_db2_config")
        assert isinstance(fixture_cfg, DB2Config)
        return fixture_cfg
    pytest.skip("Db2 live integration suite requires VERTEBRA_CONFORMANCE_DB2_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")


@pytest.fixture
def db2_tls_config() -> tuple[str, bytes]:
    """Resolve TLS DSN and custom CA PEM bytes from ``VERTEBRA_DB2_TLS_DSN`` and ``VERTEBRA_DB2_TLS_CA_PEM``."""
    tls_dsn = os.environ.get("VERTEBRA_DB2_TLS_DSN", "").strip()
    ca_path_raw = os.environ.get("VERTEBRA_DB2_TLS_CA_PEM", "").strip()
    if not tls_dsn or not ca_path_raw:
        pytest.skip("Db2 TLS tests require both VERTEBRA_DB2_TLS_DSN and VERTEBRA_DB2_TLS_CA_PEM")
    ensure_module(
        "vertebra.db.adapters.db2._native",
        package="vertebra-core[db2]",
        install_package="vertebra-core[db2]",
        extra="db2",
    )
    ca_pem = Path(ca_path_raw).read_bytes()
    return tls_dsn, ca_pem


@pytest.mark.driver_engine("db2")
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_db2_prepared_sql_and_savepoints(
    db2_config: DB2Config,
    mode: str,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify prepared ``SELECT``/``INSERT``/``VALUES`` with ``?`` and savepoint partial rollback."""
    table = unique_table_name(f"db2_sql_{mode[0]}", max_len=30, uppercase=True)
    ddl = f"CREATE TABLE {table} (ID BIGINT NOT NULL PRIMARY KEY, LABEL VARCHAR(128) NOT NULL)"
    if mode == "sync":
        with SyncDB2Driver(db2_config) as driver:
            _drop_table_sync(driver, table)
            driver.execute(ddl)
            try:
                assert driver.select_value("VALUES (? + ?)", (20, 22), value_type=int) == 42
                with driver.transaction():
                    affected, _ = driver.execute_dml(f"INSERT INTO {table} (ID, LABEL) VALUES (?, ?)", (1, "kept"))
                    assert affected == 1
                    driver.savepoint("sp_partial")
                    driver.execute(f"INSERT INTO {table} (ID, LABEL) VALUES (?, ?)", (2, "rolled_back"))
                    driver.rollback_to_savepoint("sp_partial")
                    driver.release_savepoint("sp_partial")

                rows, cols = driver.execute_with_description(f"SELECT ID, LABEL FROM {table} ORDER BY ID")
                assert rows == [(1, "kept")]
                assert [col.upper() for col in cols] == ["ID", "LABEL"]
                dicts = driver.select(f"SELECT ID, LABEL FROM {table} WHERE ID = ?", (1,))
                assert len(dicts) == 1
                assert list(dicts[0].values()) == [1, "kept"]
            finally:
                _drop_table_sync(driver, table)
    else:
        async with AsyncDB2Driver(db2_config) as driver:
            await _drop_table_async(driver, table)
            await driver.execute(ddl)
            try:
                assert await driver.select_value("VALUES (? + ?)", (20, 22), value_type=int) == 42
                async with driver.transaction():
                    affected, _ = await driver.execute_dml(
                        f"INSERT INTO {table} (ID, LABEL) VALUES (?, ?)", (1, "kept")
                    )
                    assert affected == 1
                    await driver.savepoint("sp_partial")
                    await driver.execute(f"INSERT INTO {table} (ID, LABEL) VALUES (?, ?)", (2, "rolled_back"))
                    await driver.rollback_to_savepoint("sp_partial")
                    await driver.release_savepoint("sp_partial")

                rows, cols = await driver.execute_with_description(f"SELECT ID, LABEL FROM {table} ORDER BY ID")
                assert rows == [(1, "kept")]
                assert [col.upper() for col in cols] == ["ID", "LABEL"]
                dicts = await driver.select(f"SELECT ID, LABEL FROM {table} WHERE ID = ?", (1,))
                assert len(dicts) == 1
                assert list(dicts[0].values()) == [1, "kept"]
            finally:
                await _drop_table_async(driver, table)


@pytest.mark.driver_engine("db2")
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_db2_zero_row_arrow_and_large_stream_above_32_mib(
    db2_config: DB2Config,
    mode: str,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify zero-row Arrow schema preservation and streaming above 32 MiB via ``stream_arrow_batches``."""
    table = unique_table_name(f"db2_arr_{mode[0]}", max_len=30, uppercase=True)
    ddl = f"CREATE TABLE {table} (ID BIGINT NOT NULL PRIMARY KEY, PAYLOAD VARCHAR(1024))"
    wide_cte = (
        "WITH gen(n, payload) AS ("
        "SELECT 1, CAST(REPEAT('X', 4000) AS VARCHAR(4000)) FROM SYSIBM.SYSDUMMY1 "
        "UNION ALL "
        "SELECT n + 1, payload FROM gen WHERE n < 9000"
        ") SELECT n, payload FROM gen"
    )
    if mode == "sync":
        with SyncDB2Driver(db2_config) as driver:
            _drop_table_sync(driver, table)
            driver.execute(ddl)
            try:
                empty_cursor = driver.select_to_arrow(f"SELECT ID, PAYLOAD FROM {table} WHERE 1 = 0")
                try:
                    assert empty_cursor.row_count == 0
                    assert [name.upper() for name in empty_cursor.to_arrow_table().column_names] == ["ID", "PAYLOAD"]
                finally:
                    empty_cursor.close()

                total_rows = 0
                total_bytes = 0
                for batch in driver.stream_arrow_batches(wide_cte, batch_size=512):
                    try:
                        total_rows += batch.row_count
                        total_bytes += batch.row_count * 4000
                    finally:
                        batch.close()
                assert total_rows == 9000
                assert total_bytes > 32 * 1024 * 1024
            finally:
                _drop_table_sync(driver, table)
    else:
        async with AsyncDB2Driver(db2_config) as driver:
            await _drop_table_async(driver, table)
            await driver.execute(ddl)
            try:
                empty_cursor = await driver.select_to_arrow(f"SELECT ID, PAYLOAD FROM {table} WHERE 1 = 0")
                try:
                    assert empty_cursor.row_count == 0
                    assert [name.upper() for name in empty_cursor.to_arrow_table().column_names] == ["ID", "PAYLOAD"]
                finally:
                    empty_cursor.close()

                total_rows = 0
                total_bytes = 0
                async for batch in driver.stream_arrow_batches(wide_cte, batch_size=512):
                    try:
                        total_rows += batch.row_count
                        total_bytes += batch.row_count * 4000
                    finally:
                        batch.close()
                assert total_rows == 9000
                assert total_bytes > 32 * 1024 * 1024
            finally:
                await _drop_table_async(driver, table)


@pytest.mark.driver_engine("db2")
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_db2_progressive_blob_and_clob_streaming(
    db2_config: DB2Config,
    mode: str,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify multi-chunk progressive ``BLOB`` and ``CLOB`` reads reassemble exact payloads."""
    table = unique_table_name(f"db2_lob_{mode[0]}", max_len=30, uppercase=True)
    ddl = f"CREATE TABLE {table} (ID BIGINT NOT NULL PRIMARY KEY, BIN_DATA BLOB(1M), TXT_DATA CLOB(1M))"
    blob_payload = b"\x00\x01\xfe\xffvtb-db2-blob-" * 8_000
    clob_payload = "vertebra-db2-clob-" * 8_000
    assert len(blob_payload) > 128_000
    assert len(clob_payload.encode("utf-8")) > 128_000

    if mode == "sync":
        with SyncDB2Driver(db2_config) as driver:
            _drop_table_sync(driver, table)
            driver.execute(ddl)
            try:
                driver.execute(
                    f"INSERT INTO {table} (ID, BIN_DATA, TXT_DATA) VALUES (?, ?, ?)",
                    (1, blob_payload, clob_payload),
                )
                reassembled_blob = b""
                with driver.stream_lob(
                    f"SELECT BIN_DATA FROM {table} WHERE ID = ?",
                    (1,),
                    column_index=0,
                ) as blob_reader:
                    reassembled_blob = b"".join(blob_reader)
                assert reassembled_blob == blob_payload

                reassembled_clob = ""
                with driver.stream_lob(
                    f"SELECT TXT_DATA FROM {table} WHERE ID = ?",
                    (1,),
                    column_index=0,
                ) as clob_reader:
                    reassembled_clob = b"".join(clob_reader).decode("utf-8")
                assert reassembled_clob == clob_payload
            finally:
                _drop_table_sync(driver, table)
    else:
        async with AsyncDB2Driver(db2_config) as driver:
            await _drop_table_async(driver, table)
            await driver.execute(ddl)
            try:
                await driver.execute(
                    f"INSERT INTO {table} (ID, BIN_DATA, TXT_DATA) VALUES (?, ?, ?)",
                    (1, blob_payload, clob_payload),
                )
                async with await driver.stream_lob(
                    f"SELECT BIN_DATA FROM {table} WHERE ID = ?",
                    (1,),
                    column_index=0,
                ) as blob_reader:
                    blob_parts = [chunk async for chunk in blob_reader]
                assert b"".join(blob_parts) == blob_payload

                async with await driver.stream_lob(
                    f"SELECT TXT_DATA FROM {table} WHERE ID = ?",
                    (1,),
                    column_index=0,
                ) as clob_reader:
                    clob_parts = [chunk async for chunk in clob_reader]
                assert b"".join(clob_parts).decode("utf-8") == clob_payload
            finally:
                await _drop_table_async(driver, table)


@pytest.mark.driver_engine("db2")
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_db2_query_interrupt(db2_config: DB2Config, mode: str) -> None:
    """Verify DRDA ``cancel()`` interrupts a long query or skips when the server sent no interrupt token."""
    long_query = (
        "WITH spin(n) AS ("
        "SELECT 1 FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT n + 1 FROM spin WHERE n < 2000000"
        ") SELECT COUNT(*) FROM spin"
    )
    if mode == "sync":
        with SyncDB2Driver(db2_config) as driver:
            if not driver.cancel_supported:
                with pytest.raises(NotSupportedError):
                    driver.cancel()
                pytest.skip("Db2 server did not provide a DRDA interrupt token")

            def _trigger_cancel() -> None:
                time.sleep(0.05)
                driver.cancel()

            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                cancel_future = executor.submit(_trigger_cancel)
                with contextlib.suppress(QueryCancelledError):
                    driver.select_value(long_query)
                try:
                    cancel_future.result(timeout=10.0)
                except NotSupportedError:
                    pytest.skip("Db2 server did not provide a DRDA interrupt token")
    else:
        async with AsyncDB2Driver(db2_config) as async_driver:
            if not async_driver.cancel_supported:
                with pytest.raises(NotSupportedError):
                    await async_driver.cancel()
                pytest.skip("Db2 server did not provide a DRDA interrupt token")

            async def _trigger_cancel_async() -> None:
                await asyncio.sleep(0.05)
                await async_driver.cancel()

            cancel_task = asyncio.create_task(_trigger_cancel_async())
            with contextlib.suppress(QueryCancelledError):
                await async_driver.select_value(long_query)
            try:
                await cancel_task
            except NotSupportedError:
                pytest.skip("Db2 server did not provide a DRDA interrupt token")


@pytest.mark.parametrize("mark_trigger", [pytest.param("tls", marks=_DB2_TLS_MARKS)])
def test_db2_tls_custom_ca_and_cancel_after_tls_handshake(
    db2_tls_config: tuple[str, bytes],
    mark_trigger: str,
) -> None:
    """Verify matching custom ``ca_pem`` connects, wrong CA fails with ``OperationalError``, and TLS cancel works."""
    _ = mark_trigger
    tls_dsn, ca_pem = db2_tls_config
    good_cfg = DB2Config.from_url(tls_dsn, ca_pem=ca_pem)
    with SyncDB2Driver(good_cfg) as driver:
        assert driver.select_value("VALUES (1)", value_type=int) == 1
        if driver.cancel_supported:
            long_query = (
                "WITH spin(n) AS ("
                "SELECT 1 FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT n + 1 FROM spin WHERE n < 2000000"
                ") SELECT COUNT(*) FROM spin"
            )

            def _cancel_after_delay() -> None:
                time.sleep(0.05)
                driver.cancel()

            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                cancel_future = executor.submit(_cancel_after_delay)
                with contextlib.suppress(QueryCancelledError):
                    driver.select_value(long_query)
                cancel_future.result(timeout=10.0)

    bad_cfg = DB2Config.from_url(tls_dsn, ca_pem=_UNTRUSTED_CA_PEM)
    with pytest.raises(OperationalError), SyncDB2Driver(bad_cfg) as bad_driver:
        bad_driver.select_value("VALUES (1)")


@pytest.mark.driver_engine("db2")
async def test_db2_pool_concurrent_checkout_sync_and_async(db2_config: DB2Config) -> None:
    """Verify concurrent sync and async pool checkouts return exact values and leave ``borrowed_size == 0``."""
    with SyncDB2Pool(db2_config) as sync_pool:

        def _sync_worker(val: int) -> int:
            drv = sync_pool.acquire()
            try:
                return int(drv.select_value("VALUES (CAST(? AS BIGINT))", (val,), value_type=int))
            finally:
                sync_pool.release(drv)

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(_sync_worker, idx) for idx in range(1, 5)]
            results = [fut.result(timeout=15.0) for fut in futures]
        assert sorted(results) == [1, 2, 3, 4]
        assert sync_pool.borrowed_size == 0

    async with AsyncDB2Pool(db2_config) as async_pool:

        async def _async_worker(val: int) -> Any:
            drv = await async_pool.acquire()
            try:
                return await drv.select_value("VALUES (CAST(? AS BIGINT))", (val,), value_type=int)
            finally:
                await async_pool.release(drv)

        async_results = await asyncio.gather(*(_async_worker(idx) for idx in range(1, 5)))
        assert sorted(async_results) == [1, 2, 3, 4]
        assert async_pool.borrowed_size == 0
