"""Live SAP ASE / Sybase (TDS 5.0) native protocol, codec, Arrow, cursor, and transaction suite."""

import os
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal

import pytest

from vertebra.db.adapters.sybase import AsyncSybaseDriver, SybaseConfig, SyncSybaseDriver
from vertebra.utils.module_loader import ensure_module

pytestmark = [pytest.mark.driver_engine("sybase")]


class _SybaseRollbackSentinelError(RuntimeError):
    """Sentinel error used to verify Sybase explicit transaction rollback."""


def _drop_if_exists_sql(table: str) -> str:
    """Return an ASE-compatible idempotent ``DROP TABLE`` statement for ``table``."""
    return f"IF OBJECT_ID('{table}') IS NOT NULL DROP TABLE {table}"


@pytest.fixture
def sybase_config(request: pytest.FixtureRequest) -> SybaseConfig:
    """Resolve a live ``SybaseConfig`` from ``VERTEBRA_CONFORMANCE_SYBASE_DSN`` or ``vtb_sybase_config``."""
    dsn = os.environ.get("VERTEBRA_CONFORMANCE_SYBASE_DSN", "").strip()
    selected_engines = {
        token.strip().lower()
        for token in os.environ.get("VERTEBRA_CONFORMANCE_ENGINES", "").split(",")
        if token.strip()
    }
    docker_enabled = os.environ.get("VERTEBRA_CONFORMANCE_DOCKER") == "1" or "sybase" in selected_engines
    if not dsn and not docker_enabled:
        pytest.skip(
            "Sybase live integration suite requires VERTEBRA_CONFORMANCE_SYBASE_DSN or VERTEBRA_CONFORMANCE_DOCKER=1"
        )
    ensure_module("vertebra.db.adapters.sybase._native", package="vertebra-core[sybase]", extra="sybase")
    if dsn:
        return SybaseConfig.from_url(dsn)
    fixture_cfg = request.getfixturevalue("vtb_sybase_config")
    assert isinstance(fixture_cfg, SybaseConfig)
    return fixture_cfg


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sybase_autocommit_ddl_and_transactions(
    sybase_config: SybaseConfig,
    mode: str,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify autocommit DDL avoids Sybase error 2762 and ``transaction()`` commits and rolls back cleanly."""
    table = unique_table_name(f"syb_tx_{mode[0]}", max_len=30)
    ddl = f"CREATE TABLE {table} (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)"

    if mode == "sync":
        with SyncSybaseDriver(sybase_config) as driver:
            driver.execute(_drop_if_exists_sql(table))
            driver.execute(ddl)
            try:
                with driver.transaction():
                    driver.execute(f"INSERT INTO {table} (id, label) VALUES (?, ?)", (1, "committed"))

                assert driver.select_value(f"SELECT label FROM {table} WHERE id = ?", (1,)) == "committed"

                with pytest.raises(_SybaseRollbackSentinelError), driver.transaction():
                    driver.execute(f"INSERT INTO {table} (id, label) VALUES (?, ?)", (2, "reverted"))
                    raise _SybaseRollbackSentinelError("abort sync sybase transaction")

                assert driver.select_one_or_none(f"SELECT id FROM {table} WHERE id = ?", (2,)) is None
            finally:
                driver.execute(_drop_if_exists_sql(table))
    else:
        async with AsyncSybaseDriver(sybase_config) as driver:
            await driver.execute(_drop_if_exists_sql(table))
            await driver.execute(ddl)
            try:
                async with driver.transaction():
                    await driver.execute(f"INSERT INTO {table} (id, label) VALUES (?, ?)", (1, "committed"))

                assert await driver.select_value(f"SELECT label FROM {table} WHERE id = ?", (1,)) == "committed"

                with pytest.raises(_SybaseRollbackSentinelError):
                    async with driver.transaction():
                        await driver.execute(f"INSERT INTO {table} (id, label) VALUES (?, ?)", (2, "reverted"))
                        raise _SybaseRollbackSentinelError("abort async sybase transaction")

                assert await driver.select_one_or_none(f"SELECT id FROM {table} WHERE id = ?", (2,)) is None
            finally:
                await driver.execute(_drop_if_exists_sql(table))


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sybase_types_roundtrip_and_cached_dynamic_statements(
    sybase_config: SybaseConfig,
    mode: str,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify exact numeric, money, unichar, date, datetime, bigdatetime, NULL round trips and dynamic cache reuse."""
    table = unique_table_name(f"syb_typ_{mode[0]}", max_len=30)
    ddl = (
        f"CREATE TABLE {table} ("
        "id INT PRIMARY KEY, "
        "num_val NUMERIC(18, 4) NULL, "
        "money_val MONEY NULL, "
        "uni_val UNICHAR(8) NULL, "
        "date_val DATE NULL, "
        "dt_val DATETIME NULL, "
        "bigdt_val BIGDATETIME NULL"
        ")"
    )
    sample_num = Decimal("-1234567890.1234")
    sample_money = Decimal("98765.4321")
    sample_uni = "脊椎ASE"
    sample_date = date(2026, 12, 8)
    sample_dt = datetime(2026, 12, 8, 14, 30, 15)
    sample_bigdt = datetime(2026, 12, 8, 14, 30, 15, 654321)
    insert_sql = (
        f"INSERT INTO {table} (id, num_val, money_val, uni_val, date_val, dt_val, bigdt_val) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)"
    )
    select_sql = f"SELECT id, num_val, money_val, uni_val, date_val, dt_val, bigdt_val FROM {table} WHERE id = ?"

    if mode == "sync":
        with SyncSybaseDriver(sybase_config) as driver:
            driver.execute(_drop_if_exists_sql(table))
            driver.execute(ddl)
            try:
                assert (
                    driver.execute(
                        insert_sql,
                        (1, sample_num, sample_money, sample_uni, sample_date, sample_dt, sample_bigdt),
                    )
                    == 1
                )
                assert driver.execute(insert_sql, (2, None, None, None, None, None, None)) == 1

                row = driver.select_one(select_sql, (1,))
                assert int(row["id"]) == 1
                assert Decimal(str(row["num_val"])) == sample_num
                assert Decimal(str(row["money_val"])) == sample_money
                assert str(row["uni_val"]).rstrip() == sample_uni
                assert row["date_val"] == sample_date
                assert isinstance(row["dt_val"], datetime)
                assert row["dt_val"].replace(tzinfo=None) == sample_dt
                assert isinstance(row["bigdt_val"], datetime)
                assert row["bigdt_val"].replace(tzinfo=None) == sample_bigdt

                null_row = driver.select_one(select_sql, (2,))
                assert int(null_row["id"]) == 2
                assert null_row["num_val"] is None
                assert null_row["money_val"] is None
                assert null_row["uni_val"] is None
                assert null_row["date_val"] is None
                assert null_row["dt_val"] is None
                assert null_row["bigdt_val"] is None
            finally:
                driver.execute(_drop_if_exists_sql(table))
    else:
        async with AsyncSybaseDriver(sybase_config) as driver:
            await driver.execute(_drop_if_exists_sql(table))
            await driver.execute(ddl)
            try:
                assert (
                    await driver.execute(
                        insert_sql,
                        (1, sample_num, sample_money, sample_uni, sample_date, sample_dt, sample_bigdt),
                    )
                    == 1
                )
                assert await driver.execute(insert_sql, (2, None, None, None, None, None, None)) == 1

                row = await driver.select_one(select_sql, (1,))
                assert int(row["id"]) == 1
                assert Decimal(str(row["num_val"])) == sample_num
                assert Decimal(str(row["money_val"])) == sample_money
                assert str(row["uni_val"]).rstrip() == sample_uni
                assert row["date_val"] == sample_date
                assert isinstance(row["dt_val"], datetime)
                assert row["dt_val"].replace(tzinfo=None) == sample_dt
                assert isinstance(row["bigdt_val"], datetime)
                assert row["bigdt_val"].replace(tzinfo=None) == sample_bigdt

                null_row = await driver.select_one(select_sql, (2,))
                assert int(null_row["id"]) == 2
                assert null_row["num_val"] is None
                assert null_row["money_val"] is None
                assert null_row["uni_val"] is None
                assert null_row["date_val"] is None
                assert null_row["dt_val"] is None
                assert null_row["bigdt_val"] is None
            finally:
                await driver.execute(_drop_if_exists_sql(table))


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sybase_zero_row_arrow_connect_database_and_cursors(
    sybase_config: SybaseConfig,
    mode: str,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify zero-row ``select_to_arrow`` schema, ``connect_database('master')``, and PEP 249 cursor methods."""
    table = unique_table_name(f"syb_cur_{mode[0]}", max_len=30)
    ddl = f"CREATE TABLE {table} (id INT PRIMARY KEY, label VARCHAR(32) NOT NULL)"

    if mode == "sync":
        with SyncSybaseDriver(sybase_config) as driver:
            driver.execute(_drop_if_exists_sql(table))
            driver.execute(ddl)
            try:
                with driver.select_to_arrow(f"SELECT id, label FROM {table} WHERE id < ?", (0,)) as empty_cursor:
                    assert empty_cursor.row_count == 0
                    arrow_table = empty_cursor.to_pyarrow()
                    assert arrow_table.num_rows == 0
                    assert [name.lower() for name in arrow_table.schema.names] == ["id", "label"]

                driver.execute_many(
                    f"INSERT INTO {table} (id, label) VALUES (?, ?)",
                    [(1, "one"), (2, "two"), (3, "three"), (4, "four")],
                )

                with driver.cursor() as cur:
                    cur.execute(f"SELECT id, label FROM {table} ORDER BY id")
                    assert cur.description is not None
                    assert [col[0].lower() for col in cur.description] == ["id", "label"]
                    assert cur.fetchone() == (1, "one")
                    assert cur.fetchmany(2) == [(2, "two"), (3, "three")]
                    assert cur.fetchall() == [(4, "four")]

                with driver.connect_database("master") as master_driver:
                    assert master_driver.config.database == "master"
                    assert master_driver.select_value("SELECT DB_NAME()") == "master"
            finally:
                driver.execute(_drop_if_exists_sql(table))
    else:
        async with AsyncSybaseDriver(sybase_config) as driver:
            await driver.execute(_drop_if_exists_sql(table))
            await driver.execute(ddl)
            try:
                with await driver.select_to_arrow(f"SELECT id, label FROM {table} WHERE id < ?", (0,)) as empty_cursor:
                    assert empty_cursor.row_count == 0
                    arrow_table = empty_cursor.to_pyarrow()
                    assert arrow_table.num_rows == 0
                    assert [name.lower() for name in arrow_table.schema.names] == ["id", "label"]

                await driver.execute_many(
                    f"INSERT INTO {table} (id, label) VALUES (?, ?)",
                    [(1, "one"), (2, "two"), (3, "three"), (4, "four")],
                )

                async with driver.cursor() as cur:
                    await cur.execute(f"SELECT id, label FROM {table} ORDER BY id")
                    assert cur.description is not None
                    assert [col[0].lower() for col in cur.description] == ["id", "label"]
                    assert await cur.fetchone() == (1, "one")
                    assert await cur.fetchmany(2) == [(2, "two"), (3, "three")]
                    assert await cur.fetchall() == [(4, "four")]

                async with await driver.connect_database("master") as master_driver:
                    assert master_driver.config.database == "master"
                    assert await master_driver.select_value("SELECT DB_NAME()") == "master"
            finally:
                await driver.execute(_drop_if_exists_sql(table))
