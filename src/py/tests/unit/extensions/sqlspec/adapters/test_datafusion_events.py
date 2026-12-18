"""Unit tests for Apache DataFusion SQLSpec events, Litestar, reconciler, and lazy exports."""

from typing import Any

import pytest
from sqlspec.migrations.context import MigrationContext

import vertebra.extensions.sqlspec.adapters.datafusion as datafusion_pkg
from vertebra.extensions.sqlspec.adapters.datafusion.config import (
    DataFusionAsyncConfig,
    DataFusionSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.datafusion.events import DataFusionEventQueueStore
from vertebra.extensions.sqlspec.adapters.datafusion.litestar import DataFusionLitestarStore
from vertebra.extensions.sqlspec.adapters.datafusion.reconcile import down, downgrade, reconcile
from vertebra.utils.module_loader import import_optional

_REQUIRES_DATAFUSION = pytest.mark.skipif(
    import_optional("datafusion") is None,
    reason="optional 'datafusion' package not installed",
)


def test_datafusion_event_queue_store_ddl_schema_target_and_drops() -> None:
    """Verify `DataFusionEventQueueStore` emits index-free DDL, postgres-parsed SchemaTarget, and drops."""
    cfg = DataFusionSyncConfig(extension_config={"events": {"queue_table": "public.df_events"}})
    try:
        store = DataFusionEventQueueStore(cfg)
        assert store.adapter_name == "vertebra_datafusion"
        assert store.dialect == "datafusion"
        assert store.companion_index_statement() is None
        assert store.get_companion_indexes() == []

        statements = store.create_statements()
        assert len(statements) == 1
        assert "CREATE TABLE IF NOT EXISTS" in statements[0]
        assert "CREATE INDEX" not in statements[0]
        assert "VARCHAR" in statements[0]
        assert "TIMESTAMP" in statements[0]

        targets = store.get_schema_targets()
        assert len(targets) == 1
        assert targets[0].table_name == "df_events"
        assert targets[0].schema == "public"

        drops = store.downgrade_drops()
        assert [d.statement for d in drops] == ["DROP TABLE IF EXISTS public.df_events"]

        bare_cfg = DataFusionSyncConfig(extension_config={"events": {"queue_table": "df_events_bare"}})
        try:
            bare_store = DataFusionEventQueueStore(bare_cfg)
            bare_target = bare_store.get_schema_targets()[0]
            assert bare_target.table_name == "df_events_bare"
        finally:
            bare_cfg.close()
    finally:
        cfg.close()


def test_datafusion_extension_stores_ddl_and_schema_targets_offline() -> None:
    """Verify DataFusion Litestar store builds index-free DDL and drops without live `datafusion`."""
    cfg = DataFusionSyncConfig(
        extension_config={
            "litestar": {"session_table": "df_sessions"},
        }
    )
    try:
        litestar_store = DataFusionLitestarStore(cfg)
        assert litestar_store.adapter_name == "vertebra_datafusion"
        assert litestar_store.get_companion_indexes() == []
        assert "CREATE INDEX" not in litestar_store._table_ddl()
        assert litestar_store.get_schema_targets()[0].table_name == "df_sessions"
        assert [d.statement for d in litestar_store.downgrade_drops()] == ['DROP TABLE IF EXISTS "df_sessions"']
    finally:
        cfg.close()


@_REQUIRES_DATAFUSION
def test_datafusion_event_queue_store_live() -> None:
    """Verify `DataFusionEventQueueStore` creates its table on a live in-process DataFusion session."""
    bare_cfg = DataFusionSyncConfig(extension_config={"events": {"queue_table": "df_events_bare"}})
    try:
        bare_store = DataFusionEventQueueStore(bare_cfg)
        with bare_cfg.provide_session() as driver:
            driver.execute(bare_store.create_statements()[0])
            tables = {t.get("table_name") for t in driver.data_dictionary.get_tables(driver)}
            assert "df_events_bare" in tables
    finally:
        bare_cfg.close()


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_litestar_store_crud_expiry_and_validation(mode: str) -> None:
    """Verify `DataFusionLitestarStore` DDL, queries, missing-table handling, and live CRUD."""
    cfg: Any = (
        DataFusionSyncConfig(extension_config={"litestar": {"session_table": "df_sessions"}})
        if mode == "sync"
        else DataFusionAsyncConfig(extension_config={"litestar": {"session_table": "df_sessions"}})
    )
    try:
        store = DataFusionLitestarStore(cfg)
        assert store.adapter_name == "vertebra_datafusion"
        assert store.get_companion_indexes() == []
        assert "CREATE INDEX" not in store._table_ddl()
        assert store.get_schema_targets()[0].table_name == "df_sessions"
        assert [d.statement for d in store.downgrade_drops()] == ['DROP TABLE IF EXISTS "df_sessions"']

        assert await store.get("missing-before-create") is None
        assert await store.exists("missing-before-create") is False
        assert await store.expires_in("missing-before-create") is None
        assert await store.delete_expired() == 0

        await store.create_table()
        await store.set("k1", b"payload-1", expires_in=120)
        assert await store.get("k1") == b"payload-1"
        assert await store.exists("k1") is True
        remaining = await store.expires_in("k1")
        assert remaining is not None and 60 <= remaining <= 125

        await store.set("k1", b"payload-2", expires_in=120)
        assert await store.get("k1", renew_for=300) == b"payload-2"
        renewed = await store.expires_in("k1")
        assert renewed is not None and renewed > 200

        await store.set("k-expired", b"old", expires_in=-5)
        assert await store.exists("k-expired") is False
        assert await store.get("k-expired") is None

        await store.set("k-expired-2", b"old-2", expires_in=-5)
        removed = await store.delete_expired()
        assert removed == 1

        await store.delete("k1")
        assert await store.get("k1") is None

        await store.set("k2", b"stay")
        await store.delete_all()
        assert await store.get("k2") is None
    finally:
        if mode == "sync":
            cfg.close()
        else:
            await cfg.close()


@pytest.mark.parametrize("bad_name", ["", " lead", "a.b.c", "bad-name!", "a" * 200])
def test_datafusion_litestar_store_rejects_invalid_table_names(bad_name: str) -> None:
    """Verify invalid Litestar session table names raise `ValueError`."""
    with pytest.raises(ValueError, match="Invalid table name"):
        DataFusionLitestarStore._ensure_table_name(bad_name)


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_reconcile_and_downgrade_live(mode: str) -> None:
    """Verify `reconcile` and `downgrade` create and drop Events and Litestar tables on DataFusion."""
    assert down is downgrade
    ext_cfg = {
        "events": {"queue_table": "reconcile_events", "migration_mode": "reconcile"},
        "litestar": {"session_table": "reconcile_sessions", "migration_mode": "reconcile"},
    }
    if mode == "sync":
        cfg = DataFusionSyncConfig(extension_config=ext_cfg)
        try:
            with cfg.provide_session() as driver:
                ctx = MigrationContext(config=cfg, driver=driver)
                reconcile(ctx)
                tables = {t.get("table_name") for t in driver.data_dictionary.get_tables(driver)}
                assert {"reconcile_events", "reconcile_sessions"}.issubset(tables)

                downgrade(ctx)
                remaining = {t.get("table_name") for t in driver.data_dictionary.get_tables(driver)}
                assert "reconcile_events" not in remaining
                assert "reconcile_sessions" not in remaining
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(extension_config=ext_cfg)
        try:
            async with acfg.provide_session() as driver:
                ctx = MigrationContext(config=acfg, driver=driver)
                res = reconcile(ctx)
                if res is not None:
                    await res
                tables = {t.get("table_name") for t in await driver.data_dictionary.get_tables(driver)}
                assert {"reconcile_events", "reconcile_sessions"}.issubset(tables)

                down_res = downgrade(ctx)
                if down_res is not None:
                    await down_res
                remaining = {t.get("table_name") for t in await driver.data_dictionary.get_tables(driver)}
                assert "reconcile_events" not in remaining
                assert "reconcile_sessions" not in remaining
        finally:
            await acfg.close()


def test_datafusion_package_lazy_exports_and_unknown_attr() -> None:
    """Verify PEP 562 lazy exports on `adapters.datafusion` and `AttributeError` on unknown names."""
    exported = dir(datafusion_pkg)
    for name in datafusion_pkg.__all__:
        assert name in exported
        assert getattr(datafusion_pkg, name) is not None

    with pytest.raises(AttributeError):
        datafusion_pkg.__getattr__("NonExistentDataFusionSymbol")


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_reconcile_drop_and_recreate_lifecycle_live(mode: str) -> None:
    """Verify `reconcile_schema()` runs without `commit()` errors on Events and Litestar stores."""
    ext_cfg: dict[str, Any] = {
        "events": {"queue_table": "lc_events"},
        "litestar": {"session_table": "lc_litestar"},
    }
    if mode == "sync":
        cfg = DataFusionSyncConfig(extension_config=ext_cfg)
        try:
            assert cfg.driver_features.get("autocommit") is True

            event_store = DataFusionEventQueueStore(cfg)
            with cfg.provide_session() as driver:
                event_store.reconcile_schema_sync(driver)

            litestar_store = DataFusionLitestarStore(cfg)
            await litestar_store.reconcile_schema()
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(extension_config=ext_cfg)
        try:
            assert acfg.driver_features.get("autocommit") is True

            event_store = DataFusionEventQueueStore(acfg)
            async with acfg.provide_session() as driver:
                await event_store.reconcile_schema_async(driver)

            litestar_store = DataFusionLitestarStore(acfg)
            await litestar_store.reconcile_schema()
        finally:
            await acfg.close()
