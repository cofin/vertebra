"""Unit tests for Apache DataFusion SQLSpec events, Litestar, reconciler, ADK stores, and lazy exports."""

from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from sqlspec.migrations.context import MigrationContext

import vertebra.extensions.sqlspec.adapters.datafusion as datafusion_pkg
from vertebra.extensions.sqlspec.adapters.datafusion.adk import (
    DataFusionADKConfig,
    DataFusionAsyncADKArtifactStore,
    DataFusionAsyncADKMemoryStore,
    DataFusionAsyncADKStore,
    DataFusionSyncADKArtifactStore,
    DataFusionSyncADKMemoryStore,
    DataFusionSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.datafusion.config import (
    DataFusionAsyncConfig,
    DataFusionSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.datafusion.events import DataFusionEventQueueStore
from vertebra.extensions.sqlspec.adapters.datafusion.litestar import DataFusionLitestarStore
from vertebra.extensions.sqlspec.adapters.datafusion.reconcile import down, downgrade, reconcile
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import import_optional

_REQUIRES_DATAFUSION = pytest.mark.skipif(
    import_optional("datafusion") is None,
    reason="optional 'datafusion' package not installed",
)


def _make_memory_entry(
    entry_id: str,
    *,
    session_id: str = "sess-1",
    app_name: str = "app-a",
    user_id: str = "user-1",
    scope: str = "user",
    event_id: str = "evt-1",
    content_text: str = "hello world",
    timestamp: datetime | None = None,
    inserted_at: datetime | None = None,
    embedding: list[float] | None = None,
) -> Any:
    now = timestamp or datetime.now(UTC)
    return {
        "id": entry_id,
        "session_id": session_id,
        "app_name": app_name,
        "user_id": user_id,
        "scope": scope,
        "event_id": event_id,
        "author": "agent",
        "timestamp": now,
        "content_json": {"text": content_text},
        "content_text": content_text,
        "metadata_json": {"source": "unit"},
        "inserted_at": inserted_at or now,
        "embedding": embedding,
    }


def _make_event(
    event_id: str,
    *,
    app_name: str = "app-a",
    user_id: str = "user-1",
    session_id: str = "sess-1",
    invocation_id: str = "inv-1",
    timestamp: datetime | None = None,
    event_data: dict[str, Any] | None = None,
) -> Any:
    return {
        "id": event_id,
        "app_name": app_name,
        "user_id": user_id,
        "session_id": session_id,
        "invocation_id": invocation_id,
        "timestamp": timestamp or datetime.now(UTC),
        "event_data": event_data or {"author": "user", "text": event_id},
    }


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
    """Verify DataFusion Litestar and ADK stores build index-free DDL and drops without live `datafusion`."""
    cfg = DataFusionSyncConfig(
        extension_config={
            "litestar": {"session_table": "df_sessions"},
            "adk": {
                "session_table": "adk_sessions",
                "events_table": "adk_events",
                "memory_table": "df_memory",
                "artifact_table": "df_artifacts",
                "enable_memory": True,
            },
        }
    )
    try:
        litestar_store = DataFusionLitestarStore(cfg)
        assert litestar_store.adapter_name == "vertebra_datafusion"
        assert litestar_store.get_companion_indexes() == []
        assert "CREATE INDEX" not in litestar_store._table_ddl()
        assert litestar_store.get_schema_targets()[0].table_name == "df_sessions"
        assert [d.statement for d in litestar_store.downgrade_drops()] == ['DROP TABLE IF EXISTS "df_sessions"']

        session_store = DataFusionSyncADKStore(cfg)
        assert session_store._commit_after_write is False
        assert "CREATE INDEX" not in session_store._build_sessions_ddl()
        assert "FOREIGN KEY" not in session_store._build_events_ddl()
        assert len(session_store._schema_targets()) == 5

        memory_store = DataFusionSyncADKMemoryStore(cfg)
        assert memory_store._commit_after_write is False
        assert "CREATE INDEX" not in memory_store._build_memory_table_ddl()

        artifact_store = DataFusionSyncADKArtifactStore(cfg)
        assert artifact_store._commit_after_write is False
        assert artifact_store._transactional_artifact_delete is False
        assert "CREATE INDEX" not in artifact_store._build_artifact_table_ddl()
        assert [d.statement for d in artifact_store.downgrade_drops()] == ['DROP TABLE IF EXISTS "df_artifacts"']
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


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_adk_session_store_live(mode: str) -> None:
    """Verify sync and async DataFusion ADK session/event stores on live `DataFusionEngine`."""
    adk_cfg: DataFusionADKConfig = {
        "session_table": "adk_sessions",
        "events_table": "adk_events",
        "memory_retention_days": 30,
    }
    t0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 1, 10, 5, 0, tzinfo=UTC)

    if mode == "sync":
        cfg = DataFusionSyncConfig(extension_config={"adk": dict(adk_cfg)})
        try:
            store = DataFusionSyncADKStore(cfg)
            assert store._commit_after_write is False
            assert "CREATE INDEX" not in store._build_sessions_ddl()
            assert "FOREIGN KEY" not in store._build_events_ddl()
            assert len(store._schema_targets()) == 5

            assert store.get_session("app-a", "user-1", "s1") is None
            assert store.list_sessions("app-a", "user-1") == []
            assert store.get_events("app-a", "user-1", "s1") == []
            assert store.get_metadata("version") is None

            store.create_tables()
            created = store.create_session(
                "s1",
                "app-a",
                "user-1",
                {"step": 1},
                app_state_delta={"app_flag": True},
                user_state_delta={"theme": "dark"},
            )
            assert created["id"] == "s1"
            assert created["state"]["step"] == 1
            assert created["state"]["app_flag"] is True
            assert created["state"]["theme"] == "dark"

            fetched = store.get_session("app-a", "user-1", "s1", renew_for=60)
            assert fetched is not None
            assert fetched["state"] == {"step": 1}

            store.update_session_state("app-a", "user-1", "s1", {"step": 2})
            updated = store.get_session("app-a", "user-1", "s1")
            assert updated is not None and updated["state"] == {"step": 2}

            listed = store.list_sessions("app-a", "user-1")
            assert [s["id"] for s in listed] == ["s1"]

            store.append_event(_make_event("e1", session_id="s1", timestamp=t0))
            with pytest.raises(ValueError, match="not found"):
                store.append_event(_make_event("e-bad", session_id="missing"))

            after_append = store.append_event_and_update_state(
                _make_event("e2", session_id="s1", timestamp=t1),
                "app-a",
                "user-1",
                "s1",
                {"step": 3},
                app_state_delta={"app_v": 2},
                user_state_delta={"user_v": 2},
            )
            assert after_append["state"]["step"] == 3
            assert store.get_app_state("app-a") == {"app_flag": True, "app_v": 2}
            assert store.get_user_state("app-a", "user-1") == {"theme": "dark", "user_v": 2}

            events = store.get_events("app-a", "user-1", "s1")
            assert [e["id"] for e in events] == ["e1", "e2"]
            limited = store.get_events("app-a", "user-1", "s1", limit=1)
            assert [e["id"] for e in limited] == ["e2"]
            after_ts = store.get_events("app-a", "user-1", "s1", after_timestamp=t0)
            assert [e["id"] for e in after_ts] == ["e2"]

            store.set_metadata("schema_ver", "1")
            store.set_metadata("schema_ver", "2")
            assert store.get_metadata("schema_ver") == "2"

            store.delete_session("app-a", "user-1", "s1")
            assert store.get_session("app-a", "user-1", "s1") is None
            assert store.get_events("app-a", "user-1", "s1") == []
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(extension_config={"adk": dict(adk_cfg)})
        try:
            astore = DataFusionAsyncADKStore(acfg)
            assert astore._commit_after_write is False
            assert await astore.get_session("app-a", "user-1", "s1") is None
            assert await astore.list_sessions("app-a", "user-1") == []

            await astore.create_tables()
            created = await astore.create_session("s1", "app-a", "user-1", {"step": 1})
            assert created["id"] == "s1"

            await astore.append_event(_make_event("e1", session_id="s1", timestamp=t0))
            updated = await astore.append_event_and_update_state(
                _make_event("e2", session_id="s1", timestamp=t1),
                "app-a",
                "user-1",
                "s1",
                {"step": 2},
                app_state_delta={"k": "v"},
            )
            assert updated["state"]["step"] == 2
            assert await astore.get_app_state("app-a") == {"k": "v"}

            events = await astore.get_events("app-a", "user-1", "s1")
            assert [e["id"] for e in events] == ["e1", "e2"]

            await astore.set_metadata("m", "v1")
            await astore.set_metadata("m", "v2")
            assert await astore.get_metadata("m") == "v2"

            await astore.delete_session("app-a", "user-1", "s1")
            assert await astore.get_session("app-a", "user-1", "s1") is None
        finally:
            await acfg.close()


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_adk_memory_store_live(mode: str) -> None:
    """Verify sync and async DataFusion ADK memory insert, search, embedding rerank, retention, and disabled guard."""
    now = datetime.now(UTC)
    old_ts = now - timedelta(days=45)
    entries = [
        _make_memory_entry(
            "m1",
            event_id="ev1",
            content_text="Apache DataFusion Arrow execution engine",
            timestamp=now,
            inserted_at=now,
            embedding=[1.0, 0.0],
        ),
        _make_memory_entry(
            "m2",
            event_id="ev2",
            content_text="Legacy archive note",
            timestamp=old_ts,
            inserted_at=old_ts,
            embedding=[0.0, 1.0],
        ),
    ]

    if mode == "sync":
        disabled_cfg = DataFusionSyncConfig(extension_config={"adk": {"enable_memory": False}})
        try:
            disabled_store = DataFusionSyncADKMemoryStore(disabled_cfg)
            with pytest.raises(RuntimeError, match="disabled"):
                disabled_store.insert_memory_entries(entries)
        finally:
            disabled_cfg.close()

        cfg = DataFusionSyncConfig(extension_config={"adk": {"enable_memory": True, "memory_table": "df_memory"}})
        try:
            store = DataFusionSyncADKMemoryStore(cfg)
            assert store._commit_after_write is False
            assert "CREATE INDEX" not in store._build_memory_table_ddl()
            assert store.search_entries("arrow", "app-a", "user-1") == []

            store.create_tables()
            assert store.insert_memory_entries(entries) == 2
            assert store.insert_memory_entries(entries) == 0

            text_hits = store.search_entries("arrow", "app-a", "user-1")
            assert [h["id"] for h in text_hits] == ["m1"]

            vec_hits = store.search_entries("", "app-a", "user-1", limit=1, embedding=[0.0, 1.0])
            assert [h["id"] for h in vec_hits] == ["m2"]

            pruned = store.delete_entries_older_than(30, app_name="app-a")
            assert pruned == 1
            deleted = store.delete_entries_by_session("sess-1", "app-a", "user-1")
            assert deleted == 1
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(extension_config={"adk": {"enable_memory": True, "memory_table": "df_memory"}})
        try:
            astore = DataFusionAsyncADKMemoryStore(acfg)
            assert astore._commit_after_write is False
            assert await astore.search_entries("arrow", "app-a", "user-1") == []

            await astore.create_tables()
            assert await astore.insert_memory_entries(entries) == 2

            text_hits = await astore.search_entries("datafusion", "app-a", "user-1")
            assert [h["id"] for h in text_hits] == ["m1"]

            vec_hits = await astore.search_entries("", "app-a", "user-1", limit=1, embedding=[1.0, 0.0])
            assert [h["id"] for h in vec_hits] == ["m1"]

            assert await astore.delete_entries_older_than(30) == 1
            assert await astore.delete_entries_by_session("sess-1", "app-a", "user-1") == 1
        finally:
            await acfg.close()


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_adk_artifact_store_live(mode: str) -> None:
    """Verify sync and async DataFusion ADK artifact store CRUD, versioning, references, and drops."""
    t_old = datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC)
    t_new = datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC)
    art_v0 = cast(
        "Any",
        {
            "app_name": "app-a",
            "user_id": "user-1",
            "session_id": "sess-1",
            "filename": "report.parquet",
            "version": 0,
            "mime_type": "application/octet-stream",
            "canonical_uri": "s3://bucket/report-v0.parquet",
            "custom_metadata": {"rows": 10},
            "created_at": t_old,
        },
    )
    ref_v1 = ArtifactReference(
        uri="s3://bucket/report-v1.parquet",
        version=1,
        content_type="application/octet-stream",
        size=1024,
        updated=t_new,
        signed_url="https://example.invalid/signed",
    )

    if mode == "sync":
        cfg = DataFusionSyncConfig(extension_config={"adk": {"artifact_table": "df_artifacts"}})
        try:
            store = DataFusionSyncADKArtifactStore(cfg)
            assert store._commit_after_write is False
            assert store._transactional_artifact_delete is False
            assert "CREATE INDEX" not in store._build_artifact_table_ddl()
            assert [d.statement for d in store.downgrade_drops()] == ['DROP TABLE IF EXISTS "df_artifacts"']

            assert store.get_artifact("app-a", "user-1", "report.parquet", session_id="sess-1") is None
            assert store.get_next_version("app-a", "user-1", "report.parquet", session_id="sess-1") == 0

            store.create_table()
            store.insert_artifact(art_v0)
            assert store.get_next_version("app-a", "user-1", "report.parquet", session_id="sess-1") == 1

            store.insert_artifact_reference(
                "app-a",
                "user-1",
                "report.parquet",
                ref_v1,
                session_id="sess-1",
                custom_metadata={"rows": 20},
            )
            assert store.get_next_version("app-a", "user-1", "report.parquet", session_id="sess-1") == 2

            latest = store.get_artifact("app-a", "user-1", "report.parquet", session_id="sess-1")
            assert latest is not None and latest["version"] == 1
            v0 = store.get_artifact("app-a", "user-1", "report.parquet", session_id="sess-1", version=0)
            assert v0 is not None and v0["custom_metadata"] == {"rows": 10}

            loaded_ref = store.get_artifact_reference("app-a", "user-1", "report.parquet", session_id="sess-1")
            assert loaded_ref is not None and loaded_ref.uri == "s3://bucket/report-v1.parquet"
            assert loaded_ref.size == 1024

            assert store.list_artifact_keys("app-a", "user-1", session_id="sess-1") == ["report.parquet"]
            assert [
                v["version"] for v in store.list_artifact_versions("app-a", "user-1", "report.parquet", "sess-1")
            ] == [
                0,
                1,
            ]

            pruned = store.delete_artifacts_older_than(datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC), app_name="app-a")
            assert [p["version"] for p in pruned] == [0]

            removed = store.delete_artifact("app-a", "user-1", "report.parquet", session_id="sess-1")
            assert [r["version"] for r in removed] == [1]
            assert store.get_artifact("app-a", "user-1", "report.parquet", session_id="sess-1") is None
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(extension_config={"adk": {"artifact_table": "df_artifacts"}})
        try:
            astore = DataFusionAsyncADKArtifactStore(acfg)
            assert astore._commit_after_write is False
            assert await astore.get_next_version("app-a", "user-1", "report.parquet", session_id="sess-1") == 0

            await astore.create_table()
            await astore.insert_artifact(art_v0)
            await astore.insert_artifact_reference(
                "app-a",
                "user-1",
                "report.parquet",
                ref_v1,
                session_id="sess-1",
                custom_metadata={"rows": 20},
            )
            assert await astore.get_next_version("app-a", "user-1", "report.parquet", session_id="sess-1") == 2
            latest = await astore.get_artifact("app-a", "user-1", "report.parquet", session_id="sess-1")
            assert latest is not None and latest["version"] == 1
            assert await astore.list_artifact_keys("app-a", "user-1", session_id="sess-1") == ["report.parquet"]

            removed = await astore.delete_artifact("app-a", "user-1", "report.parquet", session_id="sess-1")
            assert [r["version"] for r in removed] == [0, 1]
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
    """Verify `reconcile_schema()`, `drop_tables()`, and `recreate_tables()` run without `commit()` errors."""
    ext_cfg: dict[str, Any] = {
        "events": {"queue_table": "lc_events"},
        "litestar": {"session_table": "lc_litestar"},
        "adk": {
            "session_table": "lc_adk_sessions",
            "events_table": "lc_adk_events",
            "memory_table": "lc_adk_memory",
            "artifact_table": "lc_adk_artifacts",
            "enable_memory": True,
        },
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

            session_store = DataFusionSyncADKStore(cfg)
            session_store.reconcile_schema()
            session_store.create_session("s1", "app-a", "user-1", {"k": 1})
            assert session_store.get_session("app-a", "user-1", "s1") is not None
            session_store.recreate_tables()
            assert session_store.get_session("app-a", "user-1", "s1") is None
            session_store.drop_tables()
            assert session_store.get_session("app-a", "user-1", "s1") is None

            memory_store = DataFusionSyncADKMemoryStore(cfg)
            memory_store.reconcile_schema()
            assert memory_store.insert_memory_entries([_make_memory_entry("m1", event_id="ev1")]) == 1
            memory_store.drop_tables()
            assert memory_store.search_entries("hello", "app-a", "user-1") == []

            artifact_store = DataFusionSyncADKArtifactStore(cfg)
            artifact_store.create_table()
            with cfg.provide_session() as driver:
                for drop in artifact_store.downgrade_drops():
                    driver.execute(drop.statement)
            assert artifact_store.get_artifact("app-a", "user-1", "f.txt") is None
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

            asession_store = DataFusionAsyncADKStore(acfg)
            await asession_store.reconcile_schema()
            await asession_store.create_session("s1", "app-a", "user-1", {"k": 1})
            assert await asession_store.get_session("app-a", "user-1", "s1") is not None
            await asession_store.recreate_tables()
            assert await asession_store.get_session("app-a", "user-1", "s1") is None
            await asession_store.drop_tables()
            assert await asession_store.get_session("app-a", "user-1", "s1") is None

            amemory_store = DataFusionAsyncADKMemoryStore(acfg)
            await amemory_store.reconcile_schema()
            assert await amemory_store.insert_memory_entries([_make_memory_entry("m1", event_id="ev1")]) == 1
            await amemory_store.drop_tables()
            assert await amemory_store.search_entries("hello", "app-a", "user-1") == []

            aartifact_store = DataFusionAsyncADKArtifactStore(acfg)
            await aartifact_store.create_table()
            async with acfg.provide_session() as driver:
                for drop in aartifact_store.downgrade_drops():
                    await driver.execute(drop.statement)
            assert await aartifact_store.get_artifact("app-a", "user-1", "f.txt") is None
        finally:
            await acfg.close()


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_adk_artifact_store_upserts_without_duplicates_live(mode: str) -> None:
    """Verify inserting the same artifact key+version twice replaces the existing row without duplicates."""
    t0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 1, 11, 0, 0, tzinfo=UTC)
    art_first = cast(
        "Any",
        {
            "app_name": "app-a",
            "user_id": "user-1",
            "session_id": "sess-1",
            "filename": "report.parquet",
            "version": 0,
            "mime_type": "application/octet-stream",
            "canonical_uri": "s3://bucket/report-v0-old.parquet",
            "custom_metadata": {"rev": 1},
            "created_at": t0,
        },
    )
    art_second = cast(
        "Any",
        {
            "app_name": "app-a",
            "user_id": "user-1",
            "session_id": "sess-1",
            "filename": "report.parquet",
            "version": 0,
            "mime_type": "application/vnd.apache.parquet",
            "canonical_uri": "s3://bucket/report-v0-new.parquet",
            "custom_metadata": {"rev": 2},
            "created_at": t1,
        },
    )
    ref_first = ArtifactReference(
        uri="s3://bucket/report-v1-old.parquet",
        version=1,
        content_type="application/octet-stream",
        size=100,
        updated=t0,
    )
    ref_second = ArtifactReference(
        uri="s3://bucket/report-v1-new.parquet",
        version=1,
        content_type="application/vnd.apache.parquet",
        size=250,
        updated=t1,
    )

    if mode == "sync":
        cfg = DataFusionSyncConfig(extension_config={"adk": {"artifact_table": "df_upsert_artifacts"}})
        try:
            store = DataFusionSyncADKArtifactStore(cfg)
            store.create_table()
            store.insert_artifact(art_first)
            store.insert_artifact(art_second)
            v0 = store.get_artifact("app-a", "user-1", "report.parquet", session_id="sess-1", version=0)
            assert v0 is not None
            assert v0["canonical_uri"] == "s3://bucket/report-v0-new.parquet"
            assert v0["custom_metadata"] == {"rev": 2}

            store.insert_artifact_reference("app-a", "user-1", "report.parquet", ref_first, session_id="sess-1")
            store.insert_artifact_reference("app-a", "user-1", "report.parquet", ref_second, session_id="sess-1")
            v1_ref = store.get_artifact_reference("app-a", "user-1", "report.parquet", session_id="sess-1", version=1)
            assert v1_ref is not None
            assert v1_ref.uri == "s3://bucket/report-v1-new.parquet"
            assert v1_ref.size == 250

            versions = store.list_artifact_versions("app-a", "user-1", "report.parquet", "sess-1")
            assert [v["version"] for v in versions] == [0, 1]
            assert [v["canonical_uri"] for v in versions] == [
                "s3://bucket/report-v0-new.parquet",
                "s3://bucket/report-v1-new.parquet",
            ]
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(extension_config={"adk": {"artifact_table": "df_upsert_artifacts"}})
        try:
            astore = DataFusionAsyncADKArtifactStore(acfg)
            await astore.create_table()
            await astore.insert_artifact(art_first)
            await astore.insert_artifact(art_second)
            v0 = await astore.get_artifact("app-a", "user-1", "report.parquet", session_id="sess-1", version=0)
            assert v0 is not None
            assert v0["canonical_uri"] == "s3://bucket/report-v0-new.parquet"

            await astore.insert_artifact_reference("app-a", "user-1", "report.parquet", ref_first, session_id="sess-1")
            await astore.insert_artifact_reference("app-a", "user-1", "report.parquet", ref_second, session_id="sess-1")
            v1_ref = await astore.get_artifact_reference(
                "app-a", "user-1", "report.parquet", session_id="sess-1", version=1
            )
            assert v1_ref is not None
            assert v1_ref.uri == "s3://bucket/report-v1-new.parquet"
            assert v1_ref.size == 250

            versions = await astore.list_artifact_versions("app-a", "user-1", "report.parquet", "sess-1")
            assert [v["version"] for v in versions] == [0, 1]
        finally:
            await acfg.close()


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_adk_delete_idle_sessions_scopes_composite_key_and_optional_invocation_id(mode: str) -> None:
    """Verify `delete_idle_sessions` preserves other apps' events for shared `session_id` and accepts omitted `invocation_id`."""
    t_old = datetime(2020, 1, 1, 0, 0, 0, tzinfo=UTC)
    cutoff = datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC)
    event_no_inv: Any = {
        "id": "e-app-b",
        "app_name": "app-b",
        "user_id": "user-1",
        "session_id": "shared-sess",
        "timestamp": datetime.now(UTC),
        "event_data": {"text": "keep me"},
    }

    if mode == "sync":
        cfg = DataFusionSyncConfig(
            extension_config={"adk": {"session_table": "idle_sessions", "events_table": "idle_events"}}
        )
        try:
            store = DataFusionSyncADKStore(cfg)
            store.create_tables()
            store.create_session("shared-sess", "app-a", "user-1", {"v": "old"})
            store.create_session("shared-sess", "app-b", "user-1", {"v": "active"})
            store.append_event(_make_event("e-app-a", app_name="app-a", user_id="user-1", session_id="shared-sess"))
            store.append_event(event_no_inv)

            with cfg.provide_session() as driver:
                driver.execute(
                    'UPDATE "idle_sessions" SET update_time = CAST($1 AS TIMESTAMP) WHERE app_name = $2',
                    t_old.isoformat(),
                    "app-a",
                )

            deleted = store.delete_idle_sessions(cutoff, app_name="app-a")
            assert deleted == 1
            assert store.get_session("app-a", "user-1", "shared-sess") is None
            assert store.get_events("app-a", "user-1", "shared-sess") == []

            kept_session = store.get_session("app-b", "user-1", "shared-sess")
            assert kept_session is not None and kept_session["state"] == {"v": "active"}
            kept_events = store.get_events("app-b", "user-1", "shared-sess")
            assert [e["id"] for e in kept_events] == ["e-app-b"]
            assert kept_events[0]["invocation_id"] is None
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(
            extension_config={"adk": {"session_table": "idle_sessions", "events_table": "idle_events"}}
        )
        try:
            astore = DataFusionAsyncADKStore(acfg)
            await astore.create_tables()
            await astore.create_session("shared-sess", "app-a", "user-1", {"v": "old"})
            await astore.create_session("shared-sess", "app-b", "user-1", {"v": "active"})
            await astore.append_event(
                _make_event("e-app-a", app_name="app-a", user_id="user-1", session_id="shared-sess")
            )
            await astore.append_event(event_no_inv)

            async with acfg.provide_session() as driver:
                await driver.execute(
                    'UPDATE "idle_sessions" SET update_time = CAST($1 AS TIMESTAMP) WHERE app_name = $2',
                    t_old.isoformat(),
                    "app-a",
                )

            deleted = await astore.delete_idle_sessions(cutoff, app_name="app-a")
            assert deleted == 1
            assert await astore.get_session("app-a", "user-1", "shared-sess") is None
            assert await astore.get_events("app-a", "user-1", "shared-sess") == []

            kept_session = await astore.get_session("app-b", "user-1", "shared-sess")
            assert kept_session is not None and kept_session["state"] == {"v": "active"}
            kept_events = await astore.get_events("app-b", "user-1", "shared-sess")
            assert [e["id"] for e in kept_events] == ["e-app-b"]
            assert kept_events[0]["invocation_id"] is None
        finally:
            await acfg.close()


@_REQUIRES_DATAFUSION
@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_datafusion_adk_memory_search_treats_like_wildcards_literally_live(mode: str) -> None:
    """Verify `DataFusion*ADKMemoryStore.search_entries` treats `%` and `_` as literal characters."""
    entries = [
        _make_memory_entry("m-pct", event_id="ev-pct", content_text="100% done"),
        _make_memory_entry("m-num", event_id="ev-num", content_text="1000 done"),
        _make_memory_entry("m-under", event_id="ev-under", content_text="a_b metric"),
        _make_memory_entry("m-char", event_id="ev-char", content_text="axb metric"),
    ]
    if mode == "sync":
        cfg = DataFusionSyncConfig(extension_config={"adk": {"enable_memory": True, "memory_table": "wc_memory"}})
        try:
            store = DataFusionSyncADKMemoryStore(cfg)
            store.create_tables()
            assert store.insert_memory_entries(entries) == 4

            pct_hits = store.search_entries("100%", "app-a", "user-1")
            assert [h["id"] for h in pct_hits] == ["m-pct"]

            under_hits = store.search_entries("a_b", "app-a", "user-1")
            assert [h["id"] for h in under_hits] == ["m-under"]
        finally:
            cfg.close()
    else:
        acfg = DataFusionAsyncConfig(extension_config={"adk": {"enable_memory": True, "memory_table": "wc_memory"}})
        try:
            astore = DataFusionAsyncADKMemoryStore(acfg)
            await astore.create_tables()
            assert await astore.insert_memory_entries(entries) == 4

            pct_hits = await astore.search_entries("100%", "app-a", "user-1")
            assert [h["id"] for h in pct_hits] == ["m-pct"]

            under_hits = await astore.search_entries("a_b", "app-a", "user-1")
            assert [h["id"] for h in under_hits] == ["m-under"]
        finally:
            await acfg.close()
