"""Unit tests for Vertebra SQLSpec BigQuery ADK, event, reconcile, and migration stores."""

from __future__ import annotations

import asyncio
import base64
import subprocess
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlspec.config import ADKConfig
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import SyncMigrationRunner

from tests.unit.extensions.sqlspec.adapters._doubles import (
    InMemoryBigQueryEngine,
    SimulatedAsyncCoreDriver,
    SimulatedSyncCoreDriver,
)
from vertebra.db import NotFoundError
from vertebra.extensions.sqlspec import ObjectStoreBackend
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryADKConfig,
    BigQueryAsyncADKArtifactStore,
    BigQueryAsyncADKMemoryStore,
    BigQueryAsyncADKStore,
    BigQueryAsyncConfig,
    BigQueryAsyncDriver,
    BigQueryEventQueueStore,
    BigQueryLitestarStore,
    BigQuerySyncADKArtifactStore,
    BigQuerySyncADKMemoryStore,
    BigQuerySyncADKStore,
    BigQuerySyncConfig,
    BigQuerySyncDriver,
)
from vertebra.extensions.sqlspec.adapters.bigquery import reconcile as bigquery_reconcile
from vertebra.extensions.sqlspec.adapters.bigquery.adk._common import encode_json_text
from vertebra.storage import SigningConfig, SyncObjectStore
from vertebra.utils.serializers import decode_json


def test_bigquery_adk_json_parameter_preserves_text_and_accepts_custom_bytes() -> None:
    """PARSE_JSON receives JSON text for nested values and custom binary serializers."""
    value = {"labels": ["α", "β"], "count": 2}
    encoded = encode_json_text(value)
    assert decode_json(encoded) == value
    assert encode_json_text(encoded) == encoded
    assert encode_json_text(value, serializer=lambda _: b'{"custom":true}') == '{"custom":true}'


def test_bigquery_sync_adk_memory_artifact_litestar_and_event_stores() -> None:
    """Verify synchronous ADK, Memory, Artifact, Litestar KV, and EventQueue stores on BigQuery."""
    engine = InMemoryBigQueryEngine()
    core_sync = SimulatedSyncCoreDriver(engine)
    store = SyncObjectStore(
        "memory://",
        signing=SigningConfig(
            provider="hmac",
            hmac_secret=base64.b64encode(b"secret-signing-key").decode("ascii"),
            endpoint="https://artifacts.example.com",
        ),
    )
    backend = ObjectStoreBackend("memory://artifacts", store=store)
    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        storage_backend=backend,
        connection_instance=core_sync,
        extension_config={
            "adk": {
                "session_table": "vertebra_adk_sessions",
                "events_table": "vertebra_adk_events",
                "memory_table": "vertebra_adk_memories",
                "artifact_table": "vertebra_adk_artifacts",
            },
            "litestar": {"session_table": "vertebra_kv_store"},
            "events": {"queue_table": "vertebra_event_queue"},
        },
    )

    adk_store = BigQuerySyncADKStore(cfg)
    adk_store.create_tables()
    assert any("CLUSTER BY app_name, user_id, id" in ddl for ddl in engine.ddl_statements)
    assert any("CLUSTER BY app_name, user_id, session_id" in ddl for ddl in engine.ddl_statements)

    sess = adk_store.create_session("s-1", "agent-app", "u-1", state={"step": 1})
    assert sess["id"] == "s-1"
    assert sess["state"] == {"step": 1}

    fetched_sess = adk_store.get_session("agent-app", "u-1", "s-1")
    assert fetched_sess is not None
    assert fetched_sess["state"] == {"step": 1}

    adk_store.update_session_state("agent-app", "u-1", "s-1", {"step": 2, "ready": True})
    updated_sess = adk_store.get_session("agent-app", "u-1", "s-1")
    assert updated_sess is not None
    assert updated_sess["state"] == {"step": 2, "ready": True}

    assert len(adk_store.list_sessions("agent-app", user_id="u-1")) == 1
    adk_store.append_event(
        {
            "id": "ev-1",
            "app_name": "agent-app",
            "user_id": "u-1",
            "session_id": "s-1",
            "invocation_id": "inv-1",
            "timestamp": datetime.now(UTC),
            "event_data": {"author": "user", "content": {"text": "hi"}, "actions": {"tool": "none"}},
        }
    )
    events = adk_store.get_events("agent-app", "u-1", "s-1")
    assert len(events) == 1
    assert events[0]["event_data"]["content"] == {"text": "hi"}
    adk_store.delete_session("agent-app", "u-1", "s-1")
    assert adk_store.get_session("agent-app", "u-1", "s-1") is None

    mem_store = BigQuerySyncADKMemoryStore(cfg)
    mem_store.create_tables()
    now = datetime.now(UTC)
    assert (
        mem_store.insert_memory_entries(
            [
                {
                    "id": "m-1",
                    "session_id": "s-1",
                    "app_name": "agent-app",
                    "user_id": "u-1",
                    "scope": "user",
                    "event_id": "ev-1",
                    "author": "user",
                    "timestamp": now,
                    "content_json": {"text": "Cloud Spanner supports multiplexed sessions"},
                    "content_text": "Cloud Spanner supports multiplexed sessions",
                    "metadata_json": {"topic": "spanner"},
                    "inserted_at": now,
                    "embedding": [1.0, 0.0, 0.0],
                },
                {
                    "id": "m-2",
                    "session_id": "s-1",
                    "app_name": "agent-app",
                    "user_id": "u-1",
                    "scope": "user",
                    "event_id": "ev-2",
                    "author": "user",
                    "timestamp": now,
                    "content_json": {"text": "BigQuery Storage Read API streams Arrow RecordBatches"},
                    "content_text": "BigQuery Storage Read API streams Arrow RecordBatches",
                    "metadata_json": {"topic": "bigquery"},
                    "inserted_at": now,
                    "embedding": [0.0, 1.0, 0.0],
                },
            ]
        )
        == 2
    )
    hits_vec = mem_store.search_entries("multiplexed", "agent-app", "u-1", limit=1, embedding=[0.95, 0.05, 0.0])
    assert len(hits_vec) == 1
    assert hits_vec[0]["id"] == "m-1"

    hits_kw = mem_store.search_entries("Arrow RecordBatches", "agent-app", "u-1", limit=1)
    assert len(hits_kw) == 1
    assert hits_kw[0]["id"] == "m-2"

    art_store = BigQuerySyncADKArtifactStore(cfg, storage_backend=backend)
    art_store.create_table()
    ref = art_store.save_artifact_object(
        "agent-app",
        "u-1",
        "report.pdf",
        b"%PDF-1.7-payload",
        session_id="s-1",
        mime_type="application/pdf",
    )
    assert ref.size == 16
    loaded_art = art_store.get_artifact("agent-app", "u-1", "report.pdf", session_id="s-1")
    assert loaded_art is not None
    assert loaded_art["canonical_uri"] == ref.uri
    assert len(art_store.list_artifact_keys("agent-app", "u-1", session_id="s-1")) == 1
    art_store.delete_artifact("agent-app", "u-1", "report.pdf", session_id="s-1")
    assert art_store.get_artifact("agent-app", "u-1", "report.pdf", session_id="s-1") is None

    kv_store = BigQueryLitestarStore(cfg)
    asyncio.run(kv_store.create_table())
    asyncio.run(kv_store.set("sess-k1", b"payload-1", expires_in=timedelta(seconds=300)))
    assert asyncio.run(kv_store.exists("sess-k1")) is True
    assert asyncio.run(kv_store.get("sess-k1")) == b"payload-1"
    ttl = asyncio.run(kv_store.expires_in("sess-k1"))
    assert ttl is not None and ttl > 0
    asyncio.run(kv_store.delete("sess-k1"))
    assert asyncio.run(kv_store.get("sess-k1")) is None

    eq_store = BigQueryEventQueueStore(cfg)
    eq_ddls = eq_store.create_statements()
    assert any("PARTITION BY DATE(available_at)" in ddl and "CLUSTER BY" in ddl for ddl in eq_ddls)
    assert eq_store.drop_statements() == ["DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_event_queue`"]


@pytest.mark.anyio
async def test_bigquery_async_config_driver_and_async_stores() -> None:
    """Verify BigQueryAsyncConfig, BigQueryAsyncDriver, and all async sub-extension stores."""
    engine = InMemoryBigQueryEngine()
    core_async = SimulatedAsyncCoreDriver(engine)
    store = SyncObjectStore(
        "memory://",
        signing=SigningConfig(
            provider="hmac",
            hmac_secret=base64.b64encode(b"secret-signing-key").decode("ascii"),
            endpoint="https://artifacts.example.com",
        ),
    )
    backend = ObjectStoreBackend("memory://async-artifacts", store=store)

    cfg = BigQueryAsyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        storage_backend=backend,
        connection_instance=core_async,
        extension_config={
            "adk": {
                "session_table": "vertebra_adk_sessions",
                "events_table": "vertebra_adk_events",
                "memory_table": "vertebra_adk_memories",
                "artifact_table": "vertebra_adk_artifacts",
            },
            "litestar": {"session_table": "vertebra_kv_store"},
            "events": {"queue_table": "vertebra_event_queue"},
        },
    )
    async with cfg.provide_session() as driver:
        assert isinstance(driver, BigQueryAsyncDriver)
        tables = await driver.data_dictionary.get_tables(driver)
        assert tables[0]["table_name"] == "metrics"

        adk = BigQueryAsyncADKStore(cfg)
        await adk.create_tables()
        await adk.create_session("as-1", "agent-app", "au-1", state={"ok": True})
        sess = await adk.get_session("agent-app", "au-1", "as-1")
        assert sess is not None and sess["state"] == {"ok": True}
        await adk.append_event(
            {
                "id": "aev-1",
                "app_name": "agent-app",
                "user_id": "au-1",
                "session_id": "as-1",
                "invocation_id": "ainv-1",
                "timestamp": datetime.now(UTC),
                "event_data": {"author": "assistant", "content": {"reply": "done"}},
            }
        )
        assert len(await adk.get_events("agent-app", "au-1", "as-1")) == 1
        await adk.delete_session("agent-app", "au-1", "as-1")

        mem = BigQueryAsyncADKMemoryStore(cfg)
        await mem.create_tables()
        now = datetime.now(UTC)
        await mem.insert_memory_entries(
            [
                {
                    "id": "am-1",
                    "session_id": "as-1",
                    "app_name": "agent-app",
                    "user_id": "au-1",
                    "scope": "user",
                    "event_id": "aev-1",
                    "author": "assistant",
                    "timestamp": now,
                    "content_json": {"text": "Async Spanner multiplexed read-write"},
                    "content_text": "Async Spanner multiplexed read-write",
                    "metadata_json": None,
                    "inserted_at": now,
                    "embedding": [0.5, 0.5],
                }
            ]
        )
        results = await mem.search_entries("multiplexed", "agent-app", "au-1")
        assert len(results) == 1

        art = BigQueryAsyncADKArtifactStore(cfg, storage_backend=backend)
        await art.create_table()
        ref = await art.save_artifact_object(
            "agent-app",
            "au-1",
            "chart.png",
            b"\x89PNG",
            session_id="as-1",
            mime_type="image/png",
        )
        got = await art.get_artifact("agent-app", "au-1", "chart.png", session_id="as-1")
        assert got is not None and got["canonical_uri"] == ref.uri
        await art.delete_artifact("agent-app", "au-1", "chart.png", session_id="as-1")

        kv = BigQueryLitestarStore(cfg)
        await kv.create_table()
        await kv.set("ak-1", "async-val", expires_in=timedelta(seconds=120))
        assert await kv.get("ak-1") == b"async-val"
        await kv.delete_all()
        assert await kv.exists("ak-1") is False

        eq = BigQueryEventQueueStore(cfg)
        assert any("PARTITION BY DATE(available_at)" in ddl for ddl in eq.create_statements())


@pytest.mark.anyio
async def test_bigquery_adk_memory_search_propagates_non_missing_table_errors() -> None:
    """BigQuery sync and async ADK memory search propagate query errors instead of silently scanning."""

    class _BrokenSearchSyncCore(SimulatedSyncCoreDriver):
        def select(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            *,
            schema_type: type[Any] | None = None,
        ) -> list[Any]:
            if "COSINE" in sql or "SEARCH(" in sql:
                raise RuntimeError("vector index corrupted")
            return super().select(sql, parameters, schema_type=schema_type)

    class _BrokenSearchAsyncCore(SimulatedAsyncCoreDriver):
        async def select(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            *,
            schema_type: type[Any] | None = None,
        ) -> list[Any]:
            if "COSINE" in sql or "SEARCH(" in sql:
                raise RuntimeError("vector index corrupted")
            return await super().select(sql, parameters, schema_type=schema_type)

    engine = InMemoryBigQueryEngine()
    sync_cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=_BrokenSearchSyncCore(engine),
        share_pool=False,
    )
    sync_mem = BigQuerySyncADKMemoryStore(sync_cfg)
    with pytest.raises(RuntimeError, match="vector index corrupted"):
        sync_mem.search_entries("alpha", "app", "u1", embedding=[0.1, 0.2])

    async_cfg = BigQueryAsyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=_BrokenSearchAsyncCore(engine),
        share_pool=False,
    )
    async_mem = BigQueryAsyncADKMemoryStore(async_cfg)
    with pytest.raises(RuntimeError, match="vector index corrupted"):
        await async_mem.search_entries("alpha", "app", "u1", embedding=[0.1, 0.2])


def test_bigquery_adk_config_and_missing_dependency() -> None:
    """Verify BigQuery ADK aligned config keys and MissingDependencyError without google-adk."""
    expected_keys = {
        "retention",
        "enable_memory",
        "memory_table",
        "artifact_table",
        "memory_use_fts",
        "memory_max_results",
        "memory_retention_days",
        "owner_id_column",
        "partition_by_day",
        "require_partition_filter",
    }
    config_keys = set(BigQueryADKConfig.__optional_keys__) | set(ADKConfig.__optional_keys__)
    assert expected_keys <= config_keys

    missing_script = (
        "import sys\n"
        "from vertebra.typing import MissingDependencyError\n"
        "sys.modules['google.adk'] = None\n"
        "try:\n"
        "    import vertebra.extensions.sqlspec.adapters.bigquery.adk\n"
        "except MissingDependencyError as exc:\n"
        "    assert exc.install_package == 'google-adk'\n"
        "else:\n"
        "    raise AssertionError('Expected MissingDependencyError when google.adk is absent')\n"
    )
    subprocess.run([sys.executable, "-c", missing_script], check=True)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_bigquery_adk_state_deltas_sql_ranking_partition_filter_and_owner_delete(
    is_async_mode: bool,
) -> None:
    """Verify state delta merging, GoogleSQL ranking, partition filters, and owner-scoped memory deletion."""
    engine = InMemoryBigQueryEngine()
    adk_ext: BigQueryADKConfig = {
        "session_table": "vertebra_adk_sessions",
        "events_table": "vertebra_adk_events",
        "memory_table": "vertebra_adk_memories",
        "artifact_table": "vertebra_adk_artifacts",
        "memory_use_fts": True,
        "memory_max_results": 5,
        "memory_retention_days": 30,
        "partition_by_day": True,
        "require_partition_filter": True,
        "retention": {"event_ttl_seconds": 172800},
    }
    cfg: BigQuerySyncConfig | BigQueryAsyncConfig
    if is_async_mode:
        cfg = BigQueryAsyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=SimulatedAsyncCoreDriver(engine),
            share_pool=False,
            extension_config={"adk": adk_ext},
        )
        adk_store: Any = BigQueryAsyncADKStore(cfg)
        mem_store: Any = BigQueryAsyncADKMemoryStore(cfg)
        await adk_store.create_tables()
        await mem_store.create_tables()
        created = await adk_store.create_session(
            "sess-delta",
            "agent-app",
            "user-a",
            state={"local": "v1"},
            app_state_delta={"app:theme": "dark"},
            user_state_delta={"user:lang": "en"},
        )
        assert created["state"] == {"local": "v1", "app:theme": "dark", "user:lang": "en"}
        updated = await adk_store.append_event_and_update_state(
            {
                "id": "ev-delta-1",
                "app_name": "agent-app",
                "user_id": "user-a",
                "session_id": "sess-delta",
                "invocation_id": "inv-delta-1",
                "timestamp": datetime.now(UTC),
                "event_data": {"author": "user"},
            },
            "agent-app",
            "user-a",
            "sess-delta",
            state={"local": "v2"},
            app_state_delta={"app:tier": "pro"},
            user_state_delta={"user:tz": "UTC"},
        )
        assert updated["state"] == {
            "local": "v2",
            "app:theme": "dark",
            "app:tier": "pro",
            "user:lang": "en",
            "user:tz": "UTC",
        }
        assert await adk_store.get_app_state("agent-app") == {"app:theme": "dark", "app:tier": "pro"}
        assert await adk_store.get_user_state("agent-app", "user-a") == {"user:lang": "en", "user:tz": "UTC"}
        renewed_async = await adk_store.get_session("agent-app", "user-a", "sess-delta", renew_for=60)
        assert renewed_async is not None
        assert renewed_async["state"] == {"local": "v2"}
        with pytest.raises(ValueError, match="event_record scope") as bq_async_scope_exc:
            await adk_store.append_event_and_update_state(
                {
                    "id": "ev-bad",
                    "app_name": "other-app",
                    "user_id": "user-a",
                    "session_id": "sess-delta",
                    "invocation_id": "inv-bad",
                    "timestamp": datetime.now(UTC),
                    "event_data": {},
                },
                "agent-app",
                "user-a",
                "sess-delta",
                state={},
            )
        assert str(bq_async_scope_exc.value) == (
            "event_record scope ('other-app', 'user-a', 'sess-delta') "
            "does not match ('agent-app', 'user-a', 'sess-delta')"
        )
        with pytest.raises(ValueError, match="not found during append_event_and_update_state") as bq_async_missing_exc:
            await adk_store.append_event_and_update_state(
                {
                    "id": "ev-miss",
                    "app_name": "agent-app",
                    "user_id": "user-a",
                    "session_id": "missing-sess",
                    "invocation_id": "inv-miss",
                    "timestamp": datetime.now(UTC),
                    "event_data": {},
                },
                "agent-app",
                "user-a",
                "missing-sess",
                state={},
            )
        assert str(bq_async_missing_exc.value) == "Session missing-sess not found during append_event_and_update_state."
    else:
        cfg = BigQuerySyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=SimulatedSyncCoreDriver(engine),
            share_pool=False,
            extension_config={"adk": adk_ext},
        )
        adk_store = BigQuerySyncADKStore(cfg)
        mem_store = BigQuerySyncADKMemoryStore(cfg)
        adk_store.create_tables()
        mem_store.create_tables()
        created = adk_store.create_session(
            "sess-delta",
            "agent-app",
            "user-a",
            state={"local": "v1"},
            app_state_delta={"app:theme": "dark"},
            user_state_delta={"user:lang": "en"},
        )
        assert created["state"] == {"local": "v1", "app:theme": "dark", "user:lang": "en"}
        updated = adk_store.append_event_and_update_state(
            {
                "id": "ev-delta-1",
                "app_name": "agent-app",
                "user_id": "user-a",
                "session_id": "sess-delta",
                "invocation_id": "inv-delta-1",
                "timestamp": datetime.now(UTC),
                "event_data": {"author": "user"},
            },
            "agent-app",
            "user-a",
            "sess-delta",
            state={"local": "v2"},
            app_state_delta={"app:tier": "pro"},
            user_state_delta={"user:tz": "UTC"},
        )
        assert updated["state"] == {
            "local": "v2",
            "app:theme": "dark",
            "app:tier": "pro",
            "user:lang": "en",
            "user:tz": "UTC",
        }
        assert adk_store.get_app_state("agent-app") == {"app:theme": "dark", "app:tier": "pro"}
        assert adk_store.get_user_state("agent-app", "user-a") == {"user:lang": "en", "user:tz": "UTC"}
        renewed_sync = adk_store.get_session("agent-app", "user-a", "sess-delta", renew_for=60)
        assert renewed_sync is not None
        assert renewed_sync["state"] == {"local": "v2"}
        with pytest.raises(ValueError, match="event_record scope") as bq_sync_scope_exc:
            adk_store.append_event_and_update_state(
                {
                    "id": "ev-bad",
                    "app_name": "other-app",
                    "user_id": "user-a",
                    "session_id": "sess-delta",
                    "invocation_id": "inv-bad",
                    "timestamp": datetime.now(UTC),
                    "event_data": {},
                },
                "agent-app",
                "user-a",
                "sess-delta",
                state={},
            )
        assert str(bq_sync_scope_exc.value) == (
            "event_record scope ('other-app', 'user-a', 'sess-delta') "
            "does not match ('agent-app', 'user-a', 'sess-delta')"
        )
        with pytest.raises(ValueError, match="not found during append_event_and_update_state") as bq_sync_missing_exc:
            adk_store.append_event_and_update_state(
                {
                    "id": "ev-miss",
                    "app_name": "agent-app",
                    "user_id": "user-a",
                    "session_id": "missing-sess",
                    "invocation_id": "inv-miss",
                    "timestamp": datetime.now(UTC),
                    "event_data": {},
                },
                "agent-app",
                "user-a",
                "missing-sess",
                state={},
            )
        assert str(bq_sync_missing_exc.value) == "Session missing-sess not found during append_event_and_update_state."

    t0 = datetime(2026, 11, 17, 1, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 17, 2, 0, tzinfo=UTC)
    entries: list[Any] = [
        {
            "id": "mem-1",
            "session_id": "sess-1",
            "app_name": "agent-app",
            "user_id": "user-a",
            "scope": "user",
            "event_id": "e1",
            "author": "user",
            "timestamp": t0,
            "content_json": {"text": "alpha memory older"},
            "content_text": "alpha memory older",
            "metadata_json": None,
            "inserted_at": t0,
            "embedding": [1.0, 0.0],
        },
        {
            "id": "mem-2",
            "session_id": "sess-1",
            "app_name": "agent-app",
            "user_id": "user-a",
            "scope": "user",
            "event_id": "e2",
            "author": "user",
            "timestamp": t1,
            "content_json": {"text": "alpha memory newer"},
            "content_text": "alpha memory newer",
            "metadata_json": None,
            "inserted_at": t1,
            "embedding": [0.0, 1.0],
        },
        {
            "id": "mem-other-user",
            "session_id": "sess-1",
            "app_name": "agent-app",
            "user_id": "user-b",
            "scope": "user",
            "event_id": "e3",
            "author": "user",
            "timestamp": t1,
            "content_json": {"text": "other user session"},
            "content_text": "other user session",
            "metadata_json": None,
            "inserted_at": t1,
            "embedding": [0.0, 1.0],
        },
    ]

    if is_async_mode:
        await mem_store.insert_memory_entries(entries)
        vec_hits = await mem_store.search_entries("alpha", "agent-app", "user-a", limit=2, embedding=[0.9, 0.1])
        fts_hits = await mem_store.search_entries("alpha", "agent-app", "user-a", limit=2)
    else:
        mem_store.insert_memory_entries(entries)
        vec_hits = mem_store.search_entries("alpha", "agent-app", "user-a", limit=2, embedding=[0.9, 0.1])
        fts_hits = mem_store.search_entries("alpha", "agent-app", "user-a", limit=2)

    assert [hit["id"] for hit in vec_hits] == ["mem-1", "mem-2"]
    assert [hit["id"] for hit in fts_hits] == ["mem-2", "mem-1"]

    like_cfg: Any
    like_ext = {**adk_ext, "memory_use_fts": False}
    if is_async_mode:
        like_cfg = BigQueryAsyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=SimulatedAsyncCoreDriver(engine),
            share_pool=False,
            extension_config={"adk": like_ext},
        )
        like_store: Any = BigQueryAsyncADKMemoryStore(like_cfg)
        like_hits = await like_store.search_entries("newer", "agent-app", "user-a", limit=2)
        deleted = await mem_store.delete_entries_by_session("sess-1", "agent-app", "user-a")
    else:
        like_cfg = BigQuerySyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=SimulatedSyncCoreDriver(engine),
            share_pool=False,
            extension_config={"adk": like_ext},
        )
        like_store = BigQuerySyncADKMemoryStore(like_cfg)
        like_hits = like_store.search_entries("newer", "agent-app", "user-a", limit=2)
        deleted = mem_store.delete_entries_by_session("sess-1", "agent-app", "user-a")

    assert [hit["id"] for hit in like_hits] == ["mem-2"]
    assert deleted == 2
    assert [m["id"] for m in engine.memories] == ["mem-other-user"]

    search_sqls = [
        sql for sql, _ in engine.executed_sql if "VERTEBRA_ADK_MEMORIES" in sql.upper() and "SELECT" in sql.upper()
    ]
    assert any(
        "VECTOR_SEARCH(" in sql and "ORDER BY distance ASC LIMIT @top_k" in sql and "timestamp IS NOT NULL" in sql
        for sql in search_sqls
    )
    assert any(
        "SEARCH(content_text, @query)" in sql
        and "ORDER BY timestamp DESC LIMIT @top_k" in sql
        and "timestamp IS NOT NULL" in sql
        for sql in search_sqls
    )
    assert any(
        "LOWER(content_text) LIKE LOWER(@pattern)" in sql
        and "ORDER BY timestamp DESC LIMIT @top_k" in sql
        and "timestamp IS NOT NULL" in sql
        for sql in search_sqls
    )
    assert any(
        "DELETE FROM" in sql and "WHERE session_id = @session_id AND app_name = @app_name AND user_id = @user_id" in sql
        for sql, _ in engine.executed_sql
    )


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_bigquery_adk_missing_table_returns_empty_results(is_async_mode: bool) -> None:
    """Missing BigQuery tables return empty results cleanly across ADK, memory, and artifact reads."""

    class _MissingTableSyncCore(SimulatedSyncCoreDriver):
        def select(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            *,
            schema_type: type[Any] | None = None,
        ) -> list[Any]:
            _ = (sql, parameters, schema_type)
            raise NotFoundError("Table test-proj:app_ds.adk_memory was not found in location US")

    class _MissingTableAsyncCore(SimulatedAsyncCoreDriver):
        async def select(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            *,
            schema_type: type[Any] | None = None,
        ) -> list[Any]:
            _ = (sql, parameters, schema_type)
            raise NotFoundError("Table test-proj:app_ds.adk_memory was not found in location US")

    engine = InMemoryBigQueryEngine()
    if is_async_mode:
        cfg = BigQueryAsyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=_MissingTableAsyncCore(engine),
            share_pool=False,
        )
        adk_store: Any = BigQueryAsyncADKStore(cfg)
        mem_store: Any = BigQueryAsyncADKMemoryStore(cfg)
        art_store: Any = BigQueryAsyncADKArtifactStore(cfg)
        assert await adk_store.get_session("app", "user", "sess") is None
        assert await adk_store.list_sessions("app", "user") == []
        assert await mem_store.search_entries("q", "app", "user") == []
        assert await art_store.list_artifact_keys("app", "user") == []
    else:
        sync_cfg = BigQuerySyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=_MissingTableSyncCore(engine),
            share_pool=False,
        )
        sync_adk = BigQuerySyncADKStore(sync_cfg)
        sync_mem = BigQuerySyncADKMemoryStore(sync_cfg)
        sync_art = BigQuerySyncADKArtifactStore(sync_cfg)
        assert sync_adk.get_session("app", "user", "sess") is None
        assert sync_adk.list_sessions("app", "user") == []
        assert sync_mem.search_entries("q", "app", "user") == []
        assert sync_art.list_artifact_keys("app", "user") == []


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_bigquery_reconcile_and_downgrade_litestar_events_adk(is_async_mode: bool) -> None:
    """Verify GoogleSQL reconcile -> non-transactional DDL -> additive alter -> reverse-order downgrade."""
    engine = InMemoryBigQueryEngine()
    commit_calls = 0

    class _ReconcileSyncCore(SimulatedSyncCoreDriver):
        def commit(self) -> None:
            nonlocal commit_calls
            commit_calls += 1

        def execute_script(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> list[dict[str, Any]]:
            self._engine.execute_sql(sql, parameters)
            return []

    class _ReconcileAsyncCore(SimulatedAsyncCoreDriver):
        async def commit(self) -> None:
            nonlocal commit_calls
            commit_calls += 1

        async def execute_script(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> list[dict[str, Any]]:
            self._sync._engine.execute_sql(sql, parameters)
            return []

    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions"},
        "events": {"queue_table": "vtb_events"},
        "adk": {
            "session_table": "vertebra_adk_sessions",
            "events_table": "vertebra_adk_events",
            "memory_table": "vertebra_adk_memories",
        },
    }

    if is_async_mode:
        core_async = _ReconcileAsyncCore(engine)
        acfg = BigQueryAsyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=core_async,
            share_pool=False,
            extension_config=ext_cfg,
        )
        adriver = BigQueryAsyncDriver(core_async)
        actx = MigrationContext(config=acfg, driver=adriver)
        awaitable = bigquery_reconcile.reconcile(actx)
        assert awaitable is not None
        await awaitable

        executed = [sql for sql, _ in engine.executed_sql]
        assert any(
            "CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_sessions`" in s and "CLUSTER BY session_id" in s
            for s in executed
        )
        assert any(
            "CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_events`" in s
            and "CLUSTER BY channel, status, available_at" in s
            for s in executed
        )
        assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vertebra_adk_sessions`" in s for s in executed)
        assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vertebra_adk_events`" in s for s in executed)
        assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vertebra_adk_memories`" in s for s in executed)
        assert not any("CREATE INDEX" in s.upper() for s in executed)
        assert commit_calls == 0

        engine.executed_sql.clear()
        down_awaitable = bigquery_reconcile.downgrade(actx)
        assert down_awaitable is not None
        await down_awaitable
        drop_sqls = [sql for sql, _ in engine.executed_sql if sql.startswith("DROP TABLE IF EXISTS")]
        assert drop_sqls == [
            "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_events`",
            "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_adk_memories`",
            "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_adk_events`",
            "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_adk_sessions`",
            "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_sessions`",
        ]
        return

    core_sync = _ReconcileSyncCore(engine)
    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core_sync,
        share_pool=False,
        extension_config=ext_cfg,
    )
    sdriver = BigQuerySyncDriver(core_sync)
    sctx = MigrationContext(config=cfg, driver=sdriver)
    assert bigquery_reconcile.reconcile(sctx) is None

    executed = [sql for sql, _ in engine.executed_sql]
    assert any(
        "CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_sessions`" in s and "CLUSTER BY session_id" in s
        for s in executed
    )
    assert any(
        "CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_events`" in s
        and "CLUSTER BY channel, status, available_at" in s
        for s in executed
    )
    assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vertebra_adk_sessions`" in s for s in executed)
    assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vertebra_adk_events`" in s for s in executed)
    assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vertebra_adk_memories`" in s for s in executed)
    assert not any("CREATE INDEX" in s.upper() for s in executed)
    assert commit_calls == 0

    engine.executed_sql.clear()
    assert bigquery_reconcile.downgrade(sctx) is None
    drop_sqls = [sql for sql, _ in engine.executed_sql if sql.startswith("DROP TABLE IF EXISTS")]
    assert drop_sqls == [
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_events`",
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_adk_memories`",
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_adk_events`",
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_adk_sessions`",
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_sessions`",
    ]


def test_bigquery_add_extension_migrations_runner_discovery_and_errors(tmp_path: Path) -> None:
    """Verify ``add_extension_migrations`` discovers BigQuery reconciler, additive ALTER, and error contracts."""
    migrations_dir = tmp_path / "bq_migrations"
    migrations_dir.mkdir()
    engine = InMemoryBigQueryEngine()

    class _RunnerSyncCore(SimulatedSyncCoreDriver):
        def execute_script(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> list[dict[str, Any]]:
            self._engine.execute_sql(sql, parameters)
            return []

        def select(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            *,
            schema_type: type[Any] | None = None,
        ) -> list[Any]:
            _ = schema_type
            upper = sql.upper()
            if "INFORMATION_SCHEMA.TABLES" in upper:
                self._engine.executed_sql.append((sql, dict(parameters) if isinstance(parameters, Mapping) else {}))
                return [
                    {
                        "table_catalog": "test-proj",
                        "table_schema": "app_ds",
                        "table_name": "vtb_sessions",
                        "table_type": "BASE TABLE",
                    }
                ]
            if (
                "INFORMATION_SCHEMA.COLUMNS" in upper
                and isinstance(parameters, Mapping)
                and parameters.get("table_name") == "vtb_sessions"
            ):
                self._engine.executed_sql.append((sql, dict(parameters)))
                return [
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "session_id",
                        "data_type": "STRING",
                        "is_nullable": "NO",
                    },
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "data",
                        "data_type": "BYTES",
                        "is_nullable": "NO",
                    },
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "expires_at",
                        "data_type": "TIMESTAMP",
                        "is_nullable": "YES",
                    },
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "created_at",
                        "data_type": "TIMESTAMP",
                        "is_nullable": "NO",
                    },
                ]
            return super().select(sql, parameters, schema_type=schema_type)

    core_sync = _RunnerSyncCore(engine)

    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core_sync,
        share_pool=False,
        migration_config={"script_location": str(migrations_dir)},
        extension_config={
            "litestar": {"session_table": "vtb_sessions"},
            "events": {"queue_table": "vtb_events"},
            "adk": {"session_table": "vertebra_adk_sessions", "events_table": "vertebra_adk_events"},
        },
    )
    cfg.add_extension_migrations(
        "litestar",
        "vertebra.extensions.sqlspec:adapters/bigquery",
        migration_mode="reconcile",
    )
    cfg.add_extension_migrations(
        "events",
        "vertebra.extensions.sqlspec:adapters/bigquery",
        migration_mode="reconcile",
    )
    cfg.add_extension_migrations(
        "adk",
        "vertebra.extensions.sqlspec:adapters/bigquery",
        migration_mode="reconcile",
    )
    commands = cfg.get_migration_commands()
    assert isinstance(commands.runner, SyncMigrationRunner)
    driver = BigQuerySyncDriver(core_sync)
    for desc in commands.extension_reconcilers:
        commands.runner.execute_reconciliation(driver, desc)

    executed = [sql for sql, _ in engine.executed_sql]
    assert any(
        "ALTER TABLE `test-proj`.`app_ds`.`vtb_sessions`" in s and "ADD COLUMN `updated_at` TIMESTAMP" in s
        for s in executed
    )
    assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_events`" in s for s in executed)
    assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vertebra_adk_sessions`" in s for s in executed)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_bigquery_adk_memory_like_wildcard_escaping(is_async_mode: bool) -> None:
    """BigQuery non-FTS ADK memory LIKE queries escape %, _, and \\ without an ESCAPE clause."""
    engine = InMemoryBigQueryEngine()
    adk_ext: BigQueryADKConfig = {
        "memory_table": "vertebra_adk_memories",
        "memory_use_fts": False,
    }
    if is_async_mode:
        cfg: Any = BigQueryAsyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=SimulatedAsyncCoreDriver(engine),
            share_pool=False,
            extension_config={"adk": adk_ext},
        )
        mem_store: Any = BigQueryAsyncADKMemoryStore(cfg)
    else:
        cfg = BigQuerySyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=SimulatedSyncCoreDriver(engine),
            share_pool=False,
            extension_config={"adk": adk_ext},
        )
        mem_store = BigQuerySyncADKMemoryStore(cfg)

    sql, params = mem_store.build_text_search_sql(app_name="agent-app", user_id="u1", query="100%_a\\b")
    assert "LOWER(content_text) LIKE LOWER(@pattern)" in sql
    assert "ESCAPE" not in sql.upper()
    assert params["pattern"] == "%100\\%\\_a\\\\b%"

    _, blank_params = mem_store.build_text_search_sql(app_name="agent-app", user_id="u1", query="   ")
    assert blank_params["pattern"] == "%"

    now = datetime.now(UTC)
    entries: list[Any] = [
        {
            "id": "bq-pct-lit",
            "session_id": "s1",
            "app_name": "agent-app",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e1",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "discount 100% applied"},
            "content_text": "discount 100% applied",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
        {
            "id": "bq-pct-other",
            "session_id": "s1",
            "app_name": "agent-app",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e2",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "discount 1000 applied"},
            "content_text": "discount 1000 applied",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
        {
            "id": "bq-combo",
            "session_id": "s1",
            "app_name": "agent-app",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e3",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "token 100%_A\\b literal"},
            "content_text": "token 100%_A\\b literal",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
    ]
    if is_async_mode:
        await mem_store.create_tables()
        await mem_store.insert_memory_entries(entries)
        pct_hits = await mem_store.search_entries("100%", "agent-app", "u1")
        combo_hits = await mem_store.search_entries("100%_a\\b", "agent-app", "u1")
    else:
        mem_store.create_tables()
        mem_store.insert_memory_entries(entries)
        pct_hits = mem_store.search_entries("100%", "agent-app", "u1")
        combo_hits = mem_store.search_entries("100%_a\\b", "agent-app", "u1")

    assert {hit["id"] for hit in pct_hits} == {"bq-pct-lit", "bq-combo"}
    assert [hit["id"] for hit in combo_hits] == ["bq-combo"]
