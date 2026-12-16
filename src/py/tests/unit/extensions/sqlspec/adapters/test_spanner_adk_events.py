"""Unit tests for Vertebra SQLSpec Spanner ADK, event, reconcile, and migration stores."""

import asyncio
import re
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import pytest
from sqlspec.config import ADKConfig
from sqlspec.core import ParameterStyle
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import SyncMigrationRunner

from tests.unit.db.adapters.spanner._doubles import (
    ClosableFakeSpannerClient,
    FakeAsyncSpannerClient,
)
from tests.unit.extensions.sqlspec.adapters._doubles import StoreFakeSpannerClient
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig, SyncSpannerDriver
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpangresAsyncConfig,
    SpangresSyncConfig,
    SpannerADKConfig,
    SpannerAsyncADKArtifactStore,
    SpannerAsyncADKMemoryStore,
    SpannerAsyncADKStore,
    SpannerAsyncConfig,
    SpannerEventQueueStore,
    SpannerEventsConfig,
    SpannerLitestarStore,
    SpannerSyncADKArtifactStore,
    SpannerSyncADKMemoryStore,
    SpannerSyncADKStore,
    SpannerSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.spanner import reconcile as spanner_reconcile
from vertebra.extensions.sqlspec.adapters.spanner.core import default_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json


@pytest.mark.parametrize(
    ("dialect", "style"),
    [("googlesql", ParameterStyle.NAMED_AT), ("spangres", ParameterStyle.NUMERIC)],
)
def test_spanner_dialect_templates_preserve_style_and_codecs(dialect: str, style: ParameterStyle) -> None:
    """Dialect-specific configuration is isolated across sessions."""
    first = default_statement_config(dialect)
    assert first.parameter_config.default_execution_parameter_style == style
    first.parameter_config.json_serializer = repr
    second = default_statement_config(dialect)
    assert second.parameter_config.json_serializer is encode_json
    assert second.parameter_config.json_deserializer is decode_json


def test_spanner_event_payload_buffers_and_decoded_metadata() -> None:
    """Spanner may return JSON metadata as a buffer or a decoded mapping."""
    payload = {"event": "created", "items": [1, 2]}
    wire = SpannerEventQueueStore._encode_payload_bytes(payload)
    for raw in (wire, bytearray(wire), memoryview(wire), wire.decode(), payload):
        assert SpannerEventQueueStore._decode_payload_value(raw) == payload
    assert SpannerEventQueueStore._decode_payload_value(b"  ") == {}
    assert SpannerEventQueueStore._decode_payload_value(b"plain text") == "plain text"
    assert SpannerEventQueueStore._decode_payload_value(b"\xff") == b"\xff"


def test_spanner_sync_stores_adk_memory_artifact_kv_and_event_queue() -> None:
    """Verify all 5 synchronous SQLSpec Spanner stores (ADK, Memory, Artifact, KV Store, EventQueue)."""
    core_driver = SyncSpannerDriver(
        SpannerConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="stores-sync-db",
        ),
        client=StoreFakeSpannerClient(),
    )
    config = SpannerSyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="stores-sync-db",
        storage_backend="memory://",
        connection_instance=core_driver,
        extension_config={
            "events": {"cleanup_on_ack": False},
            "adk": {"vector_dimensions": 4, "memory_use_fts": True},
        },
    )

    adk_store = SpannerSyncADKStore(config)
    ddls = adk_store.ddl_statements()
    assert "INTERLEAVE IN PARENT" in ddls[1]
    assert "ON DELETE CASCADE" in ddls[1]
    assert "ROW DELETION POLICY" in ddls[1]
    adk_store.create_tables()
    created = adk_store.create_session("s-sync-1", "agent_app", "user_1", state={"step": 1})
    sid = created["id"]
    adk_store.append_event(
        {
            "id": "ev-1",
            "app_name": "agent_app",
            "user_id": "user_1",
            "session_id": sid,
            "invocation_id": "inv-1",
            "timestamp": datetime.now(UTC),
            "event_data": {"author": "user", "content": {"text": "hello"}, "actions": {"route": "plan"}},
        }
    )
    adk_store.update_session_state("agent_app", "user_1", sid, {"step": 2})
    loaded_session = adk_store.get_session("agent_app", "user_1", sid)
    assert loaded_session is not None
    assert loaded_session["state"] == {"step": 2}
    assert len(adk_store.get_events("agent_app", "user_1", sid)) == 1
    assert len(adk_store.list_sessions(app_name="agent_app", user_id="user_1")) == 1
    adk_store.delete_session("agent_app", "user_1", sid)
    assert adk_store.get_session("agent_app", "user_1", sid) is None

    mem_store = SpannerSyncADKMemoryStore(config)
    assert "ARRAY<FLOAT32>(vector_length=>4)" in "\n".join(mem_store._memory_table_ddl())
    assert "tree_type = 'SCANN'" in mem_store.build_vector_index_sql("idx_vec")
    assert "CREATE SEARCH INDEX" in mem_store.build_search_index_sql("idx_fts")
    assert "CREATE OR REPLACE PROPERTY GRAPH" in mem_store.build_property_graph_sql("mem_g")
    mem_store.create_tables()
    now = datetime.now(UTC)
    mem_entries: list[Any] = [
        {
            "id": "m1",
            "session_id": "s1",
            "app_name": "agent_app",
            "user_id": "user_1",
            "scope": "user",
            "event_id": "ev-m1",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "Cloud Spanner supports TrueTime external consistency"},
            "content_text": "Cloud Spanner supports TrueTime external consistency",
            "metadata_json": {"topic": "spanner"},
            "inserted_at": now,
            "embedding": [1.0, 0.0, 0.0, 0.0],
        },
        {
            "id": "m2",
            "session_id": "s1",
            "app_name": "agent_app",
            "user_id": "user_1",
            "scope": "user",
            "event_id": "ev-m2",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "BigQuery executes columnar Arrow Storage Read streams"},
            "content_text": "BigQuery executes columnar Arrow Storage Read streams",
            "metadata_json": {"topic": "bigquery"},
            "inserted_at": now,
            "embedding": [0.0, 1.0, 0.0, 0.0],
        },
    ]
    assert mem_store.insert_memory_entries(mem_entries) == 2

    vec_hits = mem_store.search_entries("TrueTime", "agent_app", "user_1", embedding=[1.0, 0.0, 0.0, 0.0])
    assert vec_hits[0]["id"] == "m1"
    rrf_hits = mem_store.hybrid_rrf_search(
        app_name="agent_app",
        user_id="user_1",
        query="TrueTime",
        embedding=[1.0, 0.0, 0.0, 0.0],
        rrf_k=60,
    )
    assert rrf_hits[0]["id"] == "m1"

    art_store = SpannerSyncADKArtifactStore(config)
    art_store.create_table()
    saved_ref = art_store.save_artifact_object(
        "agent_app",
        "user_1",
        "report.pdf",
        b"%PDF-1.7-content",
        session_id="s1",
        mime_type="application/pdf",
    )
    assert saved_ref.size == 16
    loaded_art = art_store.get_artifact("agent_app", "user_1", "report.pdf", session_id="s1")
    assert loaded_art is not None
    assert loaded_art["canonical_uri"] == saved_ref.uri
    assert art_store.list_artifact_keys("agent_app", "user_1", session_id="s1") == ["report.pdf"]
    art_store.delete_artifact("agent_app", "user_1", "report.pdf", session_id="s1")
    assert art_store.get_artifact("agent_app", "user_1", "report.pdf", session_id="s1") is None

    kv_store = SpannerLitestarStore(config)
    assert "ROW DELETION POLICY" in kv_store.create_statements()[0]
    asyncio.run(kv_store.create_table())
    asyncio.run(kv_store.set("sess:abc", b"payload-bytes", expires_in=timedelta(seconds=120)))
    assert asyncio.run(kv_store.exists("sess:abc")) is True
    assert asyncio.run(kv_store.get("sess:abc")) == b"payload-bytes"
    ttl_rem = asyncio.run(kv_store.expires_in("sess:abc"))
    assert ttl_rem is not None and ttl_rem > 0
    asyncio.run(kv_store.delete("sess:abc"))
    assert asyncio.run(kv_store.get("sess:abc")) is None

    eq_store = SpannerEventQueueStore(config)
    eq_ddls = eq_store.ddl_statements()
    assert "ROW DELETION POLICY" in eq_ddls[0]
    assert "STORING" in eq_ddls[1]
    eq_store.create_tables_sync()
    pub = eq_store.publish_sync("orders", {"order_id": "o-100"}, metadata={"attempt": 2})
    pending = eq_store.consume_sync("orders")
    assert len(pending) == 1
    assert pending[0]["event_id"] == pub["event_id"]
    assert pending[0]["payload"] == {"order_id": "o-100"}
    assert pending[0]["metadata"] == {"attempt": 2}
    assert eq_store.ack_sync(pub["event_id"]) is True
    assert eq_store.consume_sync("orders") == []


@pytest.mark.anyio
async def test_spanner_async_config_and_async_stores() -> None:
    """Verify SpannerAsyncConfig and all 5 async SQLSpec Spanner stores."""
    core_driver = AsyncSpannerDriver(
        SpannerConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="stores-async-db",
        ),
        client=FakeAsyncSpannerClient(StoreFakeSpannerClient()),
    )
    config = SpannerAsyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="stores-async-db",
        storage_backend="memory://",
        connection_instance=core_driver,
        extension_config={"adk": {"vector_dimensions": 4}},
    )
    async with config.provide_session(transaction=False) as autocommit_session:
        assert autocommit_session.is_read_only is False
    async with config.provide_session(transaction=False, read_only=True) as ro_session:
        assert ro_session.is_read_only is True

    adk = SpannerAsyncADKStore(config)
    await adk.create_tables()
    s = await adk.create_session("s-async-1", "app", "u1", state={"ok": True})
    await adk.append_event(
        {
            "id": "aev-1",
            "app_name": "app",
            "user_id": "u1",
            "session_id": s["id"],
            "invocation_id": "inv-1",
            "timestamp": datetime.now(UTC),
            "event_data": {"author": "assistant", "content": {"reply": "done"}},
        }
    )
    events = await adk.get_events("app", "u1", s["id"])
    assert len(events) == 1

    mem = SpannerAsyncADKMemoryStore(config)
    await mem.create_tables()
    now = datetime.now(UTC)
    await mem.insert_memory_entries(
        [
            {
                "id": "am-1",
                "session_id": s["id"],
                "app_name": "app",
                "user_id": "u1",
                "scope": "user",
                "event_id": "aev-1",
                "author": "assistant",
                "timestamp": now,
                "content_json": {"text": "Spanner async vector search"},
                "content_text": "Spanner async vector search",
                "metadata_json": None,
                "inserted_at": now,
                "embedding": [0.5, 0.5, 0.0, 0.0],
            }
        ]
    )
    hits = await mem.hybrid_rrf_search(app_name="app", user_id="u1", query="Spanner", embedding=[0.5, 0.5, 0.0, 0.0])
    assert len(hits) == 1

    art = SpannerAsyncADKArtifactStore(config)
    await art.create_table()
    ref = await art.save_artifact_object("app", "u1", "blob.bin", b"\x00\x01\x02", session_id=s["id"])
    got_art = await art.get_artifact("app", "u1", "blob.bin", session_id=s["id"])
    assert got_art is not None and got_art["canonical_uri"] == ref.uri

    kv = SpannerLitestarStore(config)
    await kv.create_table()
    await kv.set("k1", "v1", expires_in=timedelta(seconds=60))
    assert await kv.get("k1") == b"v1"
    await kv.delete_all()

    eq = SpannerEventQueueStore(config)
    await eq.create_tables()
    evt = await eq.publish("notifications", {"msg": "hi"})
    items = await eq.consume("notifications")
    assert len(items) == 1
    assert await eq.ack(evt["event_id"]) is True


def test_spanner_adk_config_and_missing_dependency() -> None:
    """Verify Spanner ADK aligned config keys and MissingDependencyError without google-adk."""
    expected_keys = {
        "shard_count",
        "session_table_options",
        "events_table_options",
        "retention",
        "enable_memory",
        "memory_table",
        "artifact_table",
        "use_fts",
        "vector_dimensions",
        "scann_num_leaves",
        "scann_quantizer",
        "owner_id_column",
    }
    config_keys = set(SpannerADKConfig.__optional_keys__) | set(ADKConfig.__optional_keys__)
    assert expected_keys <= config_keys

    missing_script = (
        "import sys\n"
        "from vertebra.typing import MissingDependencyError\n"
        "sys.modules['google.adk'] = None\n"
        "try:\n"
        "    import vertebra.extensions.sqlspec.adapters.spanner.adk\n"
        "except MissingDependencyError as exc:\n"
        "    assert exc.install_package == 'google-adk'\n"
        "else:\n"
        "    raise AssertionError('Expected MissingDependencyError when google.adk is absent')\n"
    )
    subprocess.run([sys.executable, "-c", missing_script], check=True)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_spanner_adk_state_deltas_sql_ranking_and_owner_scoped_delete(is_async_mode: bool) -> None:
    """Verify app/user state delta merging, SQL-native vector/FTS/RRF ranking, and owner-scoped deletion."""
    client = StoreFakeSpannerClient()
    spanner_cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="spanner-adk-db")
    core: SyncSpannerDriver | AsyncSpannerDriver = (
        AsyncSpannerDriver(spanner_cfg, client=FakeAsyncSpannerClient(client))
        if is_async_mode
        else SyncSpannerDriver(spanner_cfg, client=client)
    )
    adk_ext: SpannerADKConfig = {
        "memory_use_fts": True,
        "memory_max_results": 5,
        "vector_dimensions": 4,
    }
    try:
        if is_async_mode:
            cfg: Any = SpannerAsyncConfig(
                project_id="test-proj",
                instance_id="test-inst",
                database_id="spanner-adk-db",
                connection_instance=core,
                share_pool=False,
                extension_config={"adk": adk_ext},
            )
            adk_store: Any = SpannerAsyncADKStore(cfg)
            mem_store: Any = SpannerAsyncADKMemoryStore(cfg)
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
            with pytest.raises(ValueError, match="does not match") as async_scope_exc:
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
            assert str(async_scope_exc.value) == "event_record scope does not match target session arguments."
            with pytest.raises(ValueError, match="not found during append_event_and_update_state") as async_miss_exc:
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
            assert str(async_miss_exc.value) == "Session missing-sess not found during append_event_and_update_state."
        else:
            cfg = SpannerSyncConfig(
                project_id="test-proj",
                instance_id="test-inst",
                database_id="spanner-adk-db",
                connection_instance=core,
                share_pool=False,
                extension_config={"adk": adk_ext},
            )
            adk_store = SpannerSyncADKStore(cfg)
            mem_store = SpannerSyncADKMemoryStore(cfg)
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
            with pytest.raises(ValueError, match="does not match") as sync_scope_exc:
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
            assert str(sync_scope_exc.value) == "event_record scope does not match target session arguments."
            with pytest.raises(ValueError, match="not found during append_event_and_update_state") as sync_miss_exc:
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
            assert str(sync_miss_exc.value) == "Session missing-sess not found during append_event_and_update_state."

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
                "content_json": {"text": "alpha spanner memory"},
                "content_text": "alpha spanner memory",
                "metadata_json": None,
                "inserted_at": t0,
                "embedding": [1.0, 0.0, 0.0, 0.0],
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
                "content_json": {"text": "alpha alpha spanner memory newer"},
                "content_text": "alpha alpha spanner memory newer",
                "metadata_json": None,
                "inserted_at": t1,
                "embedding": [0.0, 1.0, 0.0, 0.0],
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
                "content_json": {"text": "alpha other user session"},
                "content_text": "alpha other user session",
                "metadata_json": None,
                "inserted_at": t1,
                "embedding": [0.0, 1.0, 0.0, 0.0],
            },
        ]

        client.executed_queries.clear()
        if is_async_mode:
            await mem_store.insert_memory_entries(entries)
            vec_only = await mem_store.search_entries(
                "", "agent-app", "user-a", limit=2, embedding=[0.9, 0.1, 0.0, 0.0]
            )
            fts_only = await mem_store.search_entries("alpha", "agent-app", "user-a", limit=2)
            rrf_hits = await mem_store.hybrid_rrf_search(
                app_name="agent-app",
                user_id="user-a",
                query="alpha",
                embedding=[0.9, 0.1, 0.0, 0.0],
                top_k=2,
            )
            deleted = await mem_store.delete_entries_by_session("sess-1", "agent-app", "user-a")
            remaining_other = await mem_store.search_entries("other", "agent-app", "user-b", limit=2)
        else:
            mem_store.insert_memory_entries(entries)
            vec_only = mem_store.search_entries("", "agent-app", "user-a", limit=2, embedding=[0.9, 0.1, 0.0, 0.0])
            fts_only = mem_store.search_entries("alpha", "agent-app", "user-a", limit=2)
            rrf_hits = mem_store.hybrid_rrf_search(
                app_name="agent-app",
                user_id="user-a",
                query="alpha",
                embedding=[0.9, 0.1, 0.0, 0.0],
                top_k=2,
            )
            deleted = mem_store.delete_entries_by_session("sess-1", "agent-app", "user-a")
            remaining_other = mem_store.search_entries("other", "agent-app", "user-b", limit=2)

        assert [hit["id"] for hit in vec_only] == ["mem-1", "mem-2"]
        assert [hit["id"] for hit in fts_only] == ["mem-2", "mem-1"]
        assert len(rrf_hits) == 2
        assert deleted == 2
        assert [hit["id"] for hit in remaining_other] == ["mem-other-user"]

        assert any(
            "APPROX_COSINE_DISTANCE" in sql and "ORDER BY distance ASC" in sql and "LIMIT @top_k" in sql
            for sql in client.executed_queries
        )
        assert any(
            "SEARCH(content_tokens, @query)" in sql and "ORDER BY SCORE(content_tokens, @query) DESC" in sql
            for sql in client.executed_queries
        )
        assert any(
            "WITH vector_matches AS" in sql
            and "RANK() OVER" in sql
            and "text_matches AS" in sql
            and "ORDER BY rrf_score DESC" in sql
            for sql in client.executed_queries
        )
    finally:
        if isinstance(core, AsyncSpannerDriver):
            await core.close()
        else:
            core.close()


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_adk_dialect_sql_shapes_and_missing_table_tolerance(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """Verify GoogleSQL and Spangres SQL ranking builders and missing-table empty returns."""

    class _MissingTableClient(ClosableFakeSpannerClient):
        def query(
            self,
            sql: str,
            params_json: str | None = None,
            staleness_mode: str = "strong",
            staleness_ms: int = 0,
        ) -> dict[str, Any]:
            self.executed_queries.append(sql)
            raise RuntimeError("Table not found: adk_memory")

        def __init__(self) -> None:
            super().__init__()
            self.executed_queries: list[str] = []

    client = _MissingTableClient()
    missing_cfg = SpannerConfig(
        project_id="test-proj", instance_id="test-inst", database_id="missing-db", dialect=dialect
    )
    core = SyncSpannerDriver(missing_cfg, client=client)
    async_core = AsyncSpannerDriver(missing_cfg, client=FakeAsyncSpannerClient(client))
    try:
        cfg_cls = SpangresSyncConfig if dialect == "spangres" else SpannerSyncConfig
        async_cfg_cls = SpangresAsyncConfig if dialect == "spangres" else SpannerAsyncConfig
        sync_cfg = cfg_cls(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="missing-db",
            connection_instance=core,
            share_pool=False,
            extension_config={"adk": {"use_fts": True}},
        )
        async_cfg = async_cfg_cls(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="missing-db",
            connection_instance=async_core,
            share_pool=False,
            extension_config={"adk": {"use_fts": True}},
        )
        sync_mem = SpannerSyncADKMemoryStore(sync_cfg)
        async_mem = SpannerAsyncADKMemoryStore(async_cfg)

        vec_sql, _ = sync_mem.build_vector_search_sql(app_name="app", user_id="u1", top_k=3)
        fts_sql, _ = sync_mem.build_fts_search_sql(app_name="app", user_id="u1", query="hello", top_k=3)
        rrf_sql, _ = sync_mem.build_hybrid_rrf_search_sql(app_name="app", user_id="u1", query="hello", top_k=3)
        if dialect == "spangres":
            assert "spanner.cosine_distance" in vec_sql
            assert "plainto_tsquery" in fts_sql and "ts_rank" in fts_sql
            assert "WITH vector_matches AS" in rrf_sql and "spanner.cosine_distance" in rrf_sql
        else:
            assert "APPROX_COSINE_DISTANCE" in vec_sql
            assert "SEARCH(content_tokens, @query)" in fts_sql and "SCORE(content_tokens, @query)" in fts_sql
            assert "WITH vector_matches AS" in rrf_sql and "RANK() OVER" in rrf_sql

        assert sync_mem.search_entries("hello", "app", "u1", embedding=[0.1, 0.2]) == []
        assert (
            await async_mem.hybrid_rrf_search(app_name="app", user_id="u1", query="hello", embedding=[0.1, 0.2]) == []
        )
        if dialect == "spangres":
            assert any("$1" in sql for sql in client.executed_queries)
        else:
            assert any("@app_name" in sql for sql in client.executed_queries)
    finally:
        core.close()
        await async_core.close()


class _ReconcileFakeSpannerClient(StoreFakeSpannerClient):
    """Recording Spanner fake tracking non-transactional DDL batches, commits, and catalog column types."""

    def __init__(self) -> None:
        super().__init__()
        self.commit_calls: int = 0
        self.ddl_batches: list[list[str]] = []
        self._table_columns: dict[str, list[dict[str, Any]]] = {}

    def commit(self) -> None:
        self.commit_calls += 1

    def _record_table_schema(self, stmt: str) -> None:
        m_create = re.match(
            r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?([A-Za-z0-9_]+)`?\s*\((.*)",
            stmt,
            re.IGNORECASE | re.DOTALL,
        )
        if m_create:
            tname = m_create.group(1)
            body = m_create.group(2)
            depth = 1
            end_pos = len(body)
            for idx, ch in enumerate(body):
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0:
                        end_pos = idx
                        break
            inner = body[:end_pos]
            parts: list[str] = []
            cur_buf: list[str] = []
            pdepth = 0
            for ch in inner:
                if ch == "(":
                    pdepth += 1
                elif ch == ")":
                    pdepth -= 1
                elif ch == "," and pdepth == 0:
                    parts.append("".join(cur_buf).strip())
                    cur_buf.clear()
                    continue
                cur_buf.append(ch)
            if cur_buf:
                parts.append("".join(cur_buf).strip())
            cols: list[dict[str, Any]] = []
            ordinal = 0
            for part in parts:
                upper_part = part.upper().lstrip()
                if not part or upper_part.startswith(("PRIMARY KEY", "CONSTRAINT", "FOREIGN KEY", "CHECK", "UNIQUE")):
                    continue
                tokens = part.split(None, 1)
                if len(tokens) < 2:
                    continue
                ordinal += 1
                col_name = tokens[0].strip('`"')
                rest = tokens[1]
                is_nullable = "NO" if re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE) else "YES"
                type_match = re.match(
                    r"(ARRAY\s*<[^>]+>(?:\([^)]*\))?|STRING\s*\([^)]*\)|BYTES\s*\([^)]*\)|"
                    r"VARCHAR\s*\([^)]*\)|DOUBLE\s+PRECISION|TOKENLIST|TIMESTAMPTZ|TIMESTAMP|"
                    r"INT64|BIGINT|FLOAT64|FLOAT32|REAL|BOOL|BOOLEAN|JSONB|JSON|BYTEA|TEXT)",
                    rest.strip(),
                    re.IGNORECASE,
                )
                dtype = type_match.group(1).upper() if type_match else "STRING(MAX)"
                dtype = re.sub(r"\(\s*vector_length\s*=>\s*\d+\s*\)", "", dtype, flags=re.IGNORECASE)
                is_generated = "ALWAYS" if re.search(r"\bAS\s*\(", rest, re.IGNORECASE) else "NEVER"
                cols.append(
                    {
                        "table_name": tname,
                        "column_name": col_name,
                        "ordinal_position": ordinal,
                        "is_nullable": is_nullable,
                        "spanner_type": dtype,
                        "is_generated": is_generated,
                        "generation_expression": None,
                    }
                )
            self._table_columns[tname] = cols
            return

        m_alter = re.match(
            r"^\s*ALTER\s+TABLE\s+`?([A-Za-z0-9_]+)`?\s+ADD\s+COLUMN\s+`?([A-Za-z0-9_]+)`?\s+(.+)$",
            stmt,
            re.IGNORECASE | re.DOTALL,
        )
        if m_alter:
            tname, col_name, rest = m_alter.group(1), m_alter.group(2), m_alter.group(3).strip()
            existing = self._table_columns.setdefault(tname, [])
            is_nullable = "NO" if re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE) else "YES"
            dtype = rest.split()[0].upper()
            existing.append(
                {
                    "table_name": tname,
                    "column_name": col_name,
                    "ordinal_position": len(existing) + 1,
                    "is_nullable": is_nullable,
                    "spanner_type": dtype,
                    "is_generated": "NEVER",
                    "generation_expression": None,
                }
            )

    def update_ddl(self, statements: Sequence[str]) -> str:
        batch = [stmt.strip().rstrip(";") for stmt in statements if stmt.strip()]
        self.ddl_batches.append(batch)
        for stmt in batch:
            self._record_table_schema(stmt)
        return super().update_ddl(statements)

    def _try_information_schema(self, sql: str, params_json: str | None) -> dict[str, Any] | None:
        if "INFORMATION_SCHEMA.COLUMNS" in sql.upper():
            params_map = self._decode_params_map(params_json)
            table_filter = str(params_map.get("table_name") or params_map.get("p2") or "")
            rows_out: list[list[Any]] = []
            for tname, cols in self._table_columns.items():
                if table_filter and tname.lower() != table_filter.lower():
                    continue
                rows_out.extend(
                    [
                        col["table_name"],
                        col["column_name"],
                        col["ordinal_position"],
                        col["is_nullable"],
                        col["spanner_type"],
                        col["is_generated"],
                        col["generation_expression"],
                    ]
                    for col in cols
                )
            return {
                "columns": [
                    "table_name",
                    "column_name",
                    "ordinal_position",
                    "is_nullable",
                    "spanner_type",
                    "is_generated",
                    "generation_expression",
                ],
                "rows": rows_out,
            }
        return super()._try_information_schema(sql, params_json)


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_spanner_reconcile_and_downgrade_litestar_events_adk(
    dialect: Literal["googlesql", "spangres"],
    is_async_mode: bool,
) -> None:
    """Verify Spanner GoogleSQL and Spangres reconcile, idempotent companion indexes, and reverse-order drops."""
    client = _ReconcileFakeSpannerClient()
    reconcile_cfg = SpannerConfig(
        project_id="test-proj", instance_id="test-inst", database_id="reconcile-db", dialect=dialect
    )
    core: SyncSpannerDriver | AsyncSpannerDriver = (
        AsyncSpannerDriver(reconcile_cfg, client=FakeAsyncSpannerClient(client))
        if is_async_mode
        else SyncSpannerDriver(reconcile_cfg, client=client)
    )
    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions"},
        "events": {"queue_table": "vtb_events"},
        "adk": {
            "session_table": "vertebra_adk_sessions",
            "events_table": "vertebra_adk_events",
            "memory_table": "vertebra_adk_memories",
            "vector_dimensions": 4,
        },
    }
    try:
        if is_async_mode:
            acfg_cls = SpangresAsyncConfig if dialect == "spangres" else SpannerAsyncConfig
            acfg: Any = acfg_cls(
                project_id="test-proj",
                instance_id="test-inst",
                database_id="reconcile-db",
                connection_instance=core,
                share_pool=False,
                extension_config=ext_cfg,
            )
            async with acfg.provide_session(transaction=False) as adriver:
                awaitable = spanner_reconcile.reconcile(MigrationContext(config=acfg, driver=adriver))
                assert awaitable is not None
                await awaitable

                executed = list(client.ddl_history)
                assert any("CREATE TABLE IF NOT EXISTS vtb_sessions" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vtb_events" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vertebra_adk_sessions" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vertebra_adk_events" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vertebra_adk_memories" in s for s in executed)
                if dialect == "spangres":
                    assert any(
                        "CREATE INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s
                        and "WHERE expires_at IS NOT NULL" in s
                        for s in executed
                    )
                    assert any(
                        "CREATE INDEX IF NOT EXISTS idx_vtb_events_channel_status" in s and "INCLUDE (" in s
                        for s in executed
                    )
                else:
                    assert any(
                        "CREATE NULL_FILTERED INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s for s in executed
                    )
                    assert any(
                        "CREATE INDEX IF NOT EXISTS idx_vtb_events_channel_status" in s and "STORING (" in s
                        for s in executed
                    )
                    assert any("CREATE VECTOR INDEX IF NOT EXISTS vertebra_adk_memories_vec_idx" in s for s in executed)
                    assert any("CREATE OR REPLACE PROPERTY GRAPH vertebra_adk_memories_graph" in s for s in executed)
                assert client.commit_calls == 0

                client.ddl_batches.clear()
                second_awaitable = spanner_reconcile.reconcile(MigrationContext(config=acfg, driver=adriver))
                assert second_awaitable is not None
                await second_awaitable
                assert not any("CREATE INDEX" in stmt for batch in client.ddl_batches for stmt in batch)

                client.ddl_batches.clear()
                down_awaitable = spanner_reconcile.downgrade(MigrationContext(config=acfg, driver=adriver))
                assert down_awaitable is not None
                await down_awaitable
        else:
            scfg_cls = SpangresSyncConfig if dialect == "spangres" else SpannerSyncConfig
            scfg: Any = scfg_cls(
                project_id="test-proj",
                instance_id="test-inst",
                database_id="reconcile-db",
                connection_instance=core,
                share_pool=False,
                extension_config=ext_cfg,
            )
            with scfg.provide_session(transaction=False) as sdriver:
                assert spanner_reconcile.reconcile(MigrationContext(config=scfg, driver=sdriver)) is None

                executed = list(client.ddl_history)
                assert any("CREATE TABLE IF NOT EXISTS vtb_sessions" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vtb_events" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vertebra_adk_sessions" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vertebra_adk_events" in s for s in executed)
                assert any("CREATE TABLE IF NOT EXISTS vertebra_adk_memories" in s for s in executed)
                if dialect == "spangres":
                    assert any(
                        "CREATE INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s
                        and "WHERE expires_at IS NOT NULL" in s
                        for s in executed
                    )
                    assert any(
                        "CREATE INDEX IF NOT EXISTS idx_vtb_events_channel_status" in s and "INCLUDE (" in s
                        for s in executed
                    )
                else:
                    assert any(
                        "CREATE NULL_FILTERED INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s for s in executed
                    )
                    assert any(
                        "CREATE INDEX IF NOT EXISTS idx_vtb_events_channel_status" in s and "STORING (" in s
                        for s in executed
                    )
                    assert any("CREATE VECTOR INDEX IF NOT EXISTS vertebra_adk_memories_vec_idx" in s for s in executed)
                    assert any("CREATE OR REPLACE PROPERTY GRAPH vertebra_adk_memories_graph" in s for s in executed)
                assert client.commit_calls == 0

                client.ddl_batches.clear()
                assert spanner_reconcile.reconcile(MigrationContext(config=scfg, driver=sdriver)) is None
                assert not any("CREATE INDEX" in stmt for batch in client.ddl_batches for stmt in batch)

                client.ddl_batches.clear()
                assert spanner_reconcile.downgrade(MigrationContext(config=scfg, driver=sdriver)) is None

        drop_stmts = [stmt for batch in client.ddl_batches for stmt in batch if stmt.startswith("DROP ")]
        expected_drops = [
            "DROP INDEX IF EXISTS idx_vtb_events_channel_status",
            "DROP TABLE IF EXISTS vtb_events",
        ]
        if dialect == "googlesql":
            expected_drops.extend(
                [
                    "DROP PROPERTY GRAPH IF EXISTS vertebra_adk_memories_graph",
                    "DROP VECTOR INDEX IF EXISTS vertebra_adk_memories_vec_idx",
                ]
            )
        expected_drops.extend(
            [
                "DROP TABLE IF EXISTS vertebra_adk_memories",
                "DROP TABLE IF EXISTS vertebra_adk_events",
                "DROP TABLE IF EXISTS vertebra_adk_sessions",
                "DROP INDEX IF EXISTS idx_vtb_sessions_expires_at",
                "DROP TABLE IF EXISTS vtb_sessions",
            ]
        )
        assert drop_stmts == expected_drops
    finally:
        if isinstance(core, AsyncSpannerDriver):
            await core.close()
        else:
            core.close()


def test_spanner_add_extension_migrations_runner_discovery_and_errors(tmp_path: Path) -> None:
    """Verify ``add_extension_migrations`` discovers Spanner reconciler, additive ALTER, and error contracts."""
    migrations_dir = tmp_path / "spanner_migrations"
    migrations_dir.mkdir()
    client = _ReconcileFakeSpannerClient()
    client.update_ddl(
        [
            "CREATE TABLE vtb_sessions ("
            "shard_id INT64 NOT NULL, "
            "session_id STRING(256) NOT NULL, "
            "data BYTES(MAX) NOT NULL"
            ") PRIMARY KEY (shard_id, session_id)"
        ]
    )
    core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="runner-db"),
        client=client,
    )
    try:
        cfg = SpannerSyncConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="runner-db",
            connection_instance=core,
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
            "vertebra.extensions.sqlspec:adapters/spanner",
            migration_mode="reconcile",
        )
        cfg.add_extension_migrations(
            "events",
            "vertebra.extensions.sqlspec:adapters/spanner",
            migration_mode="reconcile",
        )
        cfg.add_extension_migrations(
            "adk",
            "vertebra.extensions.sqlspec:adapters/spanner",
            migration_mode="reconcile",
        )
        commands = cfg.get_migration_commands()
        assert isinstance(commands.runner, SyncMigrationRunner)

        with cfg.provide_session(transaction=False) as driver:
            for desc in commands.extension_reconcilers:
                commands.runner.execute_reconciliation(driver, desc)

            assert any(
                "ALTER TABLE `vtb_sessions`" in sql and "ADD COLUMN `expires_at` TIMESTAMP" in sql
                for sql in client.ddl_history
            )
            assert any(
                "CREATE NULL_FILTERED INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s for s in client.ddl_history
            )
            assert any("CREATE TABLE IF NOT EXISTS vtb_events" in s for s in client.ddl_history)
            assert any("CREATE TABLE IF NOT EXISTS vertebra_adk_sessions" in s for s in client.ddl_history)
    finally:
        core.close()


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_adk_memory_like_wildcard_escaping(dialect: Literal["googlesql", "spangres"]) -> None:
    """Spanner ADK memory LIKE queries escape %, _, and \\ without an ESCAPE clause on GoogleSQL and Spangres."""
    client = StoreFakeSpannerClient()
    core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="like-escape-db", dialect=dialect),
        client=client,
    )
    try:
        cfg_cls = SpangresSyncConfig if dialect == "spangres" else SpannerSyncConfig
        cfg = cfg_cls(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="like-escape-db",
            connection_instance=core,
            share_pool=False,
            extension_config={"adk": {"memory_use_fts": False, "vector_dimensions": 4}},
        )
        mem = SpannerSyncADKMemoryStore(cfg)

        text_sql, text_params = mem.build_text_search_sql(app_name="app", user_id="u1", query="100%_A\\b")
        assert "LOWER(content_text) LIKE @pattern" in text_sql
        assert "ESCAPE" not in text_sql.upper()
        assert text_params["pattern"] == "%100\\%\\_a\\\\b%"

        _, blank_params = mem.build_text_search_sql(app_name="app", user_id="u1", query="   ")
        assert blank_params["pattern"] == "%"

        if dialect == "spangres":
            rrf_sql, rrf_params = mem.build_hybrid_rrf_search_sql(app_name="app", user_id="u1", query="100%_A\\b")
            assert "LOWER(content_text) LIKE @pattern" in rrf_sql
            assert "ESCAPE" not in rrf_sql.upper()
            assert rrf_params["pattern"] == "%100\\%\\_a\\\\b%"
        else:
            mem.create_tables()
            now = datetime.now(UTC)
            mem.insert_memory_entries(
                [
                    {
                        "id": "sp-1",
                        "session_id": "s1",
                        "app_name": "app",
                        "user_id": "u1",
                        "scope": "user",
                        "event_id": "e1",
                        "author": "user",
                        "timestamp": now,
                        "content_json": {"text": "discount 100% ok"},
                        "content_text": "discount 100% ok",
                        "metadata_json": None,
                        "inserted_at": now,
                        "embedding": None,
                    },
                    {
                        "id": "sp-2",
                        "session_id": "s1",
                        "app_name": "app",
                        "user_id": "u1",
                        "scope": "user",
                        "event_id": "e2",
                        "author": "user",
                        "timestamp": now,
                        "content_json": {"text": "discount 1000 ok"},
                        "content_text": "discount 1000 ok",
                        "metadata_json": None,
                        "inserted_at": now,
                        "embedding": None,
                    },
                ]
            )
            hits = mem.search_entries("100%", "app", "u1")
            assert [hit["id"] for hit in hits] == ["sp-1"]
    finally:
        core.close()


def test_spanner_event_queue_table_and_index_options() -> None:
    """SpannerEventQueueStore renders GoogleSQL table/index OPTIONS, rejects on Spangres, and normalizes blanks."""
    assert {"table_options", "index_options"} <= set(SpannerEventsConfig.__optional_keys__)
    assert {"table_options", "index_options"} <= SpannerEventQueueStore.extension_config_options

    gsql_cfg = SpannerSyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="events-opts-db",
        share_pool=False,
        extension_config={
            "events": {
                "queue_table": "vtb_events",
                "table_options": "  version_retention_period = '1d'  ",
                "index_options": "  null_filtered = true  ",
            }
        },
    )
    gsql_store = SpannerEventQueueStore(gsql_cfg)
    gsql_ddl = gsql_store.ddl_statements()
    assert len(gsql_ddl) == 2
    assert gsql_ddl[0].endswith(
        "ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 0 DAY)), OPTIONS (version_retention_period = '1d')"
    )
    assert gsql_ddl[1].endswith(
        "STORING (payload_json, metadata_json, created_at, expires_at) OPTIONS (null_filtered = true)"
    )

    for cfg_cls in (SpangresSyncConfig, SpangresAsyncConfig):
        blank_spangres_cfg = cfg_cls(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="events-blank-pg",
            share_pool=False,
            extension_config={
                "events": {
                    "queue_table": "vtb_events",
                    "table_options": "   ",
                    "index_options": "\t\n ",
                }
            },
        )
        blank_spangres_store = SpannerEventQueueStore(blank_spangres_cfg)
        blank_spangres_ddl = blank_spangres_store.ddl_statements()
        assert len(blank_spangres_ddl) == 2
        assert "OPTIONS" not in blank_spangres_ddl[0]
        assert "OPTIONS" not in blank_spangres_ddl[1]

    blank_cfg = SpannerSyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="events-blank-db",
        share_pool=False,
        extension_config={
            "events": {
                "queue_table": "vtb_events",
                "table_options": "   ",
                "index_options": "\t\n ",
            }
        },
    )
    blank_store = SpannerEventQueueStore(blank_cfg)
    blank_ddl = blank_store.ddl_statements()
    assert len(blank_ddl) == 2
    assert blank_ddl[0].endswith("ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 0 DAY))")
    assert blank_ddl[1].endswith("STORING (payload_json, metadata_json, created_at, expires_at)")


@pytest.mark.parametrize("cfg_cls", [SpangresSyncConfig, SpangresAsyncConfig])
@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("table_options", "version_retention_period = '1d'"),
        ("index_options", "null_filtered = true"),
    ],
)
def test_spanner_event_queue_rejects_spangres_ddl_options(
    cfg_cls: type[SpangresSyncConfig] | type[SpangresAsyncConfig],
    key: str,
    value: str,
) -> None:
    """SpannerEventQueueStore raises ImproperConfigurationError when GoogleSQL OPTIONS are given on Spangres."""
    spangres_cfg = cfg_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="events-opts-pg",
        share_pool=False,
        extension_config={
            "events": {
                "queue_table": "vtb_events",
                key: value,
            }
        },
    )
    with pytest.raises(ImproperConfigurationError, match=f"{key}.*spangres"):
        SpannerEventQueueStore(spangres_cfg)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("option_key", "option_value", "store_kind"),
    [
        ("session_table_options", "version_retention_period = '1d'", "session"),
        ("events_table_options", "version_retention_period = '1d'", "session"),
        ("expires_index_options", "null_filtered = true", "session"),
        ("memory_table_options", "version_retention_period = '1d'", "memory"),
    ],
)
def test_spanner_adk_spangres_rejects_googlesql_options_and_preserves_googlesql(
    is_async: bool,
    option_key: str,
    option_value: str,
    store_kind: Literal["session", "memory"],
) -> None:
    """Spanner ADK stores reject GoogleSQL OPTIONS under Spangres, ignore whitespace, and render on GoogleSQL."""
    gsql_cls = SpannerAsyncConfig if is_async else SpannerSyncConfig
    spangres_cls = SpangresAsyncConfig if is_async else SpangresSyncConfig
    session_store_cls = SpannerAsyncADKStore if is_async else SpannerSyncADKStore
    memory_store_cls = SpannerAsyncADKMemoryStore if is_async else SpannerSyncADKMemoryStore
    target_cls: Any = session_store_cls if store_kind == "session" else memory_store_cls

    spangres_cfg = spangres_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="adk-opts-pg",
        share_pool=False,
        extension_config={"adk": {option_key: option_value}},
    )
    with pytest.raises(ImproperConfigurationError, match=f"{option_key}.*spangres"):
        target_cls(spangres_cfg)

    blank_spangres_cfg = spangres_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="adk-blank-pg",
        share_pool=False,
        extension_config={"adk": {option_key: "  \t\n "}},
    )
    blank_store = target_cls(blank_spangres_cfg)
    blank_ddls = blank_store.ddl_statements() if store_kind == "session" else blank_store._build_memory_table_ddl()
    assert all("OPTIONS (" not in stmt for stmt in blank_ddls)

    gsql_cfg = gsql_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="adk-opts-gsql",
        share_pool=False,
        extension_config={"adk": {option_key: option_value}},
    )
    gsql_store = target_cls(gsql_cfg)
    gsql_ddls = gsql_store.ddl_statements() if store_kind == "session" else gsql_store._build_memory_table_ddl()
    if option_key == "session_table_options":
        assert f"OPTIONS ({option_value})" in gsql_ddls[0]
    elif option_key == "events_table_options":
        assert f"OPTIONS ({option_value})" in gsql_ddls[1]
    elif option_key == "memory_table_options":
        assert f"OPTIONS ({option_value})" in gsql_ddls[0]


def test_spanner_adk_ddl_builders_guard_spangres_options_directly() -> None:
    """Direct DDL builders raise ImproperConfigurationError when non-empty OPTIONS reach them on Spangres."""
    spangres_cfg = SpangresSyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="adk-direct-pg",
        share_pool=False,
    )
    with pytest.raises(ImproperConfigurationError, match="session_table_options.*spangres"):
        SpannerSyncADKStore._build_session_ddl(
            spangres_cfg,
            "adk_sessions",
            None,
            table_options="version_retention_period = '1d'",
        )
    with pytest.raises(ImproperConfigurationError, match="events_table_options.*spangres"):
        SpannerSyncADKStore._render_events_ddl(
            spangres_cfg,
            "adk_sessions",
            "adk_events",
            table_options="version_retention_period = '1d'",
        )
    with pytest.raises(ImproperConfigurationError, match="memory_table_options.*spangres"):
        SpannerSyncADKMemoryStore._memory_ddl_statements(
            spangres_cfg,
            "adk_memory",
            None,
            vector_dimensions=4,
            scann_num_leaves=100,
            scann_tree_depth=2,
            vector_distance_type="COSINE",
            use_fts=False,
            graph_name=None,
            table_options="version_retention_period = '1d'",
            ttl_days=None,
        )


@pytest.mark.parametrize(
    ("key", "bad_val"),
    [
        ("table_options", 123),
        ("index_options", True),
        ("table_options", ["opt"]),
    ],
)
def test_spanner_event_queue_rejects_invalid_ddl_option_types(key: str, bad_val: Any) -> None:
    """SpannerEventQueueStore rejects non-string table_options and index_options values."""
    bad_cfg = SpannerSyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="events-bad-db",
        share_pool=False,
        extension_config={"events": {key: bad_val}},
    )
    with pytest.raises(ImproperConfigurationError, match=key):
        SpannerEventQueueStore(bad_cfg)
