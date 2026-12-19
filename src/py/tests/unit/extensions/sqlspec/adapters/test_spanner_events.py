"""Unit tests for Vertebra SQLSpec Spanner event, reconcile, and migration stores."""

import asyncio
import re
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal

import pytest
from sqlspec.core import ParameterStyle
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import SyncMigrationRunner

from tests.unit.db.adapters.spanner._doubles import FakeAsyncSpannerClient
from tests.unit.extensions.sqlspec.adapters._doubles import StoreFakeSpannerClient
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig, SyncSpannerDriver
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpangresAsyncConfig,
    SpangresSyncConfig,
    SpannerAsyncConfig,
    SpannerEventQueueStore,
    SpannerEventsConfig,
    SpannerLitestarStore,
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


def test_spanner_sync_stores_kv_and_event_queue() -> None:
    """Verify synchronous SQLSpec Spanner KV Store and EventQueue stores."""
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
        connection_instance=core_driver,
        extension_config={
            "events": {"cleanup_on_ack": False},
        },
    )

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


async def test_spanner_async_config_and_async_stores() -> None:
    """Verify SpannerAsyncConfig and async KV Store and EventQueue SQLSpec Spanner stores."""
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
        connection_instance=core_driver,
    )
    async with config.provide_session(transaction=False) as autocommit_session:
        assert autocommit_session.is_read_only is False
    async with config.provide_session(transaction=False, read_only=True) as ro_session:
        assert ro_session.is_read_only is True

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


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_spanner_reconcile_and_downgrade_litestar_events(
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
            "DROP INDEX IF EXISTS idx_vtb_sessions_expires_at",
            "DROP TABLE IF EXISTS vtb_sessions",
        ]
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
            (
                "CREATE TABLE vtb_sessions ("
                "shard_id INT64 NOT NULL, "
                "session_id STRING(256) NOT NULL, "
                "data BYTES(MAX) NOT NULL"
                ") PRIMARY KEY (shard_id, session_id)"
            )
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
