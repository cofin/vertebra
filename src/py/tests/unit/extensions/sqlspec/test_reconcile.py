"""Unit tests for Vertebra SQLSpec extension schema reconcilers and migration discovery."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pytest
from sqlspec.core import StatementConfig
from sqlspec.data_dictionary import VersionInfo
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.loaders import load_reconcile_callable, load_reconcile_downgrade_callable

from vertebra.extensions.sqlspec.adapters import (
    PostgresAsyncConfig,
    PostgresSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.oracle import reconcile as oracle_reconcile
from vertebra.extensions.sqlspec.adapters.postgres import reconcile as postgres_reconcile


class _RecordingBaseDataDictionary:
    def __init__(
        self,
        *,
        tables: list[dict[str, Any]] | None = None,
        indexes: list[dict[str, Any]] | None = None,
        columns: dict[str, list[dict[str, Any]]] | None = None,
        version: VersionInfo | None = None,
    ) -> None:
        self.tables: list[dict[str, Any]] = list(tables or [])
        self.indexes: list[dict[str, Any]] = list(indexes or [])
        self.columns: dict[str, list[dict[str, Any]]] = dict(columns or {})
        self.version = version or VersionInfo(23, 0, 0)
        self.calls: list[tuple[str, Any]] = []

    def _get_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append(("get_tables", schema))
        return list(self.tables)

    def _get_columns(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append(("get_columns", (table, schema)))
        return list(self.columns.get(table, []))

    def _get_indexes(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append(("get_indexes", (table, schema)))
        return list(self.indexes)

    def _get_version(self) -> VersionInfo:
        self.calls.append(("get_version", None))
        return self.version


class _RecordingMigrationDataDictionary(_RecordingBaseDataDictionary):
    def get_tables(self, _driver: Any, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_tables(schema)

    def get_columns(self, _driver: Any, table: str, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_columns(table, schema)

    def get_indexes(self, _driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_indexes(table, schema)

    def get_version(self, _driver: Any) -> VersionInfo:
        return self._get_version()


class _RecordingAsyncMigrationDataDictionary(_RecordingBaseDataDictionary):
    async def get_tables(self, _driver: Any, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_tables(schema)

    async def get_columns(self, _driver: Any, table: str, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_columns(table, schema)

    async def get_indexes(self, _driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_indexes(table, schema)

    async def get_version(self, _driver: Any) -> VersionInfo:
        return self._get_version()


class _RecordingSyncMigrationDriver(SyncDriverAdapterBase):
    def __init__(
        self,
        data_dictionary: _RecordingMigrationDataDictionary | None = None,
        *,
        select_rows: dict[str, list[Any]] | None = None,
        execute_error: Exception | None = None,
    ) -> None:
        super().__init__(connection=None, statement_config=StatementConfig())
        self._data_dictionary = data_dictionary or _RecordingMigrationDataDictionary()
        self.scripts: list[str] = []
        self.executed: list[tuple[str, Any]] = []
        self.selects: list[tuple[str, Any]] = []
        self._select_rows = dict(select_rows or {})
        self._execute_error = execute_error

    @property
    def data_dictionary(self) -> Any:
        return self._data_dictionary

    def begin(self) -> None:
        return None

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def dispatch_execute(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    def dispatch_special_handling(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        return None

    def handle_database_exceptions(self) -> Any:
        raise NotImplementedError

    def with_cursor(self, connection: Any) -> Any:
        _ = connection
        raise NotImplementedError

    def execute_script(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = (parameters, kwargs)
        self.scripts.append(str(sql_text))

    def execute(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        self.executed.append((str(sql_text), param_arg))
        if self._execute_error is not None:
            raise self._execute_error

    def select(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        sql_str = str(sql_text)
        self.selects.append((sql_str, param_arg))
        for marker, rows in self._select_rows.items():
            if marker in sql_str:
                return list(rows)
        return []


class _RecordingAsyncMigrationDriver(AsyncDriverAdapterBase):
    def __init__(
        self,
        data_dictionary: _RecordingAsyncMigrationDataDictionary | None = None,
        *,
        select_rows: dict[str, list[Any]] | None = None,
        execute_error: Exception | None = None,
    ) -> None:
        super().__init__(connection=None, statement_config=StatementConfig())
        self._data_dictionary = data_dictionary or _RecordingAsyncMigrationDataDictionary()
        self.scripts: list[str] = []
        self.executed: list[tuple[str, Any]] = []
        self.selects: list[tuple[str, Any]] = []
        self._select_rows = dict(select_rows or {})
        self._execute_error = execute_error

    @property
    def data_dictionary(self) -> Any:
        return self._data_dictionary

    async def begin(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def dispatch_execute(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    async def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    async def dispatch_special_handling(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        return None

    def handle_database_exceptions(self) -> Any:
        raise NotImplementedError

    def with_cursor(self, connection: Any) -> Any:
        _ = connection
        raise NotImplementedError

    async def execute_script(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = (parameters, kwargs)
        self.scripts.append(str(sql_text))

    async def execute(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        self.executed.append((str(sql_text), param_arg))
        if self._execute_error is not None:
            raise self._execute_error

    async def select(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        sql_str = str(sql_text)
        self.selects.append((sql_str, param_arg))
        for marker, rows in self._select_rows.items():
            if marker in sql_str:
                return list(rows)
        return []


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("engine", "is_async"),
    [
        ("postgres", False),
        ("postgres", True),
        ("oracle", False),
        ("oracle", True),
    ],
)
async def test_postgres_and_oracle_reconcile_roundtrip_sync_and_async(engine: str, is_async: bool) -> None:
    """Verify reconcile() and downgrade()/down() round-trips across Litestar, Events, and ADK."""
    reconciler = postgres_reconcile if engine == "postgres" else oracle_reconcile

    def _make_cfg(ext_cfg: dict[str, Any]) -> Any:
        if engine == "postgres":
            return (
                PostgresAsyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False, extension_config=ext_cfg)
                if is_async
                else PostgresSyncConfig(
                    dsn="postgresql://localhost:5432/app", share_pool=False, extension_config=ext_cfg
                )
            )
        return (
            OracleAsyncConfig(
                dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False, extension_config=ext_cfg
            )
            if is_async
            else OracleSyncConfig(
                dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False, extension_config=ext_cfg
            )
        )

    def _make_driver(
        dd: _RecordingMigrationDataDictionary | None = None,
        *,
        select_rows: dict[str, list[Any]] | None = None,
        execute_error: Exception | None = None,
    ) -> Any:
        if is_async:
            async_dd = _RecordingAsyncMigrationDataDictionary(
                tables=dd.tables if dd else None,
                indexes=dd.indexes if dd else None,
                columns=dd.columns if dd else None,
                version=dd.version if dd else None,
            )
            return _RecordingAsyncMigrationDriver(async_dd, select_rows=select_rows, execute_error=execute_error)
        return _RecordingSyncMigrationDriver(dd, select_rows=select_rows, execute_error=execute_error)

    async def _run(fn: Any, ctx: MigrationContext) -> None:
        res = fn(ctx)
        if is_async:
            assert res is not None
            await res
        else:
            assert res is None

    ls_cfg = _make_cfg({"litestar": {"session_table": "custom_sessions"}})
    ls_driver = _make_driver()
    await _run(reconciler.reconcile, MigrationContext(config=ls_cfg, driver=ls_driver))
    assert any("CREATE TABLE" in stmt and "custom_sessions" in stmt for stmt in ls_driver.scripts)
    assert any("expires_at" in stmt for stmt in ls_driver.scripts)

    ls_existing_dd = _RecordingMigrationDataDictionary(
        tables=[{"table_name": "custom_sessions"}],
        columns={
            "custom_sessions": [
                {"column_name": "session_id"},
                {"column_name": "data"},
                {"column_name": "expires_at"},
                {"column_name": "created_at"},
                {"column_name": "updated_at"},
            ]
        },
        indexes=[
            {
                "table_name": "custom_sessions",
                "index_name": ("idx_custom_sessions_expires_at" if engine == "postgres" else "idx_custom_sessions_exp"),
            }
        ],
    )
    ls_noop_driver = _make_driver(ls_existing_dd)
    await _run(reconciler.reconcile, MigrationContext(config=ls_cfg, driver=ls_noop_driver))
    assert ls_noop_driver.scripts == []

    await _run(reconciler.down, MigrationContext(config=ls_cfg, driver=ls_driver))
    assert any("DROP INDEX" in stmt for stmt in ls_driver.scripts)
    assert any("DROP TABLE" in stmt and "custom_sessions" in stmt for stmt in ls_driver.scripts)

    if engine == "postgres":
        notify_cfg = _make_cfg({"events": {"backend": "notify"}})
        notify_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=notify_cfg, driver=notify_driver))
        assert notify_driver.scripts == []

        ev_cfg = _make_cfg({"events": {"backend": "notify_queue", "queue_table": "vtb_events"}})
        ev_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=ev_cfg, driver=ev_driver))
        assert any("CREATE TABLE" in stmt and "vtb_events" in stmt for stmt in ev_driver.scripts)
        assert any("WHERE status = 'pending'" in stmt for stmt in ev_driver.scripts)
        await _run(reconciler.downgrade, MigrationContext(config=ev_cfg, driver=ev_driver))
        assert any("DROP TABLE" in stmt and "vtb_events" in stmt for stmt in ev_driver.scripts)
    else:
        aq_cfg = _make_cfg({"events": {"backend": "aq", "aq_queue": "vtb_aq_q"}})
        aq_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=aq_cfg, driver=aq_driver))
        assert any("CREATE TABLE" in stmt and "sqlspec_event_queue" in stmt for stmt in aq_driver.scripts)
        assert any("CREATE_QUEUE_TABLE" in sql_text for sql_text, _ in aq_driver.executed)
        assert any("CREATE_QUEUE(" in sql_text for sql_text, _ in aq_driver.executed)
        assert any("START_QUEUE(" in sql_text for sql_text, _ in aq_driver.executed)

        txq_cfg = _make_cfg({"events": {"backend": "txeventq", "aq_queue": "vtb_txq"}})
        txq_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=txq_cfg, driver=txq_driver))
        assert any("CREATE_TRANSACTIONAL_EVENT_QUEUE" in sql_text for sql_text, _ in txq_driver.executed)

        no_create_cfg = _make_cfg({"events": {"backend": "aq", "aq_queue": "vtb_aq_q", "create_schema": False}})
        existing_ev_dd = _RecordingMigrationDataDictionary(
            tables=[{"table_name": "sqlspec_event_queue"}],
            columns={
                "sqlspec_event_queue": [
                    {"column_name": "event_id"},
                    {"column_name": "channel"},
                    {"column_name": "payload_json"},
                    {"column_name": "metadata_json"},
                    {"column_name": "status"},
                    {"column_name": "available_at"},
                    {"column_name": "lease_expires_at"},
                    {"column_name": "attempts"},
                    {"column_name": "created_at"},
                ]
            },
            indexes=[{"table_name": "sqlspec_event_queue", "index_name": "idx_sqlspec_event_queue_ch_st"}],
        )
        with pytest.raises(MigrationError, match="create_schema=False"):
            await _run(
                reconciler.reconcile, MigrationContext(config=no_create_cfg, driver=_make_driver(existing_ev_dd))
            )

        priv_driver = _make_driver(execute_error=RuntimeError("ORA-01031: insufficient privileges"))
        with pytest.raises(MigrationError, match="DBMS_AQADM"):
            await _run(reconciler.reconcile, MigrationContext(config=aq_cfg, driver=priv_driver))

    adk_cfg = _make_cfg({"adk": {"enable_sessions": True, "enable_memory": True}})
    adk_driver = _make_driver()
    await _run(reconciler.reconcile, MigrationContext(config=adk_cfg, driver=adk_driver))
    assert any("adk_session" in stmt for stmt in adk_driver.scripts)
    assert any("adk_memory" in stmt for stmt in adk_driver.scripts)
    await _run(reconciler.downgrade, MigrationContext(config=adk_cfg, driver=adk_driver))
    drop_scripts = [stmt for stmt in adk_driver.scripts if "DROP TABLE" in stmt]
    assert len(drop_scripts) >= 6
    assert "adk_memory" in drop_scripts[0]


@pytest.mark.parametrize("engine", ["postgres", "oracle"])
def test_reconcile_module_isolation_and_error_semantics(engine: str) -> None:
    """Importing reconcile.py and running Litestar/Events never imports ADK stores or google.adk, and validates inputs."""
    cfg_cls_name = "PostgresSyncConfig" if engine == "postgres" else "OracleSyncConfig"
    dsn_literal = repr(
        "postgresql://localhost:5432/app" if engine == "postgres" else "oracle://scott:tiger@localhost:1521/FREEPDB1"
    )
    probe_script = (
        "import sys\n"
        f"import vertebra.extensions.sqlspec.adapters.{engine}.reconcile as rec\n"
        "from sqlspec.core import StatementConfig\n"
        "from sqlspec.driver import SyncDriverAdapterBase\n"
        "from sqlspec.migrations.context import MigrationContext\n"
        f"from vertebra.extensions.sqlspec.adapters.{engine} import {cfg_cls_name}\n"
        "assert 'google.adk' not in sys.modules\n"
        f"assert 'vertebra.extensions.sqlspec.adapters.{engine}.adk' not in sys.modules\n"
        "class _DD:\n"
        "    def get_tables(self, _d, *, schema=None): return []\n"
        "    def get_columns(self, _d, _t, *, schema=None): return []\n"
        "    def get_indexes(self, _d, *, table, schema=None): return []\n"
        "    def get_version(self, _d): return None\n"
        "class _Drv(SyncDriverAdapterBase):\n"
        "    def __init__(self):\n"
        "        super().__init__(connection=None, statement_config=StatementConfig())\n"
        "        self._dd = _DD()\n"
        "    @property\n"
        "    def data_dictionary(self): return self._dd\n"
        "    def begin(self): pass\n"
        "    def commit(self): pass\n"
        "    def rollback(self): pass\n"
        "    def dispatch_execute(self, _c, _s): raise NotImplementedError\n"
        "    def dispatch_execute_many(self, _c, _s): raise NotImplementedError\n"
        "    def dispatch_special_handling(self, _c, _s): return None\n"
        "    def handle_database_exceptions(self): raise NotImplementedError\n"
        "    def with_cursor(self, _c): raise NotImplementedError\n"
        "    def execute_script(self, _s): pass\n"
        "    def execute(self, _s, _p=None): pass\n"
        "    def select(self, _s, _p=None): return []\n"
        f"cfg = {cfg_cls_name}(dsn={dsn_literal}, share_pool=False, extension_config={{'litestar': {{}}, 'events': {{'backend': 'poll_queue'}}}})\n"
        "rec.reconcile(MigrationContext(config=cfg, driver=_Drv()))\n"
        "assert 'google.adk' not in sys.modules\n"
        f"assert 'vertebra.extensions.sqlspec.adapters.{engine}.adk' not in sys.modules\n"
        "print('ISOLATED_OK')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe_script],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "ISOLATED_OK" in proc.stdout

    reconciler = postgres_reconcile if engine == "postgres" else oracle_reconcile
    sync_driver = _RecordingSyncMigrationDriver()
    async_driver = _RecordingAsyncMigrationDriver()

    with pytest.raises(MigrationError, match="context.config"):
        reconciler.reconcile(MigrationContext(config=None, driver=cast("Any", sync_driver)))

    sync_cfg: Any = (
        PostgresSyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
        if engine == "postgres"
        else OracleSyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    )
    async_cfg: Any = (
        PostgresAsyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
        if engine == "postgres"
        else OracleAsyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    )

    with pytest.raises(MigrationError, match="context.driver"):
        reconciler.reconcile(MigrationContext(config=sync_cfg, driver=None))

    with pytest.raises(MigrationError, match="sync-async mismatch"):
        reconciler.reconcile(MigrationContext(config=sync_cfg, driver=cast("Any", async_driver)))

    with pytest.raises(MigrationError, match="sync-async mismatch"):
        reconciler.reconcile(MigrationContext(config=async_cfg, driver=cast("Any", sync_driver)))

    with pytest.raises(MigrationError, match="migration_mode"):
        reconciler.reconcile(
            MigrationContext(
                config=sync_cfg,
                driver=cast("Any", sync_driver),
                extension_config={"litestar": {"migration_mode": "invalid_mode"}},
            )
        )


@pytest.mark.parametrize(
    ("engine", "use_path_spec"),
    [
        ("postgres", False),
        ("postgres", True),
        ("oracle", False),
        ("oracle", True),
    ],
)
def test_postgres_and_oracle_add_extension_migrations_discovery(engine: str, use_path_spec: bool) -> None:
    """Verify add_extension_migrations discovers and executes adapter reconcile.py for vertebra_* adapters."""
    reconcile_mod = postgres_reconcile if engine == "postgres" else oracle_reconcile
    assert reconcile_mod.__file__ is not None
    spec: str | Path = (
        Path(reconcile_mod.__file__).parent if use_path_spec else f"vertebra.extensions.sqlspec:adapters/{engine}"
    )
    cfg: Any = (
        PostgresSyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
        if engine == "postgres"
        else OracleSyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    )
    cfg.add_extension_migrations("litestar", spec, settings={"session_table": "discovered_sessions"})
    cfg.add_extension_migrations("events", spec, settings={"backend": "poll_queue", "queue_table": "discovered_events"})

    commands = cfg.get_migration_commands()
    reconciler_names = [desc.name for desc in commands.extension_reconcilers]
    assert reconciler_names == ["litestar", "events"]

    driver = _RecordingSyncMigrationDriver()
    for desc in commands.extension_reconcilers:
        up_fn = load_reconcile_callable(desc.module_path, extension_name=desc.name)
        down_fn = load_reconcile_downgrade_callable(desc.module_path, extension_name=desc.name)
        assert callable(down_fn)
        ctx = MigrationContext.from_config(cfg)
        ctx.driver = cast("Any", driver)
        ctx.extension_config = dict(cfg.extension_config[desc.name])
        assert up_fn(ctx) is None
        assert down_fn(ctx) is None

    assert any("discovered_sessions" in stmt for stmt in driver.scripts)
    assert any("discovered_events" in stmt for stmt in driver.scripts)
