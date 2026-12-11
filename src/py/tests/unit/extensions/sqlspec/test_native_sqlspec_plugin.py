"""Unit tests for native SQLSpecPlugin lifecycle, DI v3 providers, transactions, and Litestar isolation."""

from __future__ import annotations

import inspect
import logging
import sqlite3
import subprocess
import sys
import types
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Annotated, Any, cast

import pytest
from click.testing import CliRunner
from sqlspec import SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig, AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.config import AsyncDatabaseConfig, NoPoolSyncConfig, SyncDatabaseConfig

from vertebra._vertebra import Request, Response
from vertebra.cli import cli as root_cli
from vertebra.cli.plugin_registry import VertebraExtensionGroup
from vertebra.db.adapters.sqlite import SyncSQLiteDriver
from vertebra.extensions.alchemy import AlchemyPlugin, AsyncAlchemyConfig
from vertebra.extensions.alchemy.cli import db_group
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
)
from vertebra.extensions.sqlspec.cli import get_sqlspec_plugin, register_sqlspec_cli, sqlspec_group
from vertebra.extensions.sqlspec.native import SQLSpecPlugin
from vertebra.extensions.sqlspec.plugin import ProxyAsyncConfig
from vertebra.framework._app import Vertebra
from vertebra.framework._plugins import CLIPluginProtocol, InitPluginProtocol
from vertebra.framework.di import Dependency, DIContext, NamedDependency, TypeDependency
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator
    from pathlib import Path


class _DummyNoPoolTarget:
    """Minimal wrapped target lacking ``create_pool`` for ``ProxyAsyncConfig`` lifespan testing."""

    bind_key = "proxied"
    extension_config: dict[str, Any] = {}
    statement_config: Any = None
    driver_type: Any = Any
    connection_type: Any = Any


class _NoTransactionSyncConfig(NoPoolSyncConfig[Any, Any]):
    """Minimal non-transactional sync config for testing ``supports_transactions=False`` rules."""

    supports_transactions = False
    connection_type = Any
    driver_type = Any

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield object()

    @contextmanager
    def provide_session(self, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield object()


class _FailingSyncSession:
    """Sync session double whose ``commit`` and ``rollback`` both raise to test fallback logging."""

    def __init__(self, commit_exc: Exception, rollback_exc: Exception) -> None:
        self._commit_exc = commit_exc
        self._rollback_exc = rollback_exc
        self.connection = object()
        self.commit_called = False
        self.rollback_called = False

    def commit(self) -> None:
        self.commit_called = True
        raise self._commit_exc

    def rollback(self) -> None:
        self.rollback_called = True
        raise self._rollback_exc


class _FailingSyncConfig(SyncDatabaseConfig[Any, Any, Any]):
    """Sync config yielding a failing session and recording context exit."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = Any
    driver_type = Any

    def __init__(self, session: _FailingSyncSession) -> None:
        super().__init__(bind_key="failing_sync")
        self.session = session
        self.exited = False
        self.exit_exc_type: type[BaseException] | None = None

    def _create_pool(self) -> Any:
        return None

    def _close_pool(self) -> None:
        return None

    def create_connection(self) -> Any:
        return self.session.connection

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield self.session.connection

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        cfg = self

        class _Ctx:
            def __enter__(self) -> _FailingSyncSession:
                return cfg.session

            def __exit__(
                self,
                exc_type: type[BaseException] | None,
                exc_val: BaseException | None,
                exc_tb: Any,
            ) -> None:
                cfg.exited = True
                cfg.exit_exc_type = exc_type

        return _Ctx()


class _FailingAsyncSession:
    """Async session double whose ``commit`` and ``rollback`` both raise to test fallback logging."""

    def __init__(self, commit_exc: Exception, rollback_exc: Exception) -> None:
        self._commit_exc = commit_exc
        self._rollback_exc = rollback_exc
        self.connection = object()
        self.commit_called = False
        self.rollback_called = False

    async def commit(self) -> None:
        self.commit_called = True
        raise self._commit_exc

    async def rollback(self) -> None:
        self.rollback_called = True
        raise self._rollback_exc


class _FailingAsyncConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Async config yielding a failing async session and recording context exit."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = Any
    driver_type = Any

    def __init__(self, session: _FailingAsyncSession) -> None:
        super().__init__(bind_key="failing_async")
        self.session = session
        self.exited = False
        self.exit_exc_type: type[BaseException] | None = None

    async def _create_pool(self) -> Any:
        return None

    async def _close_pool(self) -> None:
        return None

    async def create_connection(self) -> Any:
        return self.session.connection

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
        yield self.session.connection

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        cfg = self

        class _AsyncCtx:
            async def __aenter__(self) -> _FailingAsyncSession:
                return cfg.session

            async def __aexit__(
                self,
                exc_type: type[BaseException] | None,
                exc_val: BaseException | None,
                exc_tb: Any,
            ) -> None:
                cfg.exited = True
                cfg.exit_exc_type = exc_type

        return _AsyncCtx()


def test_plugin_protocols_and_construction_modes() -> None:
    """Verify protocol conformance and single, multi-config, and SQLSpec container construction."""
    single_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    single_plugin = SQLSpecPlugin(single_cfg)
    assert isinstance(single_plugin, InitPluginProtocol)
    assert isinstance(single_plugin, CLIPluginProtocol)
    assert single_plugin.config == (single_cfg,)
    assert isinstance(single_plugin.sqlspec, SQLSpec)

    multi_sync = SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="primary")
    multi_async = SQLiteAsyncConfig(path=":memory:", share_pool=False, bind_key="analytics")
    multi_plugin = SQLSpecPlugin([multi_sync, multi_async])
    assert multi_plugin.config == (multi_sync, multi_async)
    assert len(multi_plugin.sqlspec.configs) == 2

    container = SQLSpec()
    c1 = container.add_config(SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="default"))
    c2 = container.add_config(SQLiteAsyncConfig(path=":memory:", share_pool=False, bind_key="reporting"))
    container_plugin = SQLSpecPlugin(container)
    assert container_plugin.sqlspec is container
    assert container_plugin.config == (c1, c2)


@pytest.mark.parametrize(
    ("bad_input", "match"),
    [
        ([], "at least one database configuration"),
        (SQLSpec(), "at least one database configuration"),
        (object(), "Expected SyncDatabaseConfig"),
        ("not-a-config", "Expected SyncDatabaseConfig"),
        (
            [
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="default"),
                SQLiteSyncConfig(
                    path=":memory:",
                    share_pool=False,
                    bind_key="other",
                    extension_config={"vertebra": {"session_key": "db_session"}},
                ),
            ],
            "session_key",
        ),
        (
            [
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="default"),
                SQLiteSyncConfig(
                    path=":memory:",
                    share_pool=False,
                    bind_key="other",
                    extension_config={"vertebra": {"connection_key": "db_connection"}},
                ),
            ],
            "connection_key",
        ),
        (
            [
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="default"),
                SQLiteSyncConfig(
                    path=":memory:",
                    share_pool=False,
                    bind_key="other",
                    extension_config={"vertebra": {"pool_key": "db_pool"}},
                ),
            ],
            "pool_key",
        ),
        (
            SQLiteSyncConfig(
                path=":memory:",
                share_pool=False,
                extension_config={"vertebra": {"commit_mode": "invalid_mode"}},
            ),
            "Invalid commit_mode",
        ),
        (
            SQLiteSyncConfig(
                path=":memory:",
                share_pool=False,
                extension_config={
                    "vertebra": {
                        "extra_commit_statuses": {201, 418},
                        "extra_rollback_statuses": {418},
                    }
                },
            ),
            "cannot share status codes",
        ),
        (
            SQLiteSyncConfig(
                path=":memory:",
                share_pool=False,
                extension_config={"vertebra": {"extra_commit_statuses": 418}},
            ),
            "extra_commit_statuses",
        ),
        (
            SQLiteSyncConfig(
                path=":memory:",
                share_pool=False,
                extension_config={"vertebra": {"extra_rollback_statuses": {True}}},
            ),
            "extra_rollback_statuses",
        ),
        (
            _NoTransactionSyncConfig(
                bind_key="notx",
                extension_config={"vertebra": {"commit_mode": "autocommit"}},
            ),
            "does not support transactions",
        ),
    ],
)
def test_plugin_rejects_invalid_configurations(bad_input: Any, match: str) -> None:
    """Verify invalid inputs, key collisions, commit modes, and overlapping statuses raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match=match):
        SQLSpecPlugin(bad_input)


def test_extension_config_vertebra_overrides_litestar_per_key() -> None:
    """Verify ``extension_config['vertebra']`` overrides ``extension_config['litestar']`` per key while inheriting unset keys."""
    cfg = SQLiteSyncConfig(
        path=":memory:",
        share_pool=False,
        bind_key="catalog",
        extension_config={
            "litestar": {
                "session_key": "ls_session",
                "connection_key": "ls_conn",
                "commit_mode": "manual",
                "extra_commit_statuses": {418},
                "extra_rollback_statuses": {202},
            },
            "vertebra": {
                "session_key": "vtb_session",
                "commit_mode": "autocommit_include_redirect",
            },
        },
    )
    plugin = SQLSpecPlugin(cfg)
    binding = plugin._bindings[0]
    assert binding.session_key == "vtb_session"
    assert binding.connection_key == "ls_conn"
    assert binding.pool_key == "catalog_pool"
    assert binding.commit_mode == "autocommit_include_redirect"
    assert binding.extra_commit_statuses == frozenset({418})
    assert binding.extra_rollback_statuses == frozenset({202})
    assert binding.should_commit(200) is True
    assert binding.should_commit(302) is True
    assert binding.should_commit(418) is True
    assert binding.should_commit(202) is False
    assert binding.should_commit(400) is False

    disabled_cfg = SQLiteSyncConfig(
        path=":memory:",
        share_pool=False,
        bind_key="bg",
        extension_config={"vertebra": {"disable_di": True}},
    )
    disabled_plugin = SQLSpecPlugin(disabled_cfg)
    assert disabled_plugin._bindings[0].disable_di is True
    assert disabled_plugin._bindings[0].manage_lifespan is False
    app = Vertebra(plugins=[disabled_plugin])
    assert "bg_session" not in app.dependency_registry.providers
    assert "bg_connection" not in app.dependency_registry.providers


@pytest.mark.anyio
async def test_distinct_async_driver_types_inject_by_type(tmp_path: Path) -> None:
    """Verify two async configs with distinct driver types both inject by type and commit on HTTP 200."""
    primary_cfg = SQLiteAsyncConfig(path=str(tmp_path / "primary.db"), share_pool=False, bind_key="primary")
    analytics_cfg = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "analytics.db")},
        bind_key="analytics",
    )
    plugin = SQLSpecPlugin([primary_cfg, analytics_cfg])
    app = Vertebra(plugins=[plugin])

    @app.post("/write")
    async def write(
        primary: TypeDependency[SQLiteAsyncDriver],
        analytics: TypeDependency[AiosqliteDriver],
        db_session: NamedDependency[Any],
        analytics_session: NamedDependency[Any],
    ) -> dict[str, bool]:
        await primary.begin()
        await primary.execute("INSERT INTO items (name) VALUES (?)", ("primary_row",))
        await analytics.execute("INSERT INTO items (name) VALUES (?)", ("analytics_row",))
        return {"primary": primary is db_session, "analytics": analytics is analytics_session}

    async with AsyncTestClient(app) as client:
        async with primary_cfg.provide_session() as setup:
            await setup.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await setup.commit()
        async with analytics_cfg.provide_session() as setup:
            await setup.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await setup.commit()

        resp = await client.post("/write")
        assert resp.status_code == 200
        assert resp.json() == {"primary": True, "analytics": True}

        async with primary_cfg.provide_session() as verify:
            assert [row["name"] for row in await verify.select("SELECT name FROM items")] == ["primary_row"]
        async with analytics_cfg.provide_session() as verify:
            assert [row["name"] for row in await verify.select("SELECT name FROM items")] == ["analytics_row"]


@pytest.mark.anyio
async def test_shared_driver_type_keys_default_binding_only() -> None:
    """Verify a driver type held by two configs injects by type only for the default binding."""
    default_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False, bind_key="default")
    analytics_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False, bind_key="analytics")
    app = Vertebra(plugins=[SQLSpecPlugin([analytics_cfg, default_cfg])])

    @app.get("/which")
    async def which(
        typed: TypeDependency[SQLiteAsyncDriver],
        db_session: NamedDependency[Any],
        analytics_session: NamedDependency[Any],
    ) -> dict[str, bool]:
        return {"default": typed is db_session, "analytics": typed is analytics_session}

    async with AsyncTestClient(app) as client:
        resp = await client.get("/which")
        assert resp.status_code == 200
        assert resp.json() == {"default": True, "analytics": False}


def test_sync_and_async_driver_types_inject_by_type() -> None:
    """Verify sync and async configs each keep their driver type key."""
    sync_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="primary")
    async_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False, bind_key="analytics")
    app = Vertebra(plugins=[SQLSpecPlugin([sync_cfg, async_cfg])])

    @app.get("/both")
    async def both(
        sync_typed: TypeDependency[SQLiteSyncDriver],
        async_typed: TypeDependency[SQLiteAsyncDriver],
        db_session: NamedDependency[Any],
        analytics_session: NamedDependency[Any],
    ) -> dict[str, bool]:
        return {"sync": sync_typed is db_session, "async": async_typed is analytics_session}

    with SyncTestClient(app) as client:
        resp = client.get("/both")
        assert resp.status_code == 200
        assert resp.json() == {"sync": True, "async": True}


@pytest.mark.parametrize("use_native_driver", [True, False])
def test_sync_http_di_transactions_direct_submit_and_shutdown(use_native_driver: bool) -> None:
    """Verify sync HTTP DI, commit/rollback semantics, direct submit, and pool shutdown across native and upstream SQLite."""
    cfg: SyncDatabaseConfig[Any, Any, Any] = (
        SQLiteSyncConfig(path=":memory:", share_pool=False) if use_native_driver else SqliteConfig()
    )
    driver_cls: type[Any] = SQLiteSyncDriver if use_native_driver else SqliteDriver
    conn_cls: type[Any] = SyncSQLiteDriver if use_native_driver else sqlite3.Connection
    plugin = SQLSpecPlugin(cfg)
    app = Vertebra(plugins=[plugin])

    assert app.state["sqlspec"] is plugin.sqlspec
    assert app.state["sqlspec_plugin"] is plugin

    direct_hooks = [getattr(hook, "on_direct_submit", None) for hook in app._before_send]
    assert any(callable(fn) and not inspect.iscoroutinefunction(fn) for fn in direct_hooks)

    @app.get("/check-di")
    def check_di(
        db_session: NamedDependency[Any],
        typed_session: Annotated[Any, Dependency(key=driver_cls)],
        db_connection: NamedDependency[Any],
        typed_conn: Annotated[Any, Dependency(key=conn_cls)],
        db_pool: NamedDependency[Any],
        sqlspec_reg: TypeDependency[SQLSpec],
    ) -> dict[str, bool]:
        return {
            "same_session": db_session is typed_session,
            "same_connection": db_session.connection is db_connection and db_connection is typed_conn,
            "has_pool": db_pool is not None,
            "same_sqlspec": sqlspec_reg is plugin.sqlspec,
        }

    @app.post("/items-ok", status_code=201)
    def insert_ok(db_session: NamedDependency[Any]) -> dict[str, str]:
        if use_native_driver:
            db_session.begin()
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("committed",))
        return {"status": "ok"}

    @app.post("/items-400")
    def insert_400(db_session: NamedDependency[Any]) -> Response:
        if use_native_driver:
            db_session.begin()
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_back_400",))
        return Response(status=400, body=b'{"error":"bad"}', headers=[("content-type", "application/json")])

    @app.post("/items-500")
    def insert_500(db_session: NamedDependency[Any]) -> Response:
        if use_native_driver:
            db_session.begin()
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_back_500",))
        return Response(status=500, body=b'{"error":"fail"}', headers=[("content-type", "application/json")])

    @app.post("/items-exc")
    def insert_exc(db_session: NamedDependency[Any]) -> dict[str, str]:
        if use_native_driver:
            db_session.begin()
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_back_exc",))
        raise RuntimeError("boom")

    @app.post("/items-direct-200")
    def insert_direct_200(db_session: NamedDependency[Any]) -> tuple[int, dict[str, str], bytes]:
        if use_native_driver:
            db_session.begin()
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("direct_200",))
        return (200, {"content-type": "text/plain"}, b"ok")

    @app.post("/items-direct-500")
    def insert_direct_500(db_session: NamedDependency[Any]) -> tuple[int, dict[str, str], bytes]:
        if use_native_driver:
            db_session.begin()
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("direct_500",))
        return (500, {"content-type": "text/plain"}, b"err")

    @app.get("/items")
    def list_items(db_session: NamedDependency[Any]) -> list[str]:
        rows = db_session.select("SELECT name FROM items ORDER BY name")
        return [str(row["name"]) for row in rows]

    with SyncTestClient(app, raise_server_exceptions=False) as client:
        assert "db_pool" in app.state
        with cfg.provide_session() as setup_session:
            setup_session.execute("CREATE TABLE items (name TEXT NOT NULL)")
            setup_session.commit()

        di_resp = client.get("/check-di")
        assert di_resp.status_code == 200
        assert di_resp.json() == {
            "same_session": True,
            "same_connection": True,
            "has_pool": True,
            "same_sqlspec": True,
        }

        assert client.post("/items-ok").status_code == 201
        assert client.post("/items-400").status_code == 400
        assert client.post("/items-500").status_code == 500
        assert client.post("/items-exc").status_code == 500
        assert client.post("/items-direct-200").status_code == 200
        assert client.post("/items-direct-500").status_code == 500

        listed = client.get("/items")
        assert listed.status_code == 200
        assert listed.json() == ["committed", "direct_200"]
        assert not any(bucket for bucket in plugin._active_sessions)

    assert "db_pool" not in app.state
    assert cfg.connection_instance is None


@pytest.mark.anyio
@pytest.mark.parametrize("use_native_driver", [True, False])
async def test_async_http_di_transactions_direct_submit_and_shutdown(use_native_driver: bool) -> None:
    """Verify async HTTP DI, commit/rollback semantics, direct submit, and pool shutdown across native and upstream SQLite."""
    cfg: AsyncDatabaseConfig[Any, Any, Any] = (
        SQLiteAsyncConfig(path=":memory:", share_pool=False) if use_native_driver else AiosqliteConfig()
    )
    driver_cls: type[Any] = SQLiteAsyncDriver if use_native_driver else AiosqliteDriver
    plugin = SQLSpecPlugin(cfg)
    app = Vertebra(plugins=[plugin])

    direct_hooks = [getattr(hook, "on_direct_submit", None) for hook in app._before_send]
    assert any(inspect.iscoroutinefunction(fn) for fn in direct_hooks)

    @app.get("/check-di")
    async def check_di(
        db_session: NamedDependency[Any],
        typed_session: Annotated[Any, Dependency(key=driver_cls)],
        db_connection: NamedDependency[Any],
        db_pool: NamedDependency[Any],
        sqlspec_reg: TypeDependency[SQLSpec],
    ) -> dict[str, bool]:
        return {
            "same_session": db_session is typed_session,
            "same_connection": db_session.connection is db_connection,
            "has_pool": db_pool is not None,
            "same_sqlspec": sqlspec_reg is plugin.sqlspec,
        }

    @app.post("/items-ok", status_code=201)
    async def insert_ok(db_session: NamedDependency[Any]) -> dict[str, str]:
        if use_native_driver:
            await db_session.begin()
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("committed",))
        return {"status": "ok"}

    @app.post("/items-400")
    async def insert_400(db_session: NamedDependency[Any]) -> Response:
        if use_native_driver:
            await db_session.begin()
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_back_400",))
        return Response(status=400, body=b'{"error":"bad"}', headers=[("content-type", "application/json")])

    @app.post("/items-500")
    async def insert_500(db_session: NamedDependency[Any]) -> Response:
        if use_native_driver:
            await db_session.begin()
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_back_500",))
        return Response(status=500, body=b'{"error":"fail"}', headers=[("content-type", "application/json")])

    @app.post("/items-exc")
    async def insert_exc(db_session: NamedDependency[Any]) -> dict[str, str]:
        if use_native_driver:
            await db_session.begin()
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_back_exc",))
        raise RuntimeError("boom")

    @app.post("/items-direct-200")
    async def insert_direct_200(db_session: NamedDependency[Any]) -> tuple[int, dict[str, str], bytes]:
        if use_native_driver:
            await db_session.begin()
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("direct_200",))
        return (200, {"content-type": "text/plain"}, b"ok")

    @app.post("/items-direct-500")
    async def insert_direct_500(db_session: NamedDependency[Any]) -> tuple[int, dict[str, str], bytes]:
        if use_native_driver:
            await db_session.begin()
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("direct_500",))
        return (500, {"content-type": "text/plain"}, b"err")

    @app.get("/items")
    async def list_items(db_session: NamedDependency[Any]) -> list[str]:
        rows = await db_session.select("SELECT name FROM items ORDER BY name")
        return [str(row["name"]) for row in rows]

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        assert "db_pool" in app.state
        async with cfg.provide_session() as setup_session:
            await setup_session.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await setup_session.commit()

        di_resp = await client.get("/check-di")
        assert di_resp.status_code == 200
        assert di_resp.json() == {
            "same_session": True,
            "same_connection": True,
            "has_pool": True,
            "same_sqlspec": True,
        }

        assert (await client.post("/items-ok")).status_code == 201
        assert (await client.post("/items-400")).status_code == 400
        assert (await client.post("/items-500")).status_code == 500
        assert (await client.post("/items-exc")).status_code == 500
        assert (await client.post("/items-direct-200")).status_code == 200
        assert (await client.post("/items-direct-500")).status_code == 500

        listed = await client.get("/items")
        assert listed.status_code == 200
        assert listed.json() == ["committed", "direct_200"]
        assert not any(bucket for bucket in plugin._active_sessions)

    assert "db_pool" not in app.state
    assert cfg.connection_instance is None


@pytest.mark.anyio
async def test_commit_mode_redirect_and_async_manual_semantics() -> None:
    """Verify ``autocommit_include_redirect`` commits on 302 and async ``manual`` rolls back unless committed."""
    redirect_cfg = AiosqliteConfig(
        extension_config={"vertebra": {"commit_mode": "autocommit_include_redirect"}},
    )
    redirect_app = Vertebra(plugins=[SQLSpecPlugin(redirect_cfg)])

    @redirect_app.post("/redirect-write")
    async def redirect_write(db_session: NamedDependency[AiosqliteDriver]) -> Response:
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("redir_302",))
        return Response(status=302, body=b"", headers=[("location", "/done")])

    async with AsyncTestClient(redirect_app) as client:
        async with redirect_cfg.provide_session() as setup_session:
            await setup_session.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await setup_session.commit()
        resp = await client.post("/redirect-write")
        assert resp.status_code == 302
        async with redirect_cfg.provide_session() as verify_session:
            rows = await verify_session.select("SELECT name FROM items")
            assert [row["name"] for row in rows] == ["redir_302"]

    manual_cfg = AiosqliteConfig(
        extension_config={"vertebra": {"commit_mode": "manual"}},
    )
    manual_app = Vertebra(plugins=[SQLSpecPlugin(manual_cfg)])

    @manual_app.post("/manual-uncommitted")
    async def manual_uncommitted(db_session: NamedDependency[AiosqliteDriver]) -> dict[str, str]:
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("uncommitted",))
        return {"ok": "yes"}

    @manual_app.post("/manual-committed")
    async def manual_committed(db_session: NamedDependency[AiosqliteDriver]) -> dict[str, str]:
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("explicit_commit",))
        await db_session.commit()
        return {"ok": "yes"}

    async with AsyncTestClient(manual_app) as client:
        async with manual_cfg.provide_session() as setup_session:
            await setup_session.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await setup_session.commit()
        assert (await client.post("/manual-uncommitted")).status_code == 200
        assert (await client.post("/manual-committed")).status_code == 200
        async with manual_cfg.provide_session() as verify_session:
            rows = await verify_session.select("SELECT name FROM items ORDER BY name")
            assert [row["name"] for row in rows] == ["explicit_commit"]


def test_sync_manual_commit_mode_and_redirect_semantics() -> None:
    """Verify sync ``manual`` rolls back uncommitted writes and sync ``autocommit_include_redirect`` commits 302."""
    manual_cfg = SqliteConfig(
        extension_config={"vertebra": {"commit_mode": "manual"}},
    )
    manual_app = Vertebra(plugins=[SQLSpecPlugin(manual_cfg)])

    @manual_app.post("/manual-uncommitted")
    def manual_uncommitted(db_session: NamedDependency[SqliteDriver]) -> dict[str, str]:
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("uncommitted",))
        return {"ok": "yes"}

    @manual_app.post("/manual-committed")
    def manual_committed(db_session: NamedDependency[SqliteDriver]) -> dict[str, str]:
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("explicit_commit",))
        db_session.commit()
        return {"ok": "yes"}

    with SyncTestClient(manual_app) as client:
        with manual_cfg.provide_session() as setup_session:
            setup_session.execute("CREATE TABLE items (name TEXT NOT NULL)")
            setup_session.commit()
        assert client.post("/manual-uncommitted").status_code == 200
        assert client.post("/manual-committed").status_code == 200
        with manual_cfg.provide_session() as verify_session:
            rows = verify_session.select("SELECT name FROM items ORDER BY name")
            assert [row["name"] for row in rows] == ["explicit_commit"]

    redirect_cfg = SqliteConfig(
        extension_config={"vertebra": {"commit_mode": "autocommit_include_redirect"}},
    )
    redirect_app = Vertebra(plugins=[SQLSpecPlugin(redirect_cfg)])

    @redirect_app.post("/redirect-write")
    def redirect_write(db_session: NamedDependency[SqliteDriver]) -> Response:
        db_session.execute("INSERT INTO items (name) VALUES (?)", ("sync_redir_302",))
        return Response(status=302, body=b"", headers=[("location", "/done")])

    with SyncTestClient(redirect_app) as client:
        with redirect_cfg.provide_session() as setup_session:
            setup_session.execute("CREATE TABLE items (name TEXT NOT NULL)")
            setup_session.commit()
        assert client.post("/redirect-write").status_code == 302
        with redirect_cfg.provide_session() as verify_session:
            rows = verify_session.select("SELECT name FROM items")
            assert [row["name"] for row in rows] == ["sync_redir_302"]


@pytest.mark.anyio
async def test_non_http_dicontext_sync_and_async_lifecycle() -> None:
    """Verify non-HTTP ``DIContext('request')`` commits on clean exit and rolls back on exception."""
    async_cfg = AiosqliteConfig(bind_key="async_db")
    sync_cfg = SqliteConfig(bind_key="sync_db")
    plugin = SQLSpecPlugin([async_cfg, sync_cfg])
    app = Vertebra(plugins=[plugin])
    await app.startup()
    try:
        async with async_cfg.provide_session() as s:
            await s.execute("CREATE TABLE notes (body TEXT NOT NULL)")
            await s.commit()
        with sync_cfg.provide_session() as s:
            s.execute("CREATE TABLE notes (body TEXT NOT NULL)")
            s.commit()

        async with DIContext(
            app.dependency_registry,
            "request",
            parent=app.dependency_context,
            allow_lazy_seeds=True,
        ) as req_ctx:
            a_session = await req_ctx.solve("async_db_session")
            s_session = await req_ctx.solve("sync_db_session")
            await a_session.execute("INSERT INTO notes (body) VALUES (?)", ("async_ok",))
            s_session.execute("INSERT INTO notes (body) VALUES (?)", ("sync_ok",))

        with pytest.raises(RuntimeError, match="worker failure"):
            async with DIContext(
                app.dependency_registry,
                "request",
                parent=app.dependency_context,
                allow_lazy_seeds=True,
            ) as req_ctx:
                a_session = await req_ctx.solve("async_db_session")
                s_session = await req_ctx.solve("sync_db_session")
                await a_session.execute("INSERT INTO notes (body) VALUES (?)", ("async_rollback",))
                s_session.execute("INSERT INTO notes (body) VALUES (?)", ("sync_rollback",))
                raise RuntimeError("worker failure")

        async with async_cfg.provide_session() as s:
            assert [row["body"] for row in await s.select("SELECT body FROM notes")] == ["async_ok"]
        with sync_cfg.provide_session() as s:
            assert [row["body"] for row in s.select("SELECT body FROM notes")] == ["sync_ok"]
        assert not any(bucket for bucket in plugin._active_sessions)
    finally:
        await app.shutdown()


@pytest.mark.anyio
async def test_proxy_async_config_without_create_pool_startup_and_shutdown() -> None:
    """Verify ``ProxyAsyncConfig`` whose sync ``create_pool()`` returns ``None`` completes lifespan cleanly."""
    proxy = ProxyAsyncConfig(_DummyNoPoolTarget())
    plugin = SQLSpecPlugin(proxy)
    app = Vertebra(plugins=[plugin])

    await app.startup()
    try:
        assert "proxied_pool" not in app.state
    finally:
        await app.shutdown()
    assert "proxied_pool" not in app.state


@pytest.mark.anyio
async def test_commit_failure_logs_secondary_rollback_error_and_exits_context(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify commit failure attempts rollback, logs secondary rollback failure, re-raises commit error, and exits context."""
    sync_commit_err = RuntimeError("sync commit failed")
    sync_rollback_err = RuntimeError("sync rollback failed")
    sync_session = _FailingSyncSession(sync_commit_err, sync_rollback_err)
    sync_cfg = _FailingSyncConfig(sync_session)

    async_commit_err = RuntimeError("async commit failed")
    async_rollback_err = RuntimeError("async rollback failed")
    async_session = _FailingAsyncSession(async_commit_err, async_rollback_err)
    async_cfg = _FailingAsyncConfig(async_session)

    plugin = SQLSpecPlugin([sync_cfg, async_cfg])
    app = Vertebra(plugins=[plugin])
    await app.startup()
    try:
        with caplog.at_level(logging.WARNING, logger="vertebra.extensions.sqlspec.native"):
            with pytest.raises(RuntimeError, match="sync commit failed") as sync_exc_info:
                async with DIContext(
                    app.dependency_registry,
                    "request",
                    parent=app.dependency_context,
                    allow_lazy_seeds=True,
                ) as req_ctx:
                    resolved = await req_ctx.solve("failing_sync_session")
                    assert resolved is sync_session
            assert sync_exc_info.value is sync_commit_err
            assert sync_session.commit_called is True
            assert sync_session.rollback_called is True
            assert sync_cfg.exited is True
            assert sync_cfg.exit_exc_type is RuntimeError

            with pytest.raises(RuntimeError, match="async commit failed") as async_exc_info:
                async with DIContext(
                    app.dependency_registry,
                    "request",
                    parent=app.dependency_context,
                    allow_lazy_seeds=True,
                ) as req_ctx:
                    resolved_async = await req_ctx.solve("failing_async_session")
                    assert resolved_async is async_session
            assert async_exc_info.value is async_commit_err
            assert async_session.commit_called is True
            assert async_session.rollback_called is True
            assert async_cfg.exited is True
            assert async_cfg.exit_exc_type is RuntimeError

        matching_records = [
            record
            for record in caplog.records
            if "SQLSpec session rollback failed after commit error" in record.getMessage()
        ]
        assert len(matching_records) == 2
        assert all(record.exc_info is not None for record in matching_records)
    finally:
        await app.shutdown()


@pytest.mark.anyio
async def test_after_exception_and_shutdown_lingering_session_cleanup() -> None:
    """Verify ``after_exception`` and ``_shutdown`` roll back and exit un-finalized request sessions."""
    sync_cfg = SqliteConfig(bind_key="sync_cleanup")
    async_cfg = AiosqliteConfig(bind_key="async_cleanup")
    plugin = SQLSpecPlugin([sync_cfg, async_cfg])
    app = Vertebra(plugins=[plugin])
    await app.startup()

    with sync_cfg.provide_session() as sync_setup:
        sync_setup.execute("CREATE TABLE items (name TEXT NOT NULL)")
        sync_setup.commit()
    async with async_cfg.provide_session() as async_setup:
        await async_setup.execute("CREATE TABLE items (name TEXT NOT NULL)")
        await async_setup.commit()

    class _ReqStub:
        def __init__(self, request_id: int) -> None:
            self.request_id = request_id

    sync_req = _ReqStub(101)
    async_req = _ReqStub(102)

    async with DIContext(
        app.dependency_registry,
        "request",
        parent=app.dependency_context,
        seeds={Request: sync_req},
        allow_lazy_seeds=True,
    ) as req_ctx:
        s_session = await req_ctx.solve("sync_cleanup_session")
        s_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_by_after_exc",))

    assert 101 in plugin._active_sessions[0]
    for hook in app._after_exception:
        res = hook(RuntimeError("post-di failure"), sync_req)
        if inspect.isawaitable(res):
            await res
    assert 101 not in plugin._active_sessions[0]
    with sync_cfg.provide_session() as s:
        assert s.select("SELECT name FROM items") == []

    async with DIContext(
        app.dependency_registry,
        "request",
        parent=app.dependency_context,
        seeds={Request: async_req},
        allow_lazy_seeds=True,
    ) as req_ctx:
        a_session = await req_ctx.solve("async_cleanup_session")
        await a_session.execute("INSERT INTO items (name) VALUES (?)", ("rolled_by_shutdown",))

    assert 102 in plugin._active_sessions[1]
    await app.shutdown()
    assert not any(bucket for bucket in plugin._active_sessions)


def test_litestar_free_subprocess_boot_and_query() -> None:
    """Verify ``SQLSpecPlugin`` boots and serves HTTP 200 queries when ``litestar`` is blocked in ``sys.modules``."""
    script = "\n".join(
        [
            "import sys",
            'sys.modules["litestar"] = None',
            'sys.modules["sqlspec.extensions.litestar"] = None',
            "from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteSyncConfig, SQLiteSyncDriver",
            "from vertebra.extensions.sqlspec.native import SQLSpecPlugin",
            "from vertebra.framework._app import Vertebra",
            "from vertebra.framework.di import TypeDependency",
            "from vertebra.testing import SyncTestClient",
            'cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)',
            "app = Vertebra(plugins=[SQLSpecPlugin(cfg)])",
            '@app.get("/ping")',
            "def ping(session: TypeDependency[SQLiteSyncDriver]) -> dict[str, int]:",
            '    row = session.select_one("SELECT 42 AS answer")',
            '    return {"answer": int(row["answer"])}',
            "with SyncTestClient(app) as client:",
            '    resp = client.get("/ping")',
            "    assert resp.status_code == 200, resp.status_code",
            '    assert resp.json() == {"answer": 42}, resp.json()',
            'assert sys.modules["litestar"] is None',
            'assert sys.modules["sqlspec.extensions.litestar"] is None',
        ]
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.returncode == 0, f"stdout={completed.stdout!r} stderr={completed.stderr!r}"


def test_sqlspec_cli_group_mounts_upstream_commands_and_aliases() -> None:
    """Verify ``sqlspec_group`` mounts upstream migration and ADK commands and resolves aliases."""
    expected_commands = (
        "show-config",
        "upgrade",
        "downgrade",
        "create-migration",
        "init",
        "stamp",
        "verify",
        "adk",
    )
    for cmd_name in expected_commands:
        assert cmd_name in sqlspec_group.commands

    runner = CliRunner()
    alias_help = runner.invoke(sqlspec_group, ["make-migration", "--help"])
    assert alias_help.exit_code == 0, alias_help.output
    assert "Create a new migration revision" in alias_help.output

    cfg = SQLiteSyncConfig(path=":memory:", bind_key="lookup_bind", share_pool=False)
    plugin = SQLSpecPlugin(cfg)
    app = Vertebra(plugins=[plugin])
    assert get_sqlspec_plugin(app) is plugin
    assert get_sqlspec_plugin(None) is None
    assert get_sqlspec_plugin(Vertebra()) is None

    state_only_app = types.SimpleNamespace(state={"sqlspec_plugin": plugin})
    assert get_sqlspec_plugin(state_only_app) is plugin


@pytest.mark.parametrize("group_name", ["sqlspec", "db"])
def test_vtb_sqlspec_cli_root_invocation_for_sqlspec_only_app(
    monkeypatch: pytest.MonkeyPatch,
    group_name: str,
) -> None:
    """Verify ``vtb sqlspec`` and ``vtb db`` both serve SQLSpec commands on a SQLSpec-only app."""
    monkeypatch.delitem(root_cli.commands, "db", raising=False)
    monkeypatch.delitem(root_cli.commands, "sqlspec", raising=False)
    monkeypatch.setattr(root_cli, "_registered_plugin_ids", set())

    cfg = SQLiteSyncConfig(
        path=":memory:",
        bind_key="primary_sqlspec",
        share_pool=False,
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])
    mod_name = f"_test_vtb_sqlspec_cli_only_{group_name}"
    fake_mod = types.ModuleType(mod_name)
    cast("Any", fake_mod).app = app
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    runner = CliRunner()
    assert isinstance(root_cli, VertebraExtensionGroup)
    show_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", group_name, "show-config"])
    assert show_res.exit_code == 0, show_res.output
    assert "primary_sqlspec" in show_res.output


@pytest.mark.parametrize("alchemy_first", [True, False])
def test_vtb_cli_coexistence_between_alchemy_and_sqlspec_plugins(
    monkeypatch: pytest.MonkeyPatch,
    alchemy_first: bool,
) -> None:
    """Verify ``vtb db`` stays Alchemy's group and ``vtb sqlspec`` stays SQLSpec's group regardless of order."""
    monkeypatch.delitem(root_cli.commands, "db", raising=False)
    monkeypatch.delitem(root_cli.commands, "sqlspec", raising=False)
    monkeypatch.setattr(root_cli, "_registered_plugin_ids", set())

    alchemy_cfg = AsyncAlchemyConfig(connection_string="sqlite:///:memory:", bind_key="alchemy_primary")
    sqlspec_cfg = SQLiteSyncConfig(
        path=":memory:",
        bind_key="sqlspec_primary",
        share_pool=False,
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    alchemy_plugin = AlchemyPlugin(config=alchemy_cfg)
    sqlspec_plugin = SQLSpecPlugin(sqlspec_cfg)
    plugins: list[Any] = [alchemy_plugin, sqlspec_plugin] if alchemy_first else [sqlspec_plugin, alchemy_plugin]
    app = Vertebra(plugins=plugins)

    mod_name = f"_test_vtb_cli_coexist_{'af' if alchemy_first else 'sf'}"
    fake_mod = types.ModuleType(mod_name)
    cast("Any", fake_mod).app = app
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    runner = CliRunner()
    db_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "show-config"])
    assert db_res.exit_code == 0, db_res.output
    assert "alchemy_primary" in db_res.output
    assert root_cli.commands["db"] is db_group

    sqlspec_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "sqlspec", "show-config"])
    assert sqlspec_res.exit_code == 0, sqlspec_res.output
    assert "sqlspec_primary" in sqlspec_res.output
    assert root_cli.commands["sqlspec"] is sqlspec_group

    register_sqlspec_cli(root_cli)
    assert root_cli.commands["db"] is db_group
    assert root_cli.commands["sqlspec"] is sqlspec_group


def test_standalone_sqlspec_cli_config_flag_and_pyproject_discovery(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify standalone ``--config``, comma/sequence config resolution, and ``pyproject.toml`` discovery."""
    primary_cfg = SQLiteSyncConfig(
        path=":memory:",
        bind_key="standalone_primary",
        share_pool=False,
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    secondary_cfg = SQLiteSyncConfig(
        path=":memory:",
        bind_key="standalone_secondary",
        share_pool=False,
        migration_config={"enabled": True, "script_location": "migrations_two"},
    )
    mod_name = "_test_standalone_sqlspec_cfg_mod"
    fake_mod = types.ModuleType(mod_name)
    cast("Any", fake_mod).db_cfg = primary_cfg
    cast("Any", fake_mod).all_cfgs = [primary_cfg, secondary_cfg]
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    runner = CliRunner()
    flag_res = runner.invoke(
        sqlspec_group,
        ["--config", f"{mod_name}:db_cfg", "--validate-config", "show-config"],
    )
    assert flag_res.exit_code == 0, flag_res.output
    assert "standalone_primary" in flag_res.output

    multi_res = runner.invoke(
        sqlspec_group,
        ["--config", f"{mod_name}:all_cfgs, ", "show-config"],
    )
    assert multi_res.exit_code == 0, multi_res.output
    assert "standalone_primary" in multi_res.output
    assert "standalone_secondary" in multi_res.output

    monkeypatch.delenv("SQLSPEC_CONFIG", raising=False)
    monkeypatch.chdir(tmp_path)
    empty_res = runner.invoke(sqlspec_group, ["show-config"])
    assert empty_res.exit_code == 0, empty_res.output
    assert "No configurations with migrations detected" in empty_res.output

    pyproject_path = tmp_path / "pyproject.toml"
    pyproject_path.write_text(
        f'[tool.sqlspec]\nconfig = "{mod_name}:db_cfg"\n',
        encoding="utf-8",
    )
    discovered_res = runner.invoke(sqlspec_group, ["show-config"])
    assert discovered_res.exit_code == 0, discovered_res.output
    assert "standalone_primary" in discovered_res.output


class _LifecycleSyncPoolConfig(SyncDatabaseConfig[Any, Any, Any]):
    """Pooled sync config double recording create/close order with optional failure injection."""

    supports_connection_pooling = True
    supports_transactions = True
    connection_type = Any
    driver_type = Any

    def __init__(
        self,
        bind_key: str,
        events: list[str],
        *,
        fail_create: Exception | None = None,
        fail_close: Exception | None = None,
    ) -> None:
        super().__init__(bind_key=bind_key)
        self._events = events
        self._fail_create = fail_create
        self._fail_close = fail_close
        self.pool_handle = object()

    def _create_pool(self) -> Any:
        self._events.append(f"create:{self.bind_key}")
        if self._fail_create is not None:
            raise self._fail_create
        return self.pool_handle

    def _close_pool(self) -> None:
        self._events.append(f"close:{self.bind_key}")
        if self._fail_close is not None:
            raise self._fail_close

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield object()

    @contextmanager
    def provide_session(self, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield object()


class _LifecycleAsyncPoolConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Pooled async config double recording create/close order with optional failure injection."""

    supports_connection_pooling = True
    supports_transactions = True
    connection_type = Any
    driver_type = Any

    def __init__(
        self,
        bind_key: str,
        events: list[str],
        *,
        fail_create: Exception | None = None,
        fail_close: Exception | None = None,
    ) -> None:
        super().__init__(bind_key=bind_key)
        self._events = events
        self._fail_create = fail_create
        self._fail_close = fail_close
        self.pool_handle = object()

    async def _create_pool(self) -> Any:
        self._events.append(f"create:{self.bind_key}")
        if self._fail_create is not None:
            raise self._fail_create
        return self.pool_handle

    async def _close_pool(self) -> None:
        self._events.append(f"close:{self.bind_key}")
        if self._fail_close is not None:
            raise self._fail_close

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
        yield object()

    @asynccontextmanager
    async def provide_session(self, *args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
        yield object()


@pytest.mark.anyio
async def test_startup_partial_failure_rolls_back_created_pools_and_clears_state(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When a later pool fails during _startup, prior pools close in reverse order with close errors isolated."""
    events: list[str] = []
    startup_err = RuntimeError("pool three unreachable")
    rollback_close_err = RuntimeError("pool two close failed")
    cfg1 = _LifecycleSyncPoolConfig("one", events)
    cfg2 = _LifecycleAsyncPoolConfig("two", events, fail_close=rollback_close_err)
    cfg3 = _LifecycleSyncPoolConfig("three", events, fail_create=startup_err)

    plugin = SQLSpecPlugin([cfg1, cfg2, cfg3])
    app = Vertebra(plugins=[plugin])

    with (
        caplog.at_level(logging.WARNING, logger="vertebra.extensions.sqlspec.native"),
        pytest.raises(RuntimeError, match="pool three unreachable") as exc_info,
    ):
        await app.startup()

    assert exc_info.value is startup_err
    assert events == [
        "create:one",
        "create:two",
        "create:three",
        "close:two",
        "close:one",
    ]
    assert "one_pool" not in app.state
    assert "two_pool" not in app.state
    assert "three_pool" not in app.state
    rollback_logs = [
        record
        for record in caplog.records
        if "SQLSpec pool close failed while rolling back startup" in record.getMessage()
    ]
    assert len(rollback_logs) == 1
    assert rollback_logs[0].exc_info is not None


@pytest.mark.anyio
async def test_shutdown_isolates_failing_pool_close_and_closes_remaining_pools(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing close_pool during _shutdown logs a warning and still closes all remaining pools."""
    events: list[str] = []
    cfg1 = _LifecycleSyncPoolConfig("one", events)
    cfg2 = _LifecycleAsyncPoolConfig("two", events, fail_close=RuntimeError("pool two stuck"))
    cfg3 = _LifecycleSyncPoolConfig("three", events)

    plugin = SQLSpecPlugin([cfg1, cfg2, cfg3])
    app = Vertebra(plugins=[plugin])
    await app.startup()
    assert app.state["one_pool"] is cfg1.pool_handle
    assert app.state["two_pool"] is cfg2.pool_handle
    assert app.state["three_pool"] is cfg3.pool_handle

    with caplog.at_level(logging.WARNING, logger="vertebra.extensions.sqlspec.native"):
        await app.shutdown()

    assert events == [
        "create:one",
        "create:two",
        "create:three",
        "close:three",
        "close:two",
        "close:one",
    ]
    assert "one_pool" not in app.state
    assert "two_pool" not in app.state
    assert "three_pool" not in app.state
    shutdown_logs = [
        record for record in caplog.records if "SQLSpec pool close failed during shutdown" in record.getMessage()
    ]
    assert len(shutdown_logs) == 1
    assert shutdown_logs[0].exc_info is not None
