"""Unit tests for native SQLSpecPlugin lifecycle, DI v3 providers, transactions, and Litestar isolation."""

import asyncio
import logging
import sqlite3
import subprocess
import sys
import threading
import types
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, cast

import click
import pytest
from click.testing import CliRunner
from sqlspec import SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig, AiosqliteDriver
from sqlspec.adapters.sqlite import SqliteConfig, SqliteDriver
from sqlspec.config import AsyncDatabaseConfig, NoPoolAsyncConfig, NoPoolSyncConfig, SyncDatabaseConfig
from sqlspec.utils.routing import DEFAULT_BIND_KEY, RoutingContext, verify_primary_pin

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, Request, Response
from vertebra.cli import cli as root_cli
from vertebra.cli import sqlspec as cli_sqlspec
from vertebra.cli.db import DatabaseCLIGroup
from vertebra.cli.plugin_registry import VertebraExtensionGroup
from vertebra.cli.sqlspec import get_sqlspec_plugin, register_sqlspec_cli, sqlspec_group
from vertebra.db.adapters.sqlite import SyncSQLiteDriver
from vertebra.di import Dependency, DIContext, DIContextClosedError, NamedDependency, Provider, TypeDependency
from vertebra.extensions.alchemy import AlchemyPlugin, AsyncAlchemyConfig
from vertebra.extensions.broker.plugin import BrokerPlugin
from vertebra.extensions.broker.transport import BrokerConfig
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
)
from vertebra.extensions.sqlspec.native import SQLSpecBindingOptions, SQLSpecPlugin, _resolve_concrete_type
from vertebra.extensions.sqlspec.plugin import ProxyAsyncConfig, create_sqlspec_plugin
from vertebra.extensions.sqlspec.storage import get_object_store_registry
from vertebra.framework.app import Vertebra
from vertebra.framework.config import AppConfig
from vertebra.framework.plugins import CLIPluginProtocol, InitPlugin, InitPluginProtocol
from vertebra.framework.queues.background import BackgroundResponse
from vertebra.framework.storage import StoragePlugin
from vertebra.storage import SyncObjectStore
from vertebra.storage.streaming import StreamingStorageResponse
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_module

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator


class RecordingSession:
    """Session double appending ``<name>:commit`` and ``<name>:rollback`` events, optionally failing commit."""

    def __init__(self, name: str, events: list[str], commit_exc: Exception | None = None) -> None:
        self.name = name
        self.events = events
        self.commit_exc = commit_exc
        self.connection = object()

    def commit(self) -> None:
        """Record commit and optionally raise ``commit_exc``."""
        self.events.append(f"{self.name}:commit")
        if self.commit_exc is not None:
            raise self.commit_exc

    def rollback(self) -> None:
        """Record rollback."""
        self.events.append(f"{self.name}:rollback")


class RecordingConfigMixin:
    """Primary, replica, and routing session factories recording every finalization step."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = object

    @property
    def has_replicas(self) -> bool:
        """Report replica availability so SQLSpecPlugin registers replica and routing providers."""
        return True

    def __init__(
        self,
        *,
        routing_commit_exc: Exception | None = None,
        bind_key: str | None = None,
        **options: Any,
    ) -> None:
        cast("Any", super()).__init__(bind_key=bind_key)
        self.events: list[str] = []
        self.routing_commit_exc = routing_commit_exc
        self.plugin_options: dict[str, Any] = dict(options)

    def provide_session(self, *args: Any, **kwargs: Any) -> "_RecordingCtx":
        """Return a recording context manager for the primary session."""
        _ = (args, kwargs)
        return _RecordingCtx(RecordingSession("primary", self.events))

    def provide_replica_session(self, *args: Any, **kwargs: Any) -> "_RecordingCtx":
        """Return a recording context manager for the replica session."""
        _ = (args, kwargs)
        return _RecordingCtx(RecordingSession("replica", self.events))

    def provide_routing_session(self, *args: Any, **kwargs: Any) -> Any:
        """Return a recording context manager for the routing session."""
        _ = (args, kwargs)
        return _RecordingCtx(RecordingSession("routing", self.events, self.routing_commit_exc))


class RecordingSyncConfig(RecordingConfigMixin, SyncDatabaseConfig[Any, Any, Any]):
    """Sync config double whose sessions record commit, rollback, and exit events."""

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()

    def _create_pool(self) -> Any:
        return None

    def _close_pool(self) -> None:
        return None


class RecordingAsyncConfig(RecordingConfigMixin, AsyncDatabaseConfig[Any, Any, Any]):
    """Async config double whose sessions record commit, rollback, and exit events."""

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()

    async def _create_pool(self) -> Any:
        return None

    async def _close_pool(self) -> None:
        return None


class FailingSyncSession:
    """Sync session double whose ``commit`` and ``rollback`` both raise to test fallback logging."""

    def __init__(self, commit_exc: Exception, rollback_exc: Exception) -> None:
        self._commit_exc = commit_exc
        self._rollback_exc = rollback_exc
        self.connection = object()
        self.commit_called = False
        self.rollback_called = False

    def commit(self) -> None:
        """Mark commit called and raise ``commit_exc``."""
        self.commit_called = True
        raise self._commit_exc

    def rollback(self) -> None:
        """Mark rollback called and raise ``rollback_exc``."""
        self.rollback_called = True
        raise self._rollback_exc


class FailingSyncConfig(SyncDatabaseConfig[Any, Any, Any]):
    """Sync config yielding a failing session and recording context exit."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = object

    def __init__(self, session: FailingSyncSession, *, bind_key: str = "failing_sync") -> None:
        super().__init__(bind_key=bind_key)
        self.session = session
        self.exited = False
        self.exit_exc_type: type[BaseException] | None = None

    def create_connection(self) -> Any:
        return self.session.connection

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield self.session.connection

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        cfg = self

        class _Ctx:
            def __enter__(self) -> FailingSyncSession:
                return cfg.session

            def __exit__(
                self,
                exc_type: type[BaseException] | None,
                exc_val: BaseException | None,
                exc_tb: Any,
            ) -> None:
                _ = (exc_val, exc_tb)
                cfg.exited = True
                cfg.exit_exc_type = exc_type

        return _Ctx()

    def _create_pool(self) -> Any:
        return None

    def _close_pool(self) -> None:
        return None


class FailingAsyncSession:
    """Async session double whose ``commit`` and ``rollback`` both raise to test fallback logging."""

    def __init__(self, commit_exc: Exception, rollback_exc: Exception) -> None:
        self._commit_exc = commit_exc
        self._rollback_exc = rollback_exc
        self.connection = object()
        self.commit_called = False
        self.rollback_called = False

    async def commit(self) -> None:
        """Mark commit called and raise ``commit_exc``."""
        self.commit_called = True
        raise self._commit_exc

    async def rollback(self) -> None:
        """Mark rollback called and raise ``rollback_exc``."""
        self.rollback_called = True
        raise self._rollback_exc


class FailingAsyncConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Async config yielding a failing async session and recording context exit."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = object

    def __init__(self, session: FailingAsyncSession, *, bind_key: str = "failing_async") -> None:
        super().__init__(bind_key=bind_key)
        self.session = session
        self.exited = False
        self.exit_exc_type: type[BaseException] | None = None

    async def create_connection(self) -> Any:
        return self.session.connection

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield self.session.connection

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        cfg = self

        class _AsyncCtx:
            async def __aenter__(self) -> FailingAsyncSession:
                return cfg.session

            async def __aexit__(
                self,
                exc_type: type[BaseException] | None,
                exc_val: BaseException | None,
                exc_tb: Any,
            ) -> None:
                _ = (exc_val, exc_tb)
                cfg.exited = True
                cfg.exit_exc_type = exc_type

        return _AsyncCtx()

    async def _create_pool(self) -> Any:
        return None

    async def _close_pool(self) -> None:
        return None


class LifecycleSyncPoolConfig(SyncDatabaseConfig[Any, Any, Any]):
    """Pooled sync config double recording create/close order with optional failure injection."""

    supports_connection_pooling = True
    supports_transactions = True
    connection_type = object
    driver_type = object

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

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()

    @contextmanager
    def provide_session(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()

    def _create_pool(self) -> Any:
        self._events.append(f"create:{self.bind_key}")
        if self._fail_create is not None:
            raise self._fail_create
        return self.pool_handle

    def _close_pool(self) -> None:
        self._events.append(f"close:{self.bind_key}")
        if self._fail_close is not None:
            raise self._fail_close


class LifecycleAsyncPoolConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Pooled async config double recording create/close order with optional failure injection."""

    supports_connection_pooling = True
    supports_transactions = True
    connection_type = object
    driver_type = object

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

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()

    @asynccontextmanager
    async def provide_session(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()

    async def _create_pool(self) -> Any:
        self._events.append(f"create:{self.bind_key}")
        if self._fail_create is not None:
            raise self._fail_create
        return self.pool_handle

    async def _close_pool(self) -> None:
        self._events.append(f"close:{self.bind_key}")
        if self._fail_close is not None:
            raise self._fail_close


class NoTransactionSyncConfig(NoPoolSyncConfig[Any, Any]):
    """Minimal non-transactional sync config for testing ``supports_transactions=False`` rules."""

    supports_transactions = False
    connection_type = object
    driver_type = object

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()

    @contextmanager
    def provide_session(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()


class NoPoolAsyncTestConfig(NoPoolAsyncConfig[Any, Any]):
    """Minimal no-pool async config for verifying ``replica_pool_key`` fallback to ``None``."""

    supports_transactions = False
    connection_type = object
    driver_type = object

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()

    @asynccontextmanager
    async def provide_session(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()


class _RecordingCtx:
    """Sync and async context manager double appending ``<name>:exit:<exc type>`` on exit."""

    def __init__(self, session: RecordingSession) -> None:
        self.session = session

    def __enter__(self) -> RecordingSession:
        return self.session

    def __exit__(self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: Any) -> None:
        self._record_exit(exc_type)

    async def __aenter__(self) -> RecordingSession:
        return self.session

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        self._record_exit(exc_type)

    def _record_exit(self, exc_type: type[BaseException] | None) -> None:
        self.session.events.append(f"{self.session.name}:exit:{exc_type.__name__ if exc_type else None}")


class _DummyNoPoolTarget:
    """Minimal wrapped target lacking ``create_pool`` for ``ProxyAsyncConfig`` lifespan testing."""

    bind_key = "proxied"
    extension_config: dict[str, Any] = {}
    statement_config: Any = None
    driver_type = object
    connection_type = object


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
    ("build_plugin", "match"),
    [
        (lambda: SQLSpecPlugin([]), "at least one database configuration"),
        (lambda: SQLSpecPlugin(SQLSpec()), "at least one database configuration"),
        (lambda: SQLSpecPlugin(cast("Any", object())), "Expected SyncDatabaseConfig"),
        (lambda: SQLSpecPlugin(cast("Any", "not-a-config")), "Expected SyncDatabaseConfig"),
        (
            lambda: SQLSpecPlugin(
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="default"),
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="other"),
                config_options={"other": SQLSpecBindingOptions(session_key="db_session")},
            ),
            "session_key",
        ),
        (
            lambda: SQLSpecPlugin(
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="default"),
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="other"),
                config_options={"other": SQLSpecBindingOptions(connection_key="db_connection")},
            ),
            "connection_key",
        ),
        (
            lambda: SQLSpecPlugin(
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="default"),
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="other"),
                config_options={"other": SQLSpecBindingOptions(pool_key="db_pool")},
            ),
            "pool_key",
        ),
        (
            lambda: SQLSpecPlugin(
                SQLiteSyncConfig(path=":memory:", share_pool=False),
                commit_mode=cast("Any", "invalid_mode"),
            ),
            "Invalid commit_mode",
        ),
        (
            lambda: SQLSpecPlugin(
                SQLiteSyncConfig(path=":memory:", share_pool=False),
                extra_commit_statuses={201, 418},
                extra_rollback_statuses={418},
            ),
            "cannot share status codes",
        ),
        (
            lambda: SQLSpecPlugin(
                SQLiteSyncConfig(path=":memory:", share_pool=False),
                extra_commit_statuses=cast("Any", 418),
            ),
            "extra_commit_statuses",
        ),
        (
            lambda: SQLSpecPlugin(
                SQLiteSyncConfig(path=":memory:", share_pool=False),
                extra_rollback_statuses=cast("Any", {True}),
            ),
            "extra_rollback_statuses",
        ),
        (
            lambda: SQLSpecPlugin(
                NoTransactionSyncConfig(bind_key="notx"),
                commit_mode="autocommit",
            ),
            "does not support transactions",
        ),
    ],
)
def test_plugin_rejects_invalid_configurations(build_plugin: "Callable[[], SQLSpecPlugin]", match: str) -> None:
    """Verify invalid inputs, key collisions, commit modes, and overlapping statuses raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match=match):
        build_plugin()


def test_typed_plugin_options_override_litestar_per_key() -> None:
    """Verify typed ``SQLSpecPlugin`` options override ``extension_config['litestar']`` per key while inheriting unset keys."""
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
        },
    )
    plugin = SQLSpecPlugin(
        cfg,
        session_key="vtb_session",
        commit_mode="autocommit_include_redirect",
    )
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
    )
    disabled_plugin = SQLSpecPlugin(disabled_cfg, disable_di=True)
    assert disabled_plugin._bindings[0].disable_di is True
    assert disabled_plugin._bindings[0].manage_lifespan is False
    app = Vertebra(plugins=[disabled_plugin])
    assert "bg_session" not in app.dependency_registry.providers
    assert "bg_connection" not in app.dependency_registry.providers


async def test_distinct_async_driver_types_inject_by_type(tmp_path: "Path") -> None:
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
        async with analytics_cfg.provide_session() as analytics_setup:
            await analytics_setup.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await analytics_setup.commit()

        resp = await client.post("/write")
        assert resp.status_code == 200
        assert resp.json() == {"primary": True, "analytics": True}

        async with primary_cfg.provide_session() as verify:
            assert [row["name"] for row in await verify.select("SELECT name FROM items")] == ["primary_row"]
        async with analytics_cfg.provide_session() as analytics_verify:
            rows = await analytics_verify.select("SELECT name FROM items")
            assert [row["name"] for row in rows] == ["analytics_row"]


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


async def test_replica_session_reads_without_commit_or_rollback(tmp_path: "Path") -> None:
    """Verify a replica read beside a primary write commits the write and only exits the replica session."""
    cfg = SQLiteAsyncConfig(path=str(tmp_path / "app.db"), replicas=True)
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])

    @app.post("/orders")
    async def create_order(db_session: NamedDependency[Any], db_replica_session: NamedDependency[Any]) -> int:
        await db_session.begin()
        await db_session.execute("INSERT INTO items (name) VALUES (?)", ("written",))
        return int(await db_replica_session.select_value("SELECT COUNT(*) FROM items"))

    async with AsyncTestClient(app) as client:
        async with cfg.provide_session() as setup:
            await setup.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await setup.execute("INSERT INTO items (name) VALUES (?)", ("seed",))
            await setup.commit()
        resp = await client.post("/orders")
        assert resp.status_code == 200
        assert resp.json() == 1
        async with cfg.provide_session() as verify:
            rows = await verify.select("SELECT name FROM items ORDER BY name")
            assert [row["name"] for row in rows] == ["seed", "written"]

    recording_cfg = RecordingAsyncConfig()
    recording_app = Vertebra(plugins=[SQLSpecPlugin(recording_cfg)])

    @recording_app.get("/both")
    async def both(db_session: NamedDependency[Any], db_replica_session: NamedDependency[Any]) -> dict[str, str]:
        return {"ok": "yes"}

    async with AsyncTestClient(recording_app) as client:
        assert (await client.get("/both")).status_code == 200
    assert recording_cfg.events == ["replica:exit:None", "primary:commit", "primary:exit:None"]


@pytest.mark.parametrize("config_cls", [RecordingSyncConfig, RecordingAsyncConfig])
@pytest.mark.parametrize(
    ("dependency_key", "expected_events"),
    [
        ("db_replica_session", ["replica:exit:None"]),
        ("db_routing_session", ["routing:commit", "routing:exit:None"]),
    ],
)
@pytest.mark.parametrize("direct_submit", [False, True])
async def test_secondary_only_request_finalizes_at_response(
    config_cls: type[RecordingSyncConfig | RecordingAsyncConfig],
    dependency_key: str,
    expected_events: list[str],
    direct_submit: bool,
) -> None:
    """Verify a request resolving only a replica or routing session finalizes it at response time."""
    cfg = config_cls()
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])

    @app.get("/read")
    async def read(session: Annotated[Any, Dependency(key=dependency_key)]) -> Any:
        if direct_submit:
            return (200, {"content-type": "text/plain"}, b"ok")
        return {"ok": "yes"}

    async with AsyncTestClient(app) as client:
        assert (await client.get("/read")).status_code == 200
        assert cfg.events == expected_events
    assert cfg.events == expected_events


async def test_replica_connection_key_exposes_replica_session_connection(tmp_path: "Path") -> None:
    """Verify ``db_replica_connection`` resolves to the replica session's connection."""
    cfg = SQLiteAsyncConfig(path=str(tmp_path / "app.db"), replicas=True)
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])

    @app.get("/conn")
    async def conn(db_replica_session: NamedDependency[Any], db_replica_connection: NamedDependency[Any]) -> bool:
        return db_replica_session.connection is db_replica_connection

    async with AsyncTestClient(app) as client:
        resp = await client.get("/conn")
        assert resp.status_code == 200
        assert resp.json() is True


def test_replica_keys_follow_session_key_naming(tmp_path: "Path") -> None:
    """Verify replica keys are guarded by ``has_replicas`` and use standardized ``<prefix>_replica_*`` naming."""
    single_primary_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    replica_default_cfg = SQLiteSyncConfig(path=str(tmp_path / "default.db"), share_pool=False, replicas=True)
    analytics_cfg = SQLiteSyncConfig(
        path=str(tmp_path / "analytics.db"),
        share_pool=False,
        bind_key="analytics",
        replicas=True,
    )
    override_cfg = SQLiteSyncConfig(
        path=str(tmp_path / "reporting.db"),
        share_pool=False,
        bind_key="reporting",
        replicas=True,
        extension_config={
            "litestar": {"replica_session_key": "ls_replica", "replica_connection_key": "ls_replica_conn"},
        },
    )
    single_app = Vertebra(plugins=[SQLSpecPlugin(single_primary_cfg)])
    assert "db_replica_session" not in single_app.dependency_registry.providers
    assert "db_replica_connection" not in single_app.dependency_registry.providers
    assert "db_routing_session" not in single_app.dependency_registry.providers

    app = Vertebra(
        plugins=[
            SQLSpecPlugin(
                replica_default_cfg,
                analytics_cfg,
                override_cfg,
                config_options={"reporting": SQLSpecBindingOptions(replica_session_key="vtb_replica")},
            )
        ]
    )
    providers = app.dependency_registry.providers
    for key in (
        "db_replica_session",
        "db_replica_connection",
        "db_routing_session",
        "analytics_replica_session",
        "analytics_replica_connection",
        "analytics_routing_session",
        "vtb_replica",
        "ls_replica_conn",
    ):
        assert key in providers
    assert "ls_replica" not in providers


async def test_routing_session_commits_and_rolls_back_with_commit_mode(tmp_path: "Path") -> None:
    """Verify a routing session commits on HTTP 200 and rolls back when the handler raises."""
    cfg = SQLiteAsyncConfig(
        path=str(tmp_path / "app.db"),
        replicas=True,
    )
    app = Vertebra(plugins=[SQLSpecPlugin(cfg, routing_session_key="db_routing")])

    @app.post("/ok")
    async def write_ok(db_routing: NamedDependency[Any]) -> dict[str, str]:
        await db_routing.begin()
        await db_routing.execute("INSERT INTO items (name) VALUES (?)", ("routed",))
        return {"ok": "yes"}

    @app.post("/fail")
    async def write_fail(db_routing: NamedDependency[Any]) -> dict[str, str]:
        await db_routing.begin()
        await db_routing.execute("INSERT INTO items (name) VALUES (?)", ("discarded",))
        raise RuntimeError("boom")

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        async with cfg.provide_session() as setup:
            await setup.execute("CREATE TABLE items (name TEXT NOT NULL)")
            await setup.commit()
        assert (await client.post("/ok")).status_code == 200
        assert (await client.post("/fail")).status_code == 500
        async with cfg.provide_session() as verify:
            assert [row["name"] for row in await verify.select("SELECT name FROM items")] == ["routed"]


@pytest.mark.parametrize(
    ("build_plugin", "match"),
    [
        (
            lambda tmp_path: SQLSpecPlugin(
                SQLiteSyncConfig(path=str(tmp_path / "clash_1.db"), share_pool=False, replicas=True),
                routing_session_key="db_session",
            ),
            "'db_session'",
        ),
        (
            lambda tmp_path: SQLSpecPlugin(
                SQLiteSyncConfig(path=str(tmp_path / "clash_2a.db"), share_pool=False, replicas=True),
                SQLiteSyncConfig(
                    path=str(tmp_path / "clash_2b.db"),
                    share_pool=False,
                    bind_key="analytics",
                    replicas=True,
                ),
                config_options={
                    "default": SQLSpecBindingOptions(replica_session_key="shared_replica"),
                    "analytics": SQLSpecBindingOptions(replica_session_key="shared_replica"),
                },
            ),
            "'shared_replica'",
        ),
        (
            lambda tmp_path: SQLSpecPlugin(
                SQLiteSyncConfig(path=str(tmp_path / "clash_3.db"), share_pool=False, replicas=True),
                SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="db_replica"),
            ),
            r"'db_replica_session' \(session_key of the config with bind_key='db_replica'\) is already registered",
        ),
    ],
)
def test_dependency_key_clash_raises_at_construction(
    tmp_path: "Path",
    build_plugin: "Callable[[Path], SQLSpecPlugin]",
    match: str,
) -> None:
    """Verify a key used twice, within one config, across configs, or by a replica config, fails at construction."""
    with pytest.raises(ImproperConfigurationError, match=match):
        build_plugin(tmp_path)


def test_single_primary_bind_key_db_replica_does_not_collide() -> None:
    """Verify a single-primary config without replicas allows another config with ``bind_key='db_replica'``."""
    primary_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    replica_bind_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False, bind_key="db_replica")
    plugin = SQLSpecPlugin(primary_cfg, replica_bind_cfg)
    app = Vertebra(plugins=[plugin])
    assert "db_session" in app.dependency_registry.providers
    assert "db_replica_session" in app.dependency_registry.providers


def test_disable_di_config_keys_do_not_clash() -> None:
    """Verify a ``disable_di`` config registers no DI keys, so its session key may repeat another config's key."""
    primary_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    background_cfg = SQLiteSyncConfig(
        path=":memory:",
        share_pool=False,
        bind_key="background",
    )
    plugin = SQLSpecPlugin(
        primary_cfg,
        background_cfg,
        config_options={"background": SQLSpecBindingOptions(disable_di=True, session_key="db_session")},
    )
    assert plugin.config == (primary_cfg, background_cfg)
    assert "db_session" in Vertebra(plugins=[plugin]).dependency_registry.providers


@pytest.mark.parametrize("config_cls", [RecordingSyncConfig, RecordingAsyncConfig])
async def test_secondary_handle_failure_still_finalizes_primary(
    config_cls: type[RecordingSyncConfig | RecordingAsyncConfig],
) -> None:
    """Verify a failing routing commit still finalizes the primary session and re-raises the commit error."""
    commit_err = RuntimeError("routing commit failed")
    cfg = config_cls(routing_commit_exc=commit_err)
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])

    @app.get("/write")
    async def write(db_session: NamedDependency[Any], db_routing_session: NamedDependency[Any]) -> str:
        return "ok"

    async with AsyncTestClient(app, raise_server_exceptions=True) as client:
        with pytest.raises(RuntimeError, match="routing commit failed") as exc_info:
            await client.get("/write")
    assert exc_info.value is commit_err
    assert cfg.events == [
        "routing:commit",
        "routing:rollback",
        "routing:exit:RuntimeError",
        "primary:commit",
        "primary:exit:None",
    ]


_EXCEPTION_EVENTS = [
    "routing:rollback",
    "routing:exit:RuntimeError",
    "replica:exit:RuntimeError",
    "primary:rollback",
    "primary:exit:RuntimeError",
]


@pytest.mark.parametrize("config_cls", [RecordingSyncConfig, RecordingAsyncConfig])
async def test_handler_exception_rolls_back_routing_and_exits_replica_with_exception(
    config_cls: type[RecordingSyncConfig | RecordingAsyncConfig],
) -> None:
    """Verify a raising handler finalizes newest first: routing rolls back, the replica exits, the primary rolls back."""
    cfg = config_cls()
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])

    @app.post("/fail")
    async def fail(
        db_session: NamedDependency[Any],
        db_replica_session: NamedDependency[Any],
        db_routing_session: NamedDependency[Any],
    ) -> dict[str, str]:
        raise RuntimeError("boom")

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        assert (await client.post("/fail")).status_code == 500
    assert cfg.events == _EXCEPTION_EVENTS


async def test_proxy_async_config_delegates_replica_and_routing_sessions() -> None:
    """Verify an unbrokered ``ProxyAsyncConfig`` serves replica and routing sessions from the wrapped config."""
    inner = RecordingAsyncConfig()
    app = Vertebra(plugins=[SQLSpecPlugin(ProxyAsyncConfig(inner))])

    @app.get("/read")
    async def read(
        db_replica_session: NamedDependency[Any], db_routing_session: NamedDependency[Any]
    ) -> dict[str, str]:
        return {"ok": "yes"}

    async with AsyncTestClient(app) as client:
        assert (await client.get("/read")).status_code == 200
        assert inner.events == ["routing:commit", "routing:exit:None", "replica:exit:None"]


@pytest.mark.parametrize("config_cls", [RecordingSyncConfig, RecordingAsyncConfig])
async def test_non_http_dicontext_replica_and_routing_lifecycle(
    config_cls: type[RecordingSyncConfig | RecordingAsyncConfig],
) -> None:
    """Verify non-HTTP scopes exit replica sessions without commit and commit routing sessions on clean exit."""
    cfg = config_cls()
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])
    await app.startup()
    try:
        async with DIContext(
            app.dependency_registry,
            "request",
            parent=app.dependency_context,
            allow_lazy_seeds=True,
        ) as req_ctx:
            await req_ctx.solve("db_replica_session")
            await req_ctx.solve("db_routing_session")
        assert cfg.events == ["routing:commit", "routing:exit:None", "replica:exit:None"]
    finally:
        await app.shutdown()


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

    assert "db_pool" not in app.state
    assert cfg.connection_instance is None


@pytest.mark.parametrize("use_native_driver", [True, False])
async def test_async_http_di_transactions_direct_submit_and_shutdown(use_native_driver: bool) -> None:
    """Verify async HTTP DI, commit/rollback semantics, direct submit, and pool shutdown across native and upstream SQLite."""
    cfg: AsyncDatabaseConfig[Any, Any, Any] = (
        SQLiteAsyncConfig(path=":memory:", share_pool=False) if use_native_driver else AiosqliteConfig()
    )
    driver_cls: type[Any] = SQLiteAsyncDriver if use_native_driver else AiosqliteDriver
    plugin = SQLSpecPlugin(cfg)
    app = Vertebra(plugins=[plugin])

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

    assert "db_pool" not in app.state
    assert cfg.connection_instance is None


async def test_commit_mode_redirect_and_async_manual_semantics() -> None:
    """Verify ``autocommit_include_redirect`` commits on 302 and async ``manual`` rolls back unless committed."""
    redirect_cfg = AiosqliteConfig()
    redirect_app = Vertebra(plugins=[SQLSpecPlugin(redirect_cfg, commit_mode="autocommit_include_redirect")])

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

    manual_cfg = AiosqliteConfig()
    manual_app = Vertebra(plugins=[SQLSpecPlugin(manual_cfg, commit_mode="manual")])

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
    manual_cfg = SqliteConfig()
    manual_app = Vertebra(plugins=[SQLSpecPlugin(manual_cfg, commit_mode="manual")])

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

    redirect_cfg = SqliteConfig()
    redirect_app = Vertebra(plugins=[SQLSpecPlugin(redirect_cfg, commit_mode="autocommit_include_redirect")])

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
    finally:
        await app.shutdown()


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


async def test_commit_failure_logs_secondary_rollback_error_and_exits_context(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify commit failure attempts rollback, logs secondary rollback failure, re-raises commit error, and exits context."""
    sync_commit_err = RuntimeError("sync commit failed")
    sync_rollback_err = RuntimeError("sync rollback failed")
    sync_session = FailingSyncSession(sync_commit_err, sync_rollback_err)
    sync_cfg = FailingSyncConfig(sync_session)

    async_commit_err = RuntimeError("async commit failed")
    async_rollback_err = RuntimeError("async rollback failed")
    async_session = FailingAsyncSession(async_commit_err, async_rollback_err)
    async_cfg = FailingAsyncConfig(async_session)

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


def test_route_requires_session_teardown(tmp_path: "Path") -> None:
    """Detect named, typed, transitive and dynamic session access at compilation."""
    plugin = SQLSpecPlugin(SQLiteSyncConfig(path=str(tmp_path / "teardown.db"), share_pool=False, replicas=True))

    def service(db_session: NamedDependency[Any]) -> Any:
        return db_session

    def dynamic(ctx: DIContext) -> Any:
        return ctx.solve_sync("db_session")

    app = Vertebra(
        plugins=[plugin],
        dependencies={
            "service": Provider(service, scope="request", sync_to_thread=False),
            "dynamic": Provider(dynamic, scope="request", sync_to_thread=False),
        },
    )
    registry = app.dependency_registry
    for key in (
        "db_session",
        "db_connection",
        "db_replica_session",
        "db_replica_connection",
        SQLiteSyncDriver,
        SyncSQLiteDriver,
        "service",
        "dynamic",
    ):
        assert plugin.route_requires_session_teardown(registry, [key])
    assert plugin.route_requires_session_teardown(registry, (), has_di_context=True)
    assert not plugin.route_requires_session_teardown(registry, ("db_pool", "sqlspec", "absent"))
    assert not plugin.route_requires_session_teardown(None, ())


@pytest.mark.parametrize("config_cls", [RecordingSyncConfig, RecordingAsyncConfig])
@pytest.mark.parametrize("guarded", [False, True])
@pytest.mark.parametrize(
    ("options", "response", "status", "action"),
    [
        ({}, {"ok": True}, 200, "commit"),
        ({}, (302, [], b""), 302, "rollback"),
        ({"commit_mode": "autocommit_include_redirect"}, (302, [], b""), 302, "commit"),
        ({}, Response(status=400), 400, "rollback"),
        ({}, RawJsonResponse(b"{}", status=409), 409, "rollback"),
        ({}, RawMsgPackResponse(b"\x80", status=201), 201, "commit"),
        ({}, StreamingStorageResponse(signed_url="https://example.test/file"), 307, "rollback"),
        (
            {"commit_mode": "autocommit_include_redirect"},
            StreamingStorageResponse(signed_url="https://example.test/file"),
            307,
            "commit",
        ),
        (
            {"extra_rollback_statuses": [206]},
            StreamingStorageResponse(data=b"x", content_range="bytes 0-0/2"),
            206,
            "rollback",
        ),
        ({}, BackgroundResponse(content=Response(status=400), background=()), 400, "rollback"),
        ({"extra_commit_statuses": [409]}, Response(status=409), 409, "commit"),
        ({"extra_rollback_statuses": [202]}, Response(status=202), 202, "rollback"),
        ({"commit_mode": "manual"}, {"ok": True}, 200, "rollback"),
    ],
)
async def test_route_commit_and_rollback_by_status(
    config_cls: type[RecordingSyncConfig | RecordingAsyncConfig],
    guarded: bool,
    options: dict[str, Any],
    response: Any,
    status: int,
    action: str,
) -> None:
    """Apply the same transaction policy when only a guard checks out a session."""
    cfg = config_cls()
    app = Vertebra(plugins=[SQLSpecPlugin(cfg, **options)])

    def guard(db_session: NamedDependency[RecordingSession]) -> bool:
        return db_session.name == "primary"

    @app.get("/guarded", guards=(guard,))
    def guarded_handler() -> Any:
        return response

    @app.get("/direct")
    def direct_handler(db_session: NamedDependency[Any]) -> Any:
        return response

    async with AsyncTestClient(app) as client:
        result = await client.get("/guarded" if guarded else "/direct")
    assert result.status_code == status
    assert cfg.events == [f"primary:{action}", "primary:exit:None"]


async def test_handler_exception_rolls_back_even_when_handler_maps_to_200() -> None:
    """The application error handler runs after SQLSpec has rolled back."""
    cfg = RecordingAsyncConfig()

    def recover(request: Request, exc: Exception) -> Response:
        cfg.events.append("recover")
        return Response(status=200, body=b"recovered")

    app = Vertebra(plugins=[SQLSpecPlugin(cfg)], exception_handlers={ValueError: recover})

    @app.get("/fail")
    async def fail(db_session: NamedDependency[Any]) -> str:
        raise ValueError("failed")

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        response = await client.get("/fail")
    assert response.status_code == 200
    assert response.content == b"recovered"
    assert cfg.events == ["primary:rollback", "primary:exit:ValueError", "recover"]


async def test_multiple_commit_failures_preserve_each_exception() -> None:
    """Every failed transaction rolls back and exits even if another commit fails."""
    sync_error = ValueError("sync failure")
    async_error = RuntimeError("async failure")
    sync = RecordingSyncConfig(routing_commit_exc=sync_error)
    other = RecordingAsyncConfig(bind_key="analytics", routing_commit_exc=async_error)
    other.events = sync.events
    app = Vertebra(plugins=[SQLSpecPlugin([sync, other])])
    assert app.dependency_context is not None
    with pytest.raises(ExceptionGroup) as failures:
        async with app.dependency_context.enter_nested(allow_lazy_seeds=True) as scope:
            first = scope.solve_sync("db_routing_session")
            first.name = "first"
            second = await scope.solve("analytics_routing_session")
            second.name = "second"
    assert failures.value.exceptions == (async_error, sync_error)
    assert sync.events == [
        "second:commit",
        "second:rollback",
        "second:exit:RuntimeError",
        "first:commit",
        "first:rollback",
        "first:exit:ValueError",
    ]


async def test_dynamic_session_and_mixed_bindings_share_lifo_cleanup() -> None:
    """Dynamically acquired sync and async sessions unwind in global checkout order."""
    sync = RecordingSyncConfig()
    other = RecordingAsyncConfig(bind_key="analytics")
    other.events = sync.events

    app = Vertebra(plugins=[SQLSpecPlugin([sync, other])])

    @app.get("/mixed")
    async def mixed(ctx: DIContext) -> Response:
        first = ctx.solve_sync("db_session")
        first.name = "first"
        second = await ctx.solve("analytics_session")
        second.name = "second"
        ctx.solve_sync("db_replica_session")
        return Response(status=409, body=b"ok")

    async with AsyncTestClient(app) as client:
        assert (await client.get("/mixed")).status_code == 409
    assert sync.events == [
        "replica:exit:None",
        "second:rollback",
        "second:exit:None",
        "first:rollback",
        "first:exit:None",
    ]


@pytest.mark.parametrize("config_cls", [RecordingSyncConfig, RecordingAsyncConfig])
async def test_checkout_losing_scope_close_exits_manager(
    config_cls: type[RecordingSyncConfig | RecordingAsyncConfig],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request that closes during checkout leaves no unregistered session."""
    cfg = config_cls()
    factory = cfg.provide_session

    def close_during_checkout() -> Any:
        scope.close()
        return factory()

    monkeypatch.setattr(cfg, "provide_session", close_during_checkout)
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])
    assert app.dependency_context is not None
    async with app.dependency_context.enter_nested(allow_lazy_seeds=True) as scope:
        with pytest.raises(DIContextClosedError):
            await scope.solve("db_session")
    assert cfg.events == ["primary:rollback", "primary:exit:DIContextClosedError"]


async def test_concurrent_requests_keep_handles_separate() -> None:
    """Overlapping requests with different outcomes each finalize their own session."""
    cfg = RecordingAsyncConfig()
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])
    ready = asyncio.Barrier(2)

    @app.get("/write/{status:int}")
    async def write(status: int, db_session: NamedDependency[Any]) -> Response:
        db_session.name = str(status)
        await asyncio.wait_for(ready.wait(), timeout=5)
        return Response(status=status)

    async with AsyncTestClient(app) as client:
        results = await asyncio.gather(client.get("/write/201"), client.get("/write/400"))
    assert [result.status_code for result in results] == [201, 400]
    assert sorted(cfg.events) == ["201:commit", "201:exit:None", "400:exit:None", "400:rollback"]


@pytest.mark.parametrize("make_plugin", [SQLSpecPlugin, create_sqlspec_plugin], ids=["class", "factory-default"])
def test_plugin_boots_and_serves_with_litestar_blocked(
    monkeypatch: pytest.MonkeyPatch,
    make_plugin: "Callable[[SQLiteSyncConfig], SQLSpecPlugin]",
) -> None:
    """Verify construction, a request, CLI registration, and shutdown with every Litestar module blocked.

    The factory case omits ``framework=``, so the default must build the native plugin without Litestar.
    """
    blocked = [
        "litestar",
        "sqlspec.extensions.litestar",
        *(key for key in list(sys.modules) if key.startswith(("litestar.", "sqlspec.extensions.litestar."))),
    ]
    for key in blocked:
        monkeypatch.setitem(sys.modules, key, None)

    plugin = make_plugin(SQLiteSyncConfig(path=":memory:", share_pool=False))
    assert isinstance(plugin, SQLSpecPlugin)
    app = Vertebra(plugins=[plugin])

    @app.get("/ping")
    def ping(session: TypeDependency[SQLiteSyncDriver]) -> dict[str, int]:
        row = session.select_one("SELECT 42 AS answer")
        return {"answer": int(row["answer"])}

    with SyncTestClient(app) as client:
        resp = client.get("/ping")
        assert resp.status_code == 200
        assert resp.json() == {"answer": 42}
        cli_group = click.Group("vtb")
        register_sqlspec_cli(cli_group)
        assert "db" in cli_group.commands
        assert "sqlspec" not in cli_group.commands
        db_cmd = cli_group.commands["db"]
        assert isinstance(db_cmd, DatabaseCLIGroup)
        assert "sqlspec" in db_cmd.registered_backends

    assert all(sys.modules[key] is None for key in blocked)


_BLOCKED_FINDER_PREAMBLE = """
import importlib
import importlib.abc
import sys

_BLOCKED_PREFIXES = ("litestar", "sqlspec.extensions.litestar")
attempts = []

class _LitestarBlockingFinder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        for prefix in _BLOCKED_PREFIXES:
            if fullname == prefix or fullname.startswith(prefix + "."):
                attempts.append(fullname)
                raise ImportError(f"Blocked optional import: {fullname}")
        return None

sys.meta_path.insert(0, _LitestarBlockingFinder())
"""


def _run_litestar_blocked_subprocess(body: str) -> subprocess.CompletedProcess[str]:
    """Run ``body`` in a fresh Python interpreter with Litestar imports blocked before any import."""
    return subprocess.run(
        [sys.executable, "-c", _BLOCKED_FINDER_PREAMBLE + "\n" + body],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_native_sqlspec_import_isolation_in_fresh_interpreter() -> None:
    """Fresh-interpreter import and construction of SQLSpecPlugin and create_sqlspec_plugin make zero Litestar attempts."""
    body = """
from vertebra.extensions.sqlspec import (
    SQLiteSyncConfig,
    SQLSpecPlugin as PkgSQLSpecPlugin,
    create_sqlspec_plugin as pkg_create_sqlspec_plugin,
)
from vertebra.extensions.sqlspec.native import SQLSpecPlugin, _resolve_concrete_type
from vertebra.extensions.sqlspec.plugin import create_sqlspec_plugin

assert PkgSQLSpecPlugin is SQLSpecPlugin
assert pkg_create_sqlspec_plugin is create_sqlspec_plugin

plugin_direct = SQLSpecPlugin(SQLiteSyncConfig(path=":memory:", share_pool=False))
plugin_factory = create_sqlspec_plugin(SQLiteSyncConfig(path=":memory:", share_pool=False))
assert isinstance(plugin_direct, SQLSpecPlugin)
assert isinstance(plugin_factory, SQLSpecPlugin)

loaded_blocked = [
    name
    for name in sys.modules
    if any(name == prefix or name.startswith(prefix + ".") for prefix in _BLOCKED_PREFIXES)
]
assert attempts == [], f"Unexpected blocked import attempts: {attempts!r}"
assert loaded_blocked == [], f"Unexpected blocked modules in sys.modules: {loaded_blocked!r}"
print("OK:attempts=0")
"""
    proc = _run_litestar_blocked_subprocess(body)
    assert proc.returncode == 0, (
        f"Subprocess failed (rc={proc.returncode}):\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )
    assert proc.stdout.strip().splitlines()[-1] == "OK:attempts=0", (
        f"Unexpected output:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )


def test_litestar_blocking_meta_path_finder_control_detects_blocked_imports() -> None:
    """Control check proving the meta-path finder rejects and records blocked imports even when ImportError is caught."""
    body = """
targets = (
    "litestar",
    "litestar.app",
    "sqlspec.extensions.litestar",
    "sqlspec.extensions.litestar.store",
)
caught = []
for name in targets:
    try:
        importlib.import_module(name)
    except ImportError:
        caught.append(name)

assert caught == list(targets), f"Expected all targets to raise ImportError, got {caught!r}"
for name in targets:
    assert any(attempt == name or name.startswith(attempt + ".") for attempt in attempts), (
        f"Expected finder to record {name!r}, got {attempts!r}"
    )
print("CONTROL_OK:" + ",".join(attempts))
"""
    proc = _run_litestar_blocked_subprocess(body)
    assert proc.returncode == 0, (
        f"Control subprocess failed (rc={proc.returncode}):\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )
    assert proc.stdout.strip().splitlines()[-1].startswith("CONTROL_OK:"), (
        f"Unexpected control output:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )


def test_sqlspec_cli_group_mounts_upstream_commands_and_aliases() -> None:
    """Verify ``sqlspec_group`` mounts upstream migration commands and resolves aliases."""
    expected_commands = (
        "show-config",
        "upgrade",
        "downgrade",
        "create-migration",
        "init",
        "stamp",
        "verify",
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


def test_vtb_sqlspec_cli_root_invocation_for_sqlspec_only_app(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb db`` auto-detects SQLSpec commands on a SQLSpec-only app and ``vtb sqlspec`` is absent."""
    monkeypatch.delitem(root_cli.commands, "db", raising=False)
    monkeypatch.delitem(root_cli.commands, "sqlspec", raising=False)
    monkeypatch.setattr(root_cli, "_registered_plugins", {})
    monkeypatch.setattr(root_cli, "_registered_unweakrefable_plugins", [])

    cfg = SQLiteSyncConfig(
        path=":memory:",
        bind_key="primary_sqlspec",
        share_pool=False,
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    app = Vertebra(plugins=[SQLSpecPlugin(cfg)])
    mod_name = "_test_vtb_sqlspec_cli_only_db"
    fake_mod = types.ModuleType(mod_name)
    cast("Any", fake_mod).app = app
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    runner = CliRunner()
    assert isinstance(root_cli, VertebraExtensionGroup)
    show_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "show-config"])
    assert show_res.exit_code == 0, show_res.output
    assert "primary_sqlspec" in show_res.output

    removed_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "sqlspec", "show-config"])
    assert removed_res.exit_code != 0


@pytest.mark.parametrize("alchemy_first", [True, False])
def test_vtb_cli_coexistence_between_alchemy_and_sqlspec_plugins(
    monkeypatch: pytest.MonkeyPatch,
    alchemy_first: bool,
) -> None:
    """Verify ``vtb db`` fails clearly when ambiguous and routes via ``--backend`` regardless of plugin order."""
    monkeypatch.delitem(root_cli.commands, "db", raising=False)
    monkeypatch.delitem(root_cli.commands, "sqlspec", raising=False)
    monkeypatch.setattr(root_cli, "_registered_plugins", {})
    monkeypatch.setattr(root_cli, "_registered_unweakrefable_plugins", [])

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
    ambiguous_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "show-config"])
    assert ambiguous_res.exit_code != 0
    assert "--backend" in ambiguous_res.output

    alchemy_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "--backend", "alchemy", "show-config"])
    assert alchemy_res.exit_code == 0, alchemy_res.output
    assert "alchemy_primary" in alchemy_res.output
    root_db = root_cli.commands.get("db")
    assert isinstance(root_db, DatabaseCLIGroup)
    assert root_db.registered_backends == frozenset()

    sqlspec_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "--backend", "sqlspec", "show-config"])
    assert sqlspec_res.exit_code == 0, sqlspec_res.output
    assert "sqlspec_primary" in sqlspec_res.output
    assert root_db.registered_backends == frozenset()
    assert "sqlspec" not in root_cli.commands

    standalone = VertebraExtensionGroup(name="vtb")
    alchemy_plugin.on_cli_init(standalone)
    sqlspec_plugin.on_cli_init(standalone)
    db_cmd = standalone.commands["db"]
    assert isinstance(db_cmd, DatabaseCLIGroup)
    assert db_cmd.registered_backends == frozenset({"alchemy", "sqlspec"})
    assert "sqlspec" not in standalone.commands


def test_cli_resolve_config_paths_restores_sys_path_when_user_config_prepends(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _resolve_config_paths removes inserted cwd even when user config prepends to sys.path."""
    monkeypatch.chdir(tmp_path)
    cwd = str(Path.cwd())
    prepended = str(tmp_path / "custom_plugins")
    monkeypatch.setattr(sys, "path", [entry for entry in sys.path if entry != cwd])

    def _fake_resolve(path: str) -> dict[str, str]:
        sys.path.insert(0, prepended)
        return {"resolved": path}

    monkeypatch.setattr(cli_sqlspec, "resolve_config_sync", _fake_resolve)
    try:
        resolved = cli_sqlspec._resolve_config_paths("app.config:db")
        assert resolved == [{"resolved": "app.config:db"}]
        assert cwd not in sys.path
        assert sys.path[0] == prepended
    finally:
        if prepended in sys.path:
            sys.path.remove(prepended)


def test_standalone_sqlspec_cli_config_flag_and_pyproject_discovery(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: "Path",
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


async def test_startup_partial_failure_rolls_back_created_pools_and_clears_state(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When a later pool fails during _startup, prior pools close in reverse order with close errors isolated."""
    events: list[str] = []
    startup_err = RuntimeError("pool three unreachable")
    rollback_close_err = RuntimeError("pool two close failed")
    cfg1 = LifecycleSyncPoolConfig("one", events)
    cfg2 = LifecycleAsyncPoolConfig("two", events, fail_close=rollback_close_err)
    cfg3 = LifecycleSyncPoolConfig("three", events, fail_create=startup_err)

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


async def test_shutdown_isolates_failing_pool_close_and_closes_remaining_pools(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing close_pool during _shutdown logs a warning and still closes all remaining pools."""
    events: list[str] = []
    cfg1 = LifecycleSyncPoolConfig("one", events)
    cfg2 = LifecycleAsyncPoolConfig("two", events, fail_close=RuntimeError("pool two stuck"))
    cfg3 = LifecycleSyncPoolConfig("three", events)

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


@pytest.mark.parametrize("is_async", [False, True])
async def test_replica_pool_key_registration_lifecycle_and_fallback(
    is_async: bool,
    tmp_path: "Path",
) -> None:
    """Verify ``replica_pool_key`` naming, startup population, primary/None fallback, and shutdown cleanup."""
    primary_db = str(tmp_path / f"primary_{is_async}.db")
    replica_db = str(tmp_path / f"replica_{is_async}.db")
    if is_async:
        default_cfg: Any = AiosqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
        analytics_cfg: Any = AiosqliteConfig(
            connection_config={"database": str(tmp_path / "analytics.db")},
            bind_key="analytics",
        )
        no_pool_cfg: Any = NoPoolAsyncTestConfig(bind_key="nopool")
    else:
        default_cfg = SqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
        analytics_cfg = SqliteConfig(
            connection_config={"database": str(tmp_path / "analytics.db")},
            bind_key="analytics",
        )
        no_pool_cfg = NoTransactionSyncConfig(bind_key="nopool")

    plugin = SQLSpecPlugin(
        default_cfg,
        analytics_cfg,
        no_pool_cfg,
        config_options={
            "analytics": SQLSpecBindingOptions(replica_pool_key="analytics_replica_pool"),
            "nopool": SQLSpecBindingOptions(replica_pool_key="nopool_custom_replica"),
        },
    )
    app = Vertebra(plugins=[plugin])
    providers = app.dependency_registry.providers
    assert "db_replica_pool" in providers
    assert "analytics_replica_pool" in providers
    assert "nopool_custom_replica" in providers

    await app.startup()
    try:
        assert app.dependency_context is not None
        resolved_default_replica = await app.dependency_context.solve("db_replica_pool")
        resolved_analytics_replica = await app.dependency_context.solve("analytics_replica_pool")
        resolved_nopool_replica = await app.dependency_context.solve("nopool_custom_replica")
        assert resolved_default_replica is default_cfg.replica_groups["default"]
        assert app.state["db_replica_pool"] is default_cfg.replica_groups["default"]
        assert resolved_analytics_replica is app.state["analytics_pool"]
        assert "analytics_replica_pool" not in app.state
        assert resolved_nopool_replica is None
    finally:
        await app.shutdown()

    assert "db_replica_pool" not in app.state
    assert "db_pool" not in app.state


@pytest.mark.parametrize("is_async", [False, True])
async def test_replica_pool_key_cleared_on_startup_rollback(
    is_async: bool,
    tmp_path: "Path",
) -> None:
    """Verify ``replica_pool_key`` stored in ``app.state`` is popped if a later pool fails startup."""
    events: list[str] = []
    db_path = str(tmp_path / f"rb_{is_async}.db")
    rep_path = str(tmp_path / f"rb_rep_{is_async}.db")
    first_cfg: Any = (
        AiosqliteConfig(connection_config={"database": db_path}, replicas=[{"database": rep_path}])
        if is_async
        else SqliteConfig(connection_config={"database": db_path}, replicas=[{"database": rep_path}])
    )
    failing_cfg = LifecycleSyncPoolConfig("broken", events, fail_create=RuntimeError("boom"))
    app = Vertebra(plugins=[SQLSpecPlugin([first_cfg, failing_cfg])])

    with pytest.raises(RuntimeError, match="boom"):
        await app.startup()

    assert "db_pool" not in app.state
    assert "db_replica_pool" not in app.state


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("disable_with_replicas", [False, True])
def test_routing_off_registers_no_middleware_hooks_or_routing_provider(
    is_async: bool,
    disable_with_replicas: bool,
    tmp_path: "Path",
) -> None:
    """Verify routing stays opt-in with zero middleware, hooks, or ``db_routing`` provider when disabled."""
    db_path = str(tmp_path / f"noroute_{is_async}_{disable_with_replicas}.db")
    rep_path = str(tmp_path / f"noroute_rep_{is_async}_{disable_with_replicas}.db")
    replicas = [{"database": rep_path}] if disable_with_replicas else None
    cfg: Any = (
        AiosqliteConfig(connection_config={"database": db_path}, replicas=replicas)
        if is_async
        else SqliteConfig(connection_config={"database": db_path}, replicas=replicas)
    )
    plugin = SQLSpecPlugin(cfg, enable_routing_middleware=False) if disable_with_replicas else SQLSpecPlugin(cfg)
    app_config = plugin.on_app_init(AppConfig())

    assert not app_config.middleware
    assert not app_config.before_send
    assert not app_config.after_exception
    assert "db_routing" not in app_config.dependencies
    assert "db_routing_session" not in app_config.dependencies
    if not disable_with_replicas:
        assert cfg.supports_read_routing is False


@pytest.mark.parametrize(
    "config_factory",
    [
        pytest.param(
            lambda: _import_adapter_config("sqlite", "SQLiteSyncConfig")(path=":memory:", share_pool=False),
            id="sqlite-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("sqlite", "SQLiteAsyncConfig")(path=":memory:", share_pool=False),
            id="sqlite-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("duckdb", "DuckDBSyncConfig")(path=":memory:", share_pool=False),
            id="duckdb-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("duckdb", "DuckDBAsyncConfig")(path=":memory:", share_pool=False),
            id="duckdb-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("postgres", "PostgresSyncConfig")(
                dsn="postgresql://user@localhost:5432/app", share_pool=False
            ),
            id="postgres-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("postgres", "PostgresAsyncConfig")(
                dsn="postgresql://user@localhost:5432/app", share_pool=False
            ),
            id="postgres-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("mysql", "MySQLSyncConfig")(
                dsn="mysql://user@localhost:3306/app", share_pool=False
            ),
            id="mysql-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("mysql", "MySQLAsyncConfig")(
                dsn="mysql://user@localhost:3306/app", share_pool=False
            ),
            id="mysql-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("mssql", "MSSQLSyncConfig")(
                dsn="mssql://user@localhost:1433/app", share_pool=False
            ),
            id="mssql-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("mssql", "MSSQLAsyncConfig")(
                dsn="mssql://user@localhost:1433/app", share_pool=False
            ),
            id="mssql-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("oracle", "OracleSyncConfig")(
                dsn="oracle://user@localhost:1521/orclpdb1", share_pool=False
            ),
            id="oracle-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("oracle", "OracleAsyncConfig")(
                dsn="oracle://user@localhost:1521/orclpdb1", share_pool=False
            ),
            id="oracle-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("db2", "DB2SyncConfig")(
                dsn="db2://user:pass@localhost:50000/app", share_pool=False
            ),
            id="db2-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("db2", "DB2AsyncConfig")(
                dsn="db2://user:pass@localhost:50000/app", share_pool=False
            ),
            id="db2-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("sybase", "SybaseSyncConfig")(
                dsn="sybase://user:pass@localhost:5000/app", share_pool=False
            ),
            id="sybase-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("sybase", "SybaseAsyncConfig")(
                dsn="sybase://user:pass@localhost:5000/app", share_pool=False
            ),
            id="sybase-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("databricks", "DatabricksSyncConfig")(
                server_hostname="example.cloud.databricks.com",
                http_path="/sql/1.0/warehouses/test",
                access_token="dapi-placeholder",
                share_pool=False,
            ),
            id="databricks-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("databricks", "DatabricksAsyncConfig")(
                server_hostname="example.cloud.databricks.com",
                http_path="/sql/1.0/warehouses/test",
                access_token="dapi-placeholder",
                share_pool=False,
            ),
            id="databricks-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("bigquery", "BigQuerySyncConfig")(project_id="proj", share_pool=False),
            id="bigquery-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("bigquery", "BigQueryAsyncConfig")(project_id="proj", share_pool=False),
            id="bigquery-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("spanner", "SpannerSyncConfig")(
                project_id="proj", instance_id="inst", database_id="db", share_pool=False
            ),
            id="spanner-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("spanner", "SpannerAsyncConfig")(
                project_id="proj", instance_id="inst", database_id="db", share_pool=False
            ),
            id="spanner-async",
        ),
        pytest.param(
            lambda: _import_adapter_config("datafusion", "DataFusionSyncConfig")(share_pool=False),
            id="datafusion-sync",
        ),
        pytest.param(
            lambda: _import_adapter_config("datafusion", "DataFusionAsyncConfig")(share_pool=False),
            id="datafusion-async",
        ),
    ],
)
def test_all_vertebra_adapters_zero_replicas_register_no_routing_middleware(
    config_factory: Any,
) -> None:
    """All 12 Vertebra sync/async adapters yield supports_read_routing=False and zero middleware without replicas."""
    cfg = config_factory()
    assert cfg.supports_read_routing is False
    plugin = SQLSpecPlugin(cfg)
    app_config = plugin.on_app_init(AppConfig())
    assert not app_config.middleware
    assert "db_routing" not in app_config.dependencies


def _import_adapter_config(adapter: str, attr: str) -> Any:
    module = import_module(f"vertebra.extensions.sqlspec.adapters.{adapter}.config")
    return getattr(module, attr)


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("use_secret", [False, True])
async def test_routing_middleware_sticky_primary_headers_and_pin_cookies(
    is_async: bool,
    use_secret: bool,
    tmp_path: "Path",
) -> None:
    """Verify routing middleware applies headers, pins writes to primary, and emits verifiable pin cookies."""
    primary_db = str(tmp_path / f"route_primary_{is_async}_{use_secret}.db")
    replica_db = str(tmp_path / f"route_replica_{is_async}_{use_secret}.db")
    secret = "test-token-placeholder" if use_secret else None
    ext_cfg: dict[str, Any] = {
        "routing_session_key": "db_routing",
        "enable_routing_middleware": True,
        "routing_header": "x-sqlspec-routing",
        "primary_pin_cookie": "db_pin",
    }
    if secret is not None:
        ext_cfg["primary_pin_secret"] = secret

    cfg: Any = (
        AiosqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
        if is_async
        else SqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
    )
    app = Vertebra(plugins=[SQLSpecPlugin(cfg, **ext_cfg)])

    if is_async:

        @app.get("/items")
        async def read_items(db_routing: NamedDependency[Any]) -> list[str]:
            rows = await db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

        @app.post("/items")
        async def write_then_read(db_routing: NamedDependency[Any]) -> list[str]:
            await db_routing.execute("INSERT INTO items (id, source) VALUES (?, ?)", (2, "written"))
            rows = await db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

    else:

        @app.get("/items")
        def read_items_sync(db_routing: NamedDependency[Any]) -> list[str]:
            rows = db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

        @app.post("/items")
        def write_then_read_sync(db_routing: NamedDependency[Any]) -> list[str]:
            db_routing.execute("INSERT INTO items (id, source) VALUES (?, ?)", (2, "written"))
            rows = db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

    async with AsyncTestClient(app) as client:
        if is_async:
            async with cfg.provide_session() as primary_setup:
                await primary_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                await primary_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "primary"))
                await primary_setup.commit()
            async with cfg.provide_replica_session() as replica_setup:
                await replica_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                await replica_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "replica"))
                await replica_setup.commit()
        else:
            with cfg.provide_session() as primary_setup:
                primary_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                primary_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "primary"))
                primary_setup.commit()
            with cfg.provide_replica_session() as replica_setup:
                replica_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                replica_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "replica"))
                replica_setup.commit()

        initial_read = await client.get("/items")
        assert initial_read.status_code == 200
        assert initial_read.json() == ["replica"]
        assert "db_pin" not in initial_read.cookies

        header_primary = await client.get("/items", headers={"x-sqlspec-routing": "primary"})
        assert header_primary.status_code == 200
        assert header_primary.json() == ["primary"]

        write_resp = await client.post("/items")
        assert write_resp.status_code == 200
        assert write_resp.json() == ["primary", "written"]
        pin_cookie = write_resp.cookies.get("db_pin")
        assert pin_cookie is not None
        if secret is not None:
            verified, _ = verify_primary_pin(pin_cookie, secret, bind_key=cfg.bind_key)
            assert verified is True
        else:
            assert pin_cookie == "1"

        pinned_read = await client.get("/items")
        assert pinned_read.status_code == 200
        assert pinned_read.json() == ["primary", "written"]

        if secret is not None:
            forged_read = await client.get("/items", cookies={"db_pin": "tampered-pin-value"})
            assert forged_read.status_code == 200
            assert forged_read.json() == ["replica"]


@pytest.mark.parametrize("is_async", [False, True])
async def test_routing_middleware_default_primary_mode_and_replica_header_override(
    is_async: bool,
    tmp_path: "Path",
) -> None:
    """Verify ``default_routing_mode='primary'`` routes reads to primary unless overridden by header."""
    primary_db = str(tmp_path / f"def_primary_{is_async}.db")
    replica_db = str(tmp_path / f"def_replica_{is_async}.db")
    ext_cfg: dict[str, Any] = {
        "routing_session_key": "db_routing",
        "enable_routing_middleware": True,
        "default_routing_mode": "primary",
        "routing_header": "x-sqlspec-routing",
    }
    cfg: Any = (
        AiosqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
        if is_async
        else SqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
    )
    app = Vertebra(plugins=[SQLSpecPlugin(cfg, **ext_cfg)])

    if is_async:

        @app.get("/items")
        async def read_items(db_routing: NamedDependency[Any]) -> list[str]:
            rows = await db_routing.select("SELECT source FROM items")
            return [str(row["source"]) for row in rows]

    else:

        @app.get("/items")
        def read_items_sync(db_routing: NamedDependency[Any]) -> list[str]:
            rows = db_routing.select("SELECT source FROM items")
            return [str(row["source"]) for row in rows]

    async with AsyncTestClient(app) as client:
        if is_async:
            async with cfg.provide_session() as primary_setup:
                await primary_setup.execute("CREATE TABLE items (source TEXT NOT NULL)")
                await primary_setup.execute("INSERT INTO items (source) VALUES (?)", ("primary",))
                await primary_setup.commit()
            async with cfg.provide_replica_session() as replica_setup:
                await replica_setup.execute("CREATE TABLE items (source TEXT NOT NULL)")
                await replica_setup.execute("INSERT INTO items (source) VALUES (?)", ("replica",))
                await replica_setup.commit()
        else:
            with cfg.provide_session() as primary_setup:
                primary_setup.execute("CREATE TABLE items (source TEXT NOT NULL)")
                primary_setup.execute("INSERT INTO items (source) VALUES (?)", ("primary",))
                primary_setup.commit()
            with cfg.provide_replica_session() as replica_setup:
                replica_setup.execute("CREATE TABLE items (source TEXT NOT NULL)")
                replica_setup.execute("INSERT INTO items (source) VALUES (?)", ("replica",))
                replica_setup.commit()

        default_read = await client.get("/items")
        assert default_read.status_code == 200
        assert default_read.json() == ["primary"]

        replica_override = await client.get("/items", headers={"x-sqlspec-routing": "replica"})
        assert replica_override.status_code == 200
        assert replica_override.json() == ["replica"]


@pytest.mark.parametrize(
    ("build_plugin", "match"),
    [
        (
            lambda: SQLSpecPlugin(
                SqliteConfig(connection_config={"database": ":memory:"}),
                SqliteConfig(connection_config={"database": ":memory:"}, bind_key="analytics"),
                config_options={
                    "default": SQLSpecBindingOptions(replica_pool_key="shared_rep_pool"),
                    "analytics": SQLSpecBindingOptions(replica_pool_key="shared_rep_pool"),
                },
            ),
            r"'shared_rep_pool' \(replica_pool_key of the config with bind_key='analytics'\)",
        ),
        (
            lambda: SQLSpecPlugin(
                SqliteConfig(connection_config={"database": ":memory:"}),
                default_routing_mode=cast("Any", "replica"),
            ),
            "Invalid default_routing_mode",
        ),
        (
            lambda: SQLSpecPlugin(
                SqliteConfig(connection_config={"database": ":memory:"}),
                enable_routing_middleware=cast("Any", "yes"),
            ),
            "enable_routing_middleware must be a boolean",
        ),
        (
            lambda: SQLSpecPlugin(
                SqliteConfig(connection_config={"database": ":memory:"}),
                routing_header="",
            ),
            "routing_header must be None or a non-empty printable ASCII header name",
        ),
        (
            lambda: SQLSpecPlugin(
                SqliteConfig(connection_config={"database": ":memory:"}),
                primary_pin_cookie="",
            ),
            "primary_pin_cookie must be None or a non-empty printable token",
        ),
        (
            lambda: SQLSpecPlugin(
                SqliteConfig(connection_config={"database": ":memory:"}),
                primary_pin_secret="",
            ),
            "primary_pin_secret must be a non-empty str or bytes",
        ),
    ],
)
def test_routing_and_replica_pool_validation_errors(
    build_plugin: "Callable[[], SQLSpecPlugin]",
    match: str,
) -> None:
    """Verify duplicate ``replica_pool_key`` and invalid routing settings raise ``ImproperConfigurationError``."""
    with pytest.raises(ImproperConfigurationError, match=match):
        build_plugin()


def test_native_routing_imports_and_serves_with_litestar_blocked(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: "Path",
) -> None:
    """Verify ``native.py`` routing and replica pool wiring work with every Litestar module blocked."""
    blocked = [
        "litestar",
        "sqlspec.extensions.litestar",
        *(key for key in list(sys.modules) if key.startswith(("litestar.", "sqlspec.extensions.litestar."))),
    ]
    for key in blocked:
        monkeypatch.setitem(sys.modules, key, None)

    primary_db = str(tmp_path / "isolated_primary.db")
    replica_db = str(tmp_path / "isolated_replica.db")
    cfg = SqliteConfig(
        connection_config={"database": primary_db},
        replicas=[{"database": replica_db}],
    )
    app = Vertebra(plugins=[SQLSpecPlugin(cfg, routing_session_key="db_routing", primary_pin_cookie="db_pin")])

    @app.get("/pool")
    def pool(db_replica_pool: NamedDependency[Any], db_routing: NamedDependency[Any]) -> dict[str, Any]:
        rows = db_routing.select("SELECT source FROM items")
        return {"has_pool": db_replica_pool is cfg.replica_groups["default"], "sources": [r["source"] for r in rows]}

    with SyncTestClient(app) as client:
        with cfg.provide_session() as s:
            s.execute("CREATE TABLE items (source TEXT NOT NULL)")
            s.execute("INSERT INTO items (source) VALUES (?)", ("primary",))
            s.commit()
        with cfg.provide_replica_session() as r:
            r.execute("CREATE TABLE items (source TEXT NOT NULL)")
            r.execute("INSERT INTO items (source) VALUES (?)", ("replica",))
            r.commit()
        resp = client.get("/pool")
        assert resp.status_code == 200
        assert resp.json() == {"has_pool": True, "sources": ["replica"]}

    assert all(sys.modules[key] is None for key in blocked)


@pytest.mark.parametrize("is_async", [False, True])
async def test_routing_middleware_pinned_get_does_not_reemit_set_cookie(
    is_async: bool,
    tmp_path: "Path",
) -> None:
    """Verify a pinned GET request carrying the pin cookie does not re-emit ``Set-Cookie``."""
    primary_db = str(tmp_path / f"pin_once_primary_{is_async}.db")
    replica_db = str(tmp_path / f"pin_once_replica_{is_async}.db")
    ext_cfg: dict[str, Any] = {
        "routing_session_key": "db_routing",
        "enable_routing_middleware": True,
        "primary_pin_cookie": "db_pin",
        "primary_pin_secret": "test-token-placeholder",
    }
    cfg: Any = (
        AiosqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
        if is_async
        else SqliteConfig(
            connection_config={"database": primary_db},
            replicas=[{"database": replica_db}],
        )
    )
    app = Vertebra(plugins=[SQLSpecPlugin(cfg, **ext_cfg)])

    if is_async:

        @app.get("/items")
        async def read_items(db_routing: NamedDependency[Any]) -> list[str]:
            rows = await db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

        @app.post("/items")
        async def write_item(db_routing: NamedDependency[Any]) -> list[str]:
            await db_routing.execute("INSERT INTO items (id, source) VALUES (?, ?)", (2, "written"))
            rows = await db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

    else:

        @app.get("/items")
        def read_items_sync(db_routing: NamedDependency[Any]) -> list[str]:
            rows = db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

        @app.post("/items")
        def write_item_sync(db_routing: NamedDependency[Any]) -> list[str]:
            db_routing.execute("INSERT INTO items (id, source) VALUES (?, ?)", (2, "written"))
            rows = db_routing.select("SELECT source FROM items ORDER BY id")
            return [str(row["source"]) for row in rows]

    async with AsyncTestClient(app) as client:
        if is_async:
            async with cfg.provide_session() as primary_setup:
                await primary_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                await primary_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "primary"))
                await primary_setup.commit()
            async with cfg.provide_replica_session() as replica_setup:
                await replica_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                await replica_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "replica"))
                await replica_setup.commit()
        else:
            with cfg.provide_session() as primary_setup:
                primary_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                primary_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "primary"))
                primary_setup.commit()
            with cfg.provide_replica_session() as replica_setup:
                replica_setup.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
                replica_setup.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "replica"))
                replica_setup.commit()

        write_resp = await client.post("/items")
        assert write_resp.status_code == 200
        assert write_resp.json() == ["primary", "written"]
        assert "db_pin" in write_resp.cookies
        assert len(write_resp.get_headers("set-cookie")) == 1

        pinned_get = await client.get("/items")
        assert pinned_get.status_code == 200
        assert pinned_get.json() == ["primary", "written"]
        assert pinned_get.get_headers("set-cookie") == []


async def test_routing_middleware_multi_bind_isolation(tmp_path: "Path") -> None:
    """Verify default-bind routing entries and write-pin cookies do not leak to named binds."""
    default_primary = str(tmp_path / "default_primary.db")
    default_replica = str(tmp_path / "default_replica.db")
    analytics_primary = str(tmp_path / "analytics_primary.db")
    analytics_replica = str(tmp_path / "analytics_replica.db")

    default_cfg = AiosqliteConfig(
        connection_config={"database": default_primary},
        replicas=[{"database": default_replica}],
    )
    analytics_cfg = AiosqliteConfig(
        connection_config={"database": analytics_primary},
        replicas=[{"database": analytics_replica}],
        bind_key="analytics",
    )
    app = Vertebra(
        plugins=[
            SQLSpecPlugin(
                default_cfg,
                analytics_cfg,
                enable_routing_middleware=True,
                default_routing_mode="primary",
                config_options={
                    "default": SQLSpecBindingOptions(
                        routing_session_key="db_routing",
                        primary_pin_cookie="db_pin",
                    ),
                    "analytics": SQLSpecBindingOptions(
                        routing_session_key="analytics_routing",
                        primary_pin_cookie="analytics_pin",
                    ),
                },
            )
        ]
    )

    @app.post("/write-default")
    async def write_default(db_routing: NamedDependency[Any]) -> dict[str, Any]:
        await db_routing.execute("INSERT INTO items (id, source) VALUES (?, ?)", (2, "written"))
        payload = RoutingContext.current()
        assert payload is not None
        analytics_entry = payload.entries.get("analytics")
        default_entry = payload.entries.get(DEFAULT_BIND_KEY)
        return {
            "analytics_mode": analytics_entry.mode if analytics_entry is not None else None,
            "analytics_pinned": analytics_entry.pinned_by_write if analytics_entry is not None else None,
            "default_pinned": default_entry.pinned_by_write if default_entry is not None else None,
        }

    @app.get("/inspect")
    async def inspect_context(analytics_routing: NamedDependency[Any]) -> dict[str, Any]:
        rows = await analytics_routing.select("SELECT source FROM items ORDER BY id")
        payload = RoutingContext.current()
        assert payload is not None
        analytics_entry = payload.entries.get("analytics")
        default_entry = payload.entries.get(DEFAULT_BIND_KEY)
        return {
            "analytics_sources": [str(r["source"]) for r in rows],
            "analytics_pinned": analytics_entry.pinned_by_write if analytics_entry is not None else None,
            "default_pinned": default_entry.pinned_by_write if default_entry is not None else None,
        }

    async with AsyncTestClient(app) as client:
        async with default_cfg.provide_session() as s:
            await s.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
            await s.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "default_primary"))
            await s.commit()
        async with default_cfg.provide_replica_session() as r:
            await r.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
            await r.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "default_replica"))
            await r.commit()
        async with analytics_cfg.provide_session() as s:
            await s.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
            await s.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "analytics_primary"))
            await s.commit()
        async with analytics_cfg.provide_replica_session() as r:
            await r.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, source TEXT NOT NULL)")
            await r.execute("INSERT INTO items (id, source) VALUES (?, ?)", (1, "analytics_replica"))
            await r.commit()

        write_resp = await client.post("/write-default")
        assert write_resp.status_code == 200
        assert write_resp.json() == {
            "analytics_mode": "primary",
            "analytics_pinned": False,
            "default_pinned": True,
        }
        assert "db_pin" in write_resp.cookies
        assert "analytics_pin" not in write_resp.cookies
        assert len(write_resp.get_headers("set-cookie")) == 1

        inspect_resp = await client.get("/inspect")
        assert inspect_resp.status_code == 200
        assert inspect_resp.json() == {
            "analytics_sources": ["analytics_primary"],
            "analytics_pinned": False,
            "default_pinned": True,
        }
        assert inspect_resp.get_headers("set-cookie") == []


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        (None, None),
        (type(None), None),
        (Any, None),
        (object, None),
        (int | str, None),
        (int | None, None),
        (SQLiteAsyncDriver, SQLiteAsyncDriver),
    ],
)
def test_resolve_concrete_type_rejects_non_concrete_annotations(
    candidate: Any,
    expected: type[Any] | None,
) -> None:
    """Verify None, NoneType, Any, object, and unions do not bind concrete DI config types."""
    cfg = types.SimpleNamespace(driver_type=candidate)
    assert _resolve_concrete_type(cfg, "driver_type") is expected


def test_resolve_config_paths_serializes_sys_path_mutations(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Verify concurrent _resolve_config_paths calls serialize sys.path add/remove via _SYS_PATH_LOCK."""
    monkeypatch.chdir(tmp_path)
    cwd = str(tmp_path)
    while cwd in sys.path:
        sys.path.remove(cwd)

    active = 0
    max_active = 0
    state_lock = threading.Lock()
    barrier = threading.Barrier(4)

    def fake_resolve(path: str) -> object:
        nonlocal active, max_active
        assert cwd in sys.path
        with state_lock:
            active += 1
            max_active = max(max_active, active)
        threading.Event().wait(0.02)
        assert cwd in sys.path
        with state_lock:
            active -= 1
        return {"path": path}

    monkeypatch.setattr(cli_sqlspec, "resolve_config_sync", fake_resolve)

    def worker(idx: int) -> None:
        barrier.wait(timeout=5)
        result = cli_sqlspec._resolve_config_paths(f"cfg_{idx}:config")
        assert result == [{"path": f"cfg_{idx}:config"}]

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(worker, idx) for idx in range(4)]
        for future in futures:
            future.result(timeout=5)

    assert max_active == 1
    assert cwd not in sys.path


def test_sqlspec_storage_discovery_preserves_base_path_on_matching_alias() -> None:
    """When StoragePlugin already defines ``storage_alias``, ``storage_base_path`` is preserved on that alias."""
    raw_store = SyncObjectStore("memory://")
    other_store = SyncObjectStore("memory://")
    storage_plugin = StoragePlugin({"tenant_lake": raw_store, "other_bucket": other_store})
    sqlspec_plugin = SQLSpecPlugin(
        SQLiteSyncConfig(path=":memory:", share_pool=False),
        storage_alias="tenant_lake",
        storage_base_path="scoped/prefix",
    )
    Vertebra(plugins=[storage_plugin, sqlspec_plugin])

    reg = get_object_store_registry()
    backend = reg.get("tenant_lake")
    other_backend = reg.get("other_bucket")
    backend.write_bytes_sync("report.txt", b"hello")
    other_backend.write_bytes_sync("root.txt", b"world")
    assert raw_store.get("scoped/prefix/report.txt") == b"hello"
    assert other_store.get("root.txt") == b"world"


def test_sqlspec_companion_discovery_retries_in_on_app_ready_for_late_plugins() -> None:
    """SQLSpecPlugin discovers BrokerPlugin, StoragePlugin, and late state keys registered after it."""
    proxy_cfg = ProxyAsyncConfig(SQLiteAsyncConfig(path=":memory:", share_pool=False, bind_key="late_proxy"))
    sqlspec_plugin = SQLSpecPlugin(
        proxy_cfg,
        storage_alias="late_bucket",
        storage_base_path="late/base",
    )
    late_store = SyncObjectStore("memory://")
    late_broker = BrokerPlugin(BrokerConfig(pool_size=2, max_overflow=0), async_mode=True)
    late_storage = StoragePlugin({"late_bucket": late_store})

    class LateStatePlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.state["db_broker"] = late_broker.transport
            app_config.state["storage_registry"] = late_storage.sync_registry
            app_config.state["storage_plugin"] = late_storage
            return app_config

    Vertebra(plugins=[sqlspec_plugin, LateStatePlugin()])

    assert sqlspec_plugin.broker is late_broker.transport
    assert proxy_cfg.broker is late_broker.transport
    assert sqlspec_plugin.storage_plugin is late_storage
    backend = get_object_store_registry().get("late_bucket")
    backend.write_bytes_sync("entry.bin", b"ok")
    assert late_store.get("late/base/entry.bin") == b"ok"
