"""Unit tests for ``DatabasePlugin`` and lock-safe ``DatabaseRegistry.aclose``."""

from __future__ import annotations

import asyncio
import inspect
import re
import threading
from typing import Any

import pytest

import vertebra.db as db_pkg
import vertebra.framework.database as plugin_mod
from vertebra.db import BaseDatabaseConfig, DatabaseRegistry
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.framework import Vertebra
from vertebra.framework.database import DatabasePlugin
from vertebra.framework.di import DIContext, Provider


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("databases", "alias", "state_key", "expected_async_key", "expected_sync_key"),
    [
        ("sqlite:///:memory:", "default", "db_registry", "db_driver", "db_sync_driver"),
        (SQLiteConfig(path=":memory:"), "default", "db_registry", "db_driver", "db_sync_driver"),
        ("sqlite:///:memory:", "primary", "primary_registry", "primary_driver", "primary_sync_driver"),
    ],
    ids=["single-url", "single-config", "custom-alias-and-state-key"],
)
async def test_database_plugin_single_registration_and_di(
    databases: str | SQLiteConfig,
    alias: str,
    state_key: str,
    expected_async_key: str,
    expected_sync_key: str,
) -> None:
    """Verify single config/URL registration wires state, plain DI callables, and shutdown."""
    plugin = DatabasePlugin(databases, alias=alias, state_key=state_key)
    app = Vertebra(plugins=[plugin])

    assert plugin in app.plugins.init
    assert app.plugins.get(DatabasePlugin) is plugin
    assert plugin.aliases == (alias,)
    assert app.state[state_key] is plugin.registry
    assert app.state["database_plugin"] is plugin
    assert "db_registry" in app.dependencies
    assert expected_async_key in app.dependencies
    assert expected_sync_key in app.dependencies
    assert "db_registry" in app.dependency_registry.providers
    assert expected_async_key in app.dependency_registry.providers
    assert expected_sync_key in app.dependency_registry.providers
    for dep_key in ("db_registry", expected_async_key, expected_sync_key):
        provider = app.dependency_registry.providers[dep_key]
        assert isinstance(provider, Provider)
        assert provider.scope == "app"

    assert app.dependency_context is not None
    resolved_registry = app.dependency_context.solve_sync("db_registry")
    assert resolved_registry is plugin.registry
    assert app.dependency_context.solve_sync(DatabaseRegistry) is plugin.registry

    async_driver = app.dependency_context.solve_sync(expected_async_key)
    sync_driver = app.dependency_context.solve_sync(expected_sync_key)
    assert isinstance(async_driver, AsyncSQLiteDriver)
    assert isinstance(sync_driver, SyncSQLiteDriver)
    assert await async_driver.execute_tuples("SELECT 1") == [(1,)]
    assert sync_driver.execute_tuples("SELECT 2") == [(2,)]

    await app.shutdown()
    assert async_driver.closed is True
    assert sync_driver.closed is True
    assert plugin.registry._drivers == {}
    assert plugin.registry._sync_drivers == {}


@pytest.mark.anyio
@pytest.mark.parametrize(
    "databases",
    [
        {
            "default": SQLiteConfig(path=":memory:"),
            "analytics": SQLiteConfig(path=":memory:"),
        },
        {
            "default": "sqlite:///:memory:",
            "analytics": SQLiteConfig(path=":memory:"),
        },
    ],
    ids=["config-mapping", "mixed-url-and-config-mapping"],
)
async def test_database_plugin_multi_alias_mapping(databases: dict[str, Any]) -> None:
    """Verify multi-alias mappings register distinct async and sync DI providers per alias."""
    plugin = DatabasePlugin(databases)
    app = Vertebra(plugins=[plugin])

    expected_keys = {
        "db_registry",
        "db_driver",
        "db_sync_driver",
        "analytics_driver",
        "analytics_sync_driver",
    }
    assert expected_keys.issubset(app.dependencies.keys())
    assert expected_keys.issubset(app.dependency_registry.providers.keys())
    assert plugin.aliases == ("default", "analytics")

    for dep_key in expected_keys:
        provider = app.dependency_registry.providers[dep_key]
        assert isinstance(provider, Provider)
        assert provider.scope == "app"

    assert app.dependency_context is not None
    default_async = app.dependency_context.solve_sync("db_driver")
    analytics_async = app.dependency_context.solve_sync("analytics_driver")
    default_sync = app.dependency_context.solve_sync("db_sync_driver")
    analytics_sync = app.dependency_context.solve_sync("analytics_sync_driver")

    assert default_async is not analytics_async
    assert default_sync is not analytics_sync
    assert await default_async.execute_tuples("SELECT 10") == [(10,)]
    assert await analytics_async.execute_tuples("SELECT 20") == [(20,)]
    assert default_sync.execute_tuples("SELECT 30") == [(30,)]
    assert analytics_sync.execute_tuples("SELECT 40") == [(40,)]

    await app.shutdown()
    assert default_async.closed is True
    assert analytics_async.closed is True
    assert default_sync.closed is True
    assert analytics_sync.closed is True


@pytest.mark.anyio
async def test_database_plugin_empty_initialization_and_shutdown() -> None:
    """Verify DatabasePlugin(None) initializes cleanly and shuts down with zero drivers opened."""
    plugin = DatabasePlugin(databases=None)
    app = Vertebra(plugins=[plugin])

    assert plugin.aliases == ()
    assert app.state["db_registry"] is plugin.registry
    assert app.state["database_plugin"] is plugin
    assert "db_registry" in app.dependencies
    assert "db_registry" in app.dependency_registry.providers
    assert "db_driver" not in app.dependencies
    assert "db_sync_driver" not in app.dependencies
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("db_registry") is plugin.registry

    await app.shutdown()
    assert plugin.registry._drivers == {}
    assert plugin.registry._sync_drivers == {}


class _NeverOpenConfig(BaseDatabaseConfig, frozen=True, gc=False):
    """Database config stub that records if any driver builder is erroneously invoked."""

    opened: list[str]

    def build_async_driver(self, registry: Any) -> Any:
        _ = registry
        self.opened.append("async")
        msg = "unopened async alias should never be instantiated during shutdown"
        raise AssertionError(msg)

    def build_sync_driver(self, registry: Any) -> Any:
        _ = registry
        self.opened.append("sync")
        msg = "unopened sync alias should never be instantiated during shutdown"
        raise AssertionError(msg)


class _StubDriverConfig(BaseDatabaseConfig, frozen=True, gc=False):
    """Database config returning pre-built async and sync driver doubles via public seams."""

    async_driver: Any
    sync_driver: Any

    def build_async_driver(self, registry: Any) -> Any:
        _ = registry
        return self.async_driver

    def build_sync_driver(self, registry: Any) -> Any:
        _ = registry
        return self.sync_driver


@pytest.mark.anyio
async def test_database_plugin_lazy_shutdown_does_not_open_unaccessed_aliases() -> None:
    """Verify shutdown closes only opened aliases without instantiating unopened aliases."""
    unopened_calls: list[str] = []
    plugin = DatabasePlugin(
        {
            "default": SQLiteConfig(path=":memory:"),
            "analytics": _NeverOpenConfig(opened=unopened_calls),
        }
    )
    app = Vertebra(plugins=[plugin])

    assert app.dependency_context is not None
    opened_async = app.dependency_context.solve_sync("db_driver")
    assert list(plugin.registry._drivers.keys()) == ["default"]
    assert plugin.registry._sync_drivers == {}

    await app.shutdown()

    assert opened_async.closed is True
    assert unopened_calls == []
    assert plugin.registry._drivers == {}
    assert plugin.registry._sync_drivers == {}
    assert plugin.aliases == ("default", "analytics")


@pytest.mark.anyio
async def test_database_registry_aclose_releases_lock_before_closing_drivers() -> None:
    """Verify DatabaseRegistry.aclose clears caches under lock and closes drivers outside the lock."""
    registry = DatabaseRegistry()
    events: list[str] = []
    lock_free_during_async_close = False
    lock_free_during_sync_close = False

    def _check_lock_free_from_other_thread() -> bool:
        acquired = False

        def _probe() -> None:
            nonlocal acquired
            if registry._lock.acquire(blocking=False):
                acquired = True
                registry._lock.release()

        thread = threading.Thread(target=_probe)
        thread.start()
        thread.join(timeout=5.0)
        return acquired

    class _RecordingAsyncDriver:
        async def aclose(self) -> None:
            nonlocal lock_free_during_async_close
            lock_free_during_async_close = _check_lock_free_from_other_thread()
            await asyncio.sleep(0)
            events.append("async_aclose")

    class _RecordingSyncDriver:
        def close(self) -> None:
            nonlocal lock_free_during_sync_close
            lock_free_during_sync_close = _check_lock_free_from_other_thread()
            events.append("sync_close")

    registry.register(
        "default",
        _StubDriverConfig(
            async_driver=_RecordingAsyncDriver(),
            sync_driver=_RecordingSyncDriver(),
        ),
    )
    registry.get_driver("default")
    registry.get_sync_driver("default")

    await registry.aclose()

    assert lock_free_during_async_close is True
    assert lock_free_during_sync_close is True
    assert events == ["async_aclose", "sync_close"]
    assert registry._drivers == {}
    assert registry._sync_drivers == {}


@pytest.mark.anyio
async def test_database_registry_aclose_closes_remaining_drivers_on_error() -> None:
    """Verify a failure closing one driver still closes remaining drivers before re-raising."""
    registry = DatabaseRegistry()
    closed_second = False

    class _FailingDriver:
        async def aclose(self) -> None:
            msg = "simulated close failure"
            raise RuntimeError(msg)

    class _HealthyDriver:
        def close(self) -> None:
            nonlocal closed_second
            closed_second = True

    registry.register(
        "broken",
        _StubDriverConfig(
            async_driver=_FailingDriver(),
            sync_driver=_HealthyDriver(),
        ),
    )
    registry.get_driver("broken")
    registry.get_sync_driver("broken")

    with pytest.raises(RuntimeError, match="simulated close failure"):
        await registry.aclose()

    assert closed_second is True
    assert registry._drivers == {}
    assert registry._sync_drivers == {}


@pytest.mark.parametrize(
    "bad_input",
    [
        "bogus://localhost",
        "unknown://host",
        {"default": "unknown://host"},
    ],
    ids=["bogus-scheme", "unknown-scheme", "mapping-unknown-scheme"],
)
def test_database_plugin_rejects_invalid_url_scheme(bad_input: str | dict[str, str]) -> None:
    """Verify unsupported URL schemes raise ValueError immediately during plugin construction."""
    with pytest.raises(ValueError, match="Unsupported database URL scheme"):
        DatabasePlugin(bad_input)


@pytest.mark.anyio
async def test_database_plugin_preserves_existing_registry_and_dependency_overrides() -> None:
    """Verify custom registries and explicit user dependency overrides are preserved."""
    shared_registry = DatabaseRegistry()
    shared_registry.register("legacy", SQLiteConfig(path=":memory:"))

    sentinel_driver = object()
    plugin = DatabasePlugin(
        {"default": SQLiteConfig(path=":memory:")},
        registry=shared_registry,
    )
    app = Vertebra(
        dependencies={"db_driver": lambda: sentinel_driver},
        plugins=[plugin],
    )

    assert plugin.registry is shared_registry
    assert plugin.aliases == ("legacy", "default")
    with DIContext(app.dependency_registry, "handler", parent=app.dependency_context) as ctx:
        assert ctx.solve_sync("db_driver") is sentinel_driver
    assert app.dependency_context is not None
    assert isinstance(app.dependency_context.solve_sync("legacy_driver"), AsyncSQLiteDriver)

    await app.shutdown()


def test_database_plugin_lives_in_framework_layer_and_uses_provider() -> None:
    """Verify DatabasePlugin stays out of the engine-agnostic vertebra.db exports and registers DI v3 providers."""
    assert "DatabasePlugin" not in db_pkg.__all__
    assert not hasattr(db_pkg, "DatabasePlugin")
    assert "Provide" not in vars(plugin_mod)
    assert "Provider" in vars(plugin_mod)
    source = inspect.getsource(plugin_mod)
    assert re.search(r"\bProvide\b", source) is None
