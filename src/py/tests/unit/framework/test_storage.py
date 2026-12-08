"""Unit tests for StoragePlugin registry and named object store bindings."""

from __future__ import annotations

from vertebra.framework._app import Vertebra
from vertebra.framework.storage import AsyncStorageRegistry, MemoryConfig, StoragePlugin, SyncStorageRegistry
from vertebra.storage import AsyncObjectStore, SyncObjectStore


def test_storage_plugin_registers_registries_and_named_object_stores() -> None:
    """StoragePlugin exposes both registries, the default object stores, and one named key per alias."""
    app = Vertebra(plugins=[StoragePlugin({"uploads": MemoryConfig(), "avatars": "memory://"}, default_name="uploads")])
    assert app.dependency_context is not None
    solve = app.dependency_context.solve_sync
    async_registry = solve(AsyncStorageRegistry)
    sync_registry = solve(SyncStorageRegistry)
    assert async_registry is app.state["storage_registry"]
    assert sync_registry is app.state["sync_storage_registry"]
    assert solve(AsyncObjectStore) is async_registry["uploads"]
    assert solve(SyncObjectStore) is sync_registry["uploads"]
    assert solve("storage") is async_registry["uploads"]
    assert solve("sync_storage") is sync_registry["uploads"]
    assert solve("avatars_storage") is async_registry["avatars"]
    assert solve("avatars_sync_storage") is sync_registry["avatars"]
