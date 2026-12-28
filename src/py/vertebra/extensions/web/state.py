"""Shared application state and mount-path helpers for ASGI web extensions."""

import contextlib
from types import SimpleNamespace
from typing import Any

from vertebra.framework.realtime.channels import ChannelsBackend, create_channels_backend
from vertebra.framework.storage import (
    AsyncObjectStore,
    AsyncStorageRegistry,
    MemoryConfig,
    StorageConfig,
    SyncObjectStore,
    SyncStorageRegistry,
)
from vertebra.server.channels import ChannelBus

__all__ = (
    "attach_channels",
    "attach_state_channels",
    "attach_state_storage",
    "ensure_app_state",
    "get_state_item",
    "join_mount_path",
    "set_app_state_attr",
    "set_state_item",
)


def ensure_app_state(app: Any) -> Any:
    """Return ``app.state``, initializing a ``SimpleNamespace`` when absent."""
    state = getattr(app, "state", None)
    if state is None:
        state = SimpleNamespace()
        with contextlib.suppress(AttributeError, TypeError):
            app.state = state
    return state


def set_state_item(state: Any, key: str, value: Any) -> None:
    """Store ``value`` under ``key`` on a mapping or attribute-based state container."""
    if isinstance(state, dict):
        state[key] = value
        return
    try:
        setattr(state, key, value)
    except (AttributeError, TypeError):
        if hasattr(state, "__setitem__"):
            state[key] = value


def get_state_item(state: Any, key: str) -> Any:
    """Read ``key`` from a mapping or attribute-based state container, returning ``None`` if missing."""
    if state is None:
        return None
    if isinstance(state, dict):
        return state.get(key)
    if hasattr(state, key):
        return getattr(state, key)
    if hasattr(state, "get"):
        return state.get(key)
    return None


def set_app_state_attr(app: Any, key: str, value: Any) -> None:
    """Assign ``key`` on ``app.state`` supporting both mapping and attribute namespaces."""
    state = getattr(app, "state", None)
    if state is None:
        return
    if isinstance(state, dict):
        state[key] = value
    else:
        setattr(state, key, value)


def attach_state_channels(
    app: Any,
    backend_cls: type[Any],
    backend: Any = None,
    *,
    url: str | None = None,
    history: int = 0,
    notification_source: Any = None,
    sync_notification_source: Any = None,
    change_source: Any = None,
    change_feed: Any = None,
    node_id: str | None = None,
    maxsize: int = 256,
    **kwargs: Any,
) -> Any:
    """Resolve and attach a channels backend instance onto ``app.state.channels``."""
    if isinstance(backend, (backend_cls, ChannelBus)):
        resolved = backend
    elif (
        isinstance(backend, str)
        or url is not None
        or notification_source is not None
        or sync_notification_source is not None
    ):
        raw_backend = create_channels_backend(
            backend=backend,
            url=url,
            history=history,
            notification_source=notification_source,
            sync_notification_source=sync_notification_source,
            change_source=change_source,
            change_feed=change_feed,
            node_id=node_id,
            maxsize=maxsize,
            **kwargs,
        )
        resolved = backend_cls(
            backend=raw_backend,
            history=history,
            notification_source=raw_backend.notification_source,
            sync_notification_source=raw_backend.sync_notification_source,
            change_source=raw_backend.change_source,
            change_feed=raw_backend.change_feed,
            node_id=raw_backend.node_id,
            maxsize=maxsize,
        )
    else:
        resolved = backend_cls()
    set_app_state_attr(app, "channels", resolved)
    return resolved


def attach_channels(
    app: Any,
    backend: Any = None,
    *,
    url: str | None = None,
    history: int = 0,
    notification_source: Any = None,
    sync_notification_source: Any = None,
    change_source: Any = None,
    change_feed: Any = None,
    node_id: str | None = None,
    maxsize: int = 256,
    **kwargs: Any,
) -> ChannelsBackend | ChannelBus:
    """Attach a ``ChannelsBackend`` instance to ``app.state.channels``."""
    resolved: ChannelsBackend | ChannelBus = attach_state_channels(
        app,
        ChannelsBackend,
        backend,
        url=url,
        history=history,
        notification_source=notification_source,
        sync_notification_source=sync_notification_source,
        change_source=change_source,
        change_feed=change_feed,
        node_id=node_id,
        maxsize=maxsize,
        **kwargs,
    )
    return resolved


def attach_state_storage(
    app: Any,
    store_or_registry: SyncStorageRegistry
    | AsyncStorageRegistry
    | SyncObjectStore
    | AsyncObjectStore
    | StorageConfig
    | str
    | None = None,
    *,
    async_mode: bool = False,
) -> SyncStorageRegistry | AsyncStorageRegistry:
    """Attach a ``SyncStorageRegistry`` or ``AsyncStorageRegistry`` onto ``app.state.storage``."""
    registry: SyncStorageRegistry | AsyncStorageRegistry
    if isinstance(store_or_registry, (SyncStorageRegistry, AsyncStorageRegistry)):
        registry = store_or_registry
    elif async_mode or isinstance(store_or_registry, AsyncObjectStore):
        registry = AsyncStorageRegistry(default_store=store_or_registry or MemoryConfig())
    else:
        registry = SyncStorageRegistry(default_store=store_or_registry or MemoryConfig())
    set_app_state_attr(app, "storage", registry)
    return registry


def join_mount_path(prefix: str, path: str) -> str:
    """Join a mount ``prefix`` and child route ``path`` without duplicate slashes."""
    clean_prefix = prefix.rstrip("/")
    clean_path = path if path.startswith("/") else f"/{path}"
    if not clean_prefix:
        return clean_path
    if clean_path == "/":
        return clean_prefix or "/"
    return f"{clean_prefix}{clean_path}"
