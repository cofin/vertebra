"""Centralized Litestar v2 and v3 compatibility and internal-attribute guards."""

import inspect
import threading
from collections.abc import Callable
from typing import Any, cast

from vertebra.typing import Empty
from vertebra.utils.module_loader import import_optional

__all__ = (
    "call_handler_accepts_v3_args",
    "clear_handler_dependency_context",
    "controller_accepts_owner",
    "get_channels_plugin_backend",
    "get_litestar_empty",
    "get_litestar_exception_cls",
    "get_scope_connection_state",
    "get_scope_state_cls",
    "get_store_entry",
    "is_empty_sentinel",
    "make_di_provider",
    "rebuild_routing_trie",
    "register_store",
    "resolve_handler_attr",
    "set_channels_plugin_backend",
    "supports_v2_layer_resolution",
)

_UNRESOLVED: Any = object()
_CACHE_LOCK = threading.Lock()
_CACHED_SCOPE_STATE: Any = _UNRESOLVED
_CACHED_LITESTAR_EMPTY: Any = _UNRESOLVED
_CACHED_LITESTAR_EXCEPTION: Any = _UNRESOLVED
_CACHED_TRIE_TYPES: Any = _UNRESOLVED


def supports_v2_layer_resolution(handler: Any) -> bool:
    """Return True when ``handler`` exposes Litestar v2 ``ownership_layers`` resolution."""
    return hasattr(handler, "ownership_layers")


def is_empty_sentinel(value: Any) -> bool:
    """Return True when ``value`` is ``None`` or a Litestar or Vertebra ``Empty`` sentinel."""
    if value is None or value is Empty:
        return True
    type_name = getattr(type(value), "__name__", "")
    val_name = getattr(value, "name", "")
    return type_name in ("EmptyType", "_EmptyEnum", "Empty") or val_name == "EMPTY"


def get_litestar_empty() -> Any:
    """Return ``litestar.types.Empty`` when installed, falling back to Vertebra's ``Empty``."""
    global _CACHED_LITESTAR_EMPTY
    cached = _CACHED_LITESTAR_EMPTY
    if cached is not _UNRESOLVED:
        return cached
    with _CACHE_LOCK:
        cached = _CACHED_LITESTAR_EMPTY
        if cached is not _UNRESOLVED:
            return cached
        types_mod = import_optional("litestar.types")
        resolved = getattr(types_mod, "Empty", Empty) if types_mod is not None else Empty
        _CACHED_LITESTAR_EMPTY = resolved
        return resolved


def get_litestar_exception_cls() -> type[BaseException] | None:
    """Return ``litestar.exceptions.LitestarException`` when importable, else ``None``."""
    global _CACHED_LITESTAR_EXCEPTION
    cached = _CACHED_LITESTAR_EXCEPTION
    if cached is not _UNRESOLVED:
        return cast("type[BaseException] | None", cached)
    with _CACHE_LOCK:
        cached = _CACHED_LITESTAR_EXCEPTION
        if cached is not _UNRESOLVED:
            return cast("type[BaseException] | None", cached)
        exc_mod = import_optional("litestar.exceptions")
        resolved = getattr(exc_mod, "LitestarException", None) if exc_mod is not None else None
        if not (isinstance(resolved, type) and issubclass(resolved, BaseException)):
            resolved = None
        _CACHED_LITESTAR_EXCEPTION = resolved
        return resolved


def get_scope_state_cls() -> type[Any] | None:
    """Return private ``litestar.utils.scope.state.ScopeState`` when available, else ``None``."""
    global _CACHED_SCOPE_STATE
    cached = _CACHED_SCOPE_STATE
    if cached is not _UNRESOLVED:
        return cast("type[Any] | None", cached)
    with _CACHE_LOCK:
        cached = _CACHED_SCOPE_STATE
        if cached is not _UNRESOLVED:
            return cast("type[Any] | None", cached)
        state_mod = import_optional("litestar.utils.scope.state")
        resolved = getattr(state_mod, "ScopeState", None) if state_mod is not None else None
        if not isinstance(resolved, type):
            resolved = None
        _CACHED_SCOPE_STATE = resolved
        return resolved


def get_scope_connection_state(scope: Any) -> Any:
    """Return Litestar's per-connection scope state object when present on ``scope``."""
    state_obj = scope.get("state")
    if state_obj is None or not hasattr(state_obj, "get"):
        return None
    return state_obj.get("_ls_connection_state")


def clear_handler_dependency_context(scope: Any) -> None:
    """Reset ``handler_dependency_context`` on Litestar's connection scope state when present."""
    scope_state = get_scope_connection_state(scope)
    if scope_state is not None and hasattr(scope_state, "handler_dependency_context"):
        scope_state.handler_dependency_context = get_litestar_empty()


def make_di_provider(
    factory: Callable[[], Any],
    *,
    key: str,
    app_config: Any = None,
    sync_to_thread: bool = False,
) -> Any:
    """Wrap ``factory`` in Litestar v3 ``Provider``, v2 ``Provide``, or return it unchanged."""
    di_mod = import_optional("litestar.di")
    provider_cls = getattr(di_mod, "Provider", None) if di_mod is not None else None
    if provider_cls is not None:
        dependency_scopes = getattr(app_config, "dependency_scopes", None) if app_config is not None else None
        scope: Any = "app"
        if dependency_scopes and "app" not in dependency_scopes:
            scope = dependency_scopes[0]
        return provider_cls(
            factory,
            key=key,
            scope=scope,
            sync_to_thread=sync_to_thread,
        )
    provide_cls = getattr(di_mod, "Provide", None) if di_mod is not None else None
    if provide_cls is not None:
        return provide_cls(factory, sync_to_thread=sync_to_thread)
    return factory


def resolve_handler_attr(
    handler: Any,
    attr_names: str | tuple[str, ...],
    resolve_name: str | None = None,
    *,
    default: Any = None,
) -> Any:
    """Resolve a handler attribute across Litestar v2 resolvers and v3 direct fields.

    Swallows ``LitestarException`` raised by v2 ``resolve_*`` methods on unregistered
    handlers whose ownership chain contains an ``Empty`` sentinel, then falls back to
    reading ``attr_names`` directly.
    """
    if resolve_name is not None and supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, resolve_name, None)
        if callable(resolve_fn):
            exc_cls = get_litestar_exception_cls()
            if exc_cls is not None:
                try:
                    return resolve_fn()
                except exc_cls:
                    pass
            else:
                return resolve_fn()
    names = (attr_names,) if isinstance(attr_names, str) else attr_names
    for name in names:
        if hasattr(handler, name):
            val = getattr(handler, name)
            if not is_empty_sentinel(val):
                return val
    return default


def controller_accepts_owner(controller_cls: type[Any]) -> bool:
    """Return True when a Litestar ``Controller`` initializer accepts an ``owner`` argument."""
    try:
        params = inspect.signature(controller_cls.__init__).parameters
    except (TypeError, ValueError):
        return False
    return "owner" in params


def call_handler_accepts_v3_args(handler: Any) -> bool:
    """Return True when ``handler._call_handler_function`` expects Litestar v3 arguments."""
    call_fn = getattr(handler, "_call_handler_function", None)
    if not callable(call_fn):
        return False
    try:
        params = inspect.signature(call_fn).parameters
    except (TypeError, ValueError):
        return False
    return "handler_context" in params or len(params) >= 3


def rebuild_routing_trie(app: Any) -> bool:
    """Rebuild Litestar's internal ASGI routing trie when its private hooks exist.

    Returns ``False`` without raising when Litestar's internal trie module or router
    attributes are unavailable so callers can leave ASGI routing untouched.
    """
    asgi_router = getattr(app, "asgi_router", None)
    if asgi_router is None:
        return False
    trie_types = _get_trie_types_mod()
    create_node = getattr(trie_types, "create_node", None) if trie_types is not None else None
    construct_fn = getattr(asgi_router, "construct_routing_trie", None)
    if not callable(create_node) or not callable(construct_fn):
        return False
    try:
        for attr in ("_registered_routes", "_plain_routes", "_mount_routes"):
            collection = getattr(asgi_router, attr, None)
            if isinstance(collection, set | dict):
                collection.clear()
        asgi_router.root_route_map_node = create_node()
        if hasattr(asgi_router, "_trie_initialized"):
            asgi_router._trie_initialized = True
        construct_fn()
        create_handler = getattr(app, "_create_asgi_handler", None)
        if callable(create_handler):
            app.asgi_handler = create_handler()
    except (AttributeError, TypeError):
        return False
    return True


def get_store_entry(stores: Any, name: str) -> tuple[bool, Any]:
    """Read an existing store without invoking ``StoreRegistry`` default-factory creation."""
    internal_dict = getattr(stores, "_stores", None)
    if isinstance(internal_dict, dict):
        return True, internal_dict.get(name)
    if isinstance(stores, dict):
        return True, stores.get(name)
    return False, None


def register_store(stores: Any, name: str, replacement: Any) -> bool:
    """Register or replace a store via ``StoreRegistry.register(..., allow_override=True)``."""
    register_fn = getattr(stores, "register", None)
    if callable(register_fn):
        try:
            register_fn(name, replacement, allow_override=True)
        except TypeError:
            pass
        else:
            return True
    internal_dict = getattr(stores, "_stores", None)
    if isinstance(internal_dict, dict):
        internal_dict[name] = replacement
        return True
    if isinstance(stores, dict):
        stores[name] = replacement
        return True
    return False


def get_channels_plugin_backend(plugin: Any) -> Any:
    """Return the backend attached to a Litestar ``ChannelsPlugin`` when exposed."""
    return getattr(plugin, "_backend", None)


def set_channels_plugin_backend(plugin: Any, backend: Any) -> bool:
    """Replace the backend attached to a Litestar ``ChannelsPlugin`` when writable."""
    try:
        plugin._backend = backend
    except (AttributeError, TypeError):
        return False
    return True


def _get_trie_types_mod() -> Any:
    global _CACHED_TRIE_TYPES
    cached = _CACHED_TRIE_TYPES
    if cached is not _UNRESOLVED:
        return cached
    with _CACHE_LOCK:
        cached = _CACHED_TRIE_TYPES
        if cached is not _UNRESOLVED:
            return cached
        resolved = import_optional("litestar._asgi.routing_trie.types")
        _CACHED_TRIE_TYPES = resolved
        return resolved
