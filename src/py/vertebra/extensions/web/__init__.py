"""Framework-neutral internal helpers shared across Vertebra web framework extensions."""

from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.extensions.web.asgi_mcp import mount_asgi_mcp_routes
    from vertebra.extensions.web.asgi_plugin import (
        BaseAsgiOffloadMiddleware,
        TrackedAsgiSend,
        wrap_asgi_lifespan,
    )
    from vertebra.extensions.web.cache_codec import (
        CacheSerializer,
        decode_framed_value,
        encode_framed_value,
    )
    from vertebra.extensions.web.cache_store import LockedCacheStoreAdapter
    from vertebra.extensions.web.sync_bridge import run_coro_sync
    from vertebra.extensions.web.wsgi_offload import (
        build_wsgi_offload_plan,
        evaluate_wsgi_offload,
    )

__all__ = (
    "BaseAsgiOffloadMiddleware",
    "CacheSerializer",
    "LockedCacheStoreAdapter",
    "TrackedAsgiSend",
    "build_wsgi_offload_plan",
    "decode_framed_value",
    "encode_framed_value",
    "evaluate_wsgi_offload",
    "mount_asgi_mcp_routes",
    "run_coro_sync",
    "wrap_asgi_lifespan",
)

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "BaseAsgiOffloadMiddleware": ("vertebra.extensions.web.asgi_plugin", "BaseAsgiOffloadMiddleware"),
    "CacheSerializer": ("vertebra.extensions.web.cache_codec", "CacheSerializer"),
    "LockedCacheStoreAdapter": ("vertebra.extensions.web.cache_store", "LockedCacheStoreAdapter"),
    "TrackedAsgiSend": ("vertebra.extensions.web.asgi_plugin", "TrackedAsgiSend"),
    "build_wsgi_offload_plan": ("vertebra.extensions.web.wsgi_offload", "build_wsgi_offload_plan"),
    "decode_framed_value": ("vertebra.extensions.web.cache_codec", "decode_framed_value"),
    "encode_framed_value": ("vertebra.extensions.web.cache_codec", "encode_framed_value"),
    "evaluate_wsgi_offload": ("vertebra.extensions.web.wsgi_offload", "evaluate_wsgi_offload"),
    "mount_asgi_mcp_routes": ("vertebra.extensions.web.asgi_mcp", "mount_asgi_mcp_routes"),
    "run_coro_sync": ("vertebra.extensions.web.sync_bridge", "run_coro_sync"),
    "wrap_asgi_lifespan": ("vertebra.extensions.web.asgi_plugin", "wrap_asgi_lifespan"),
}


def __getattr__(name: str) -> Any:
    """Lazily resolve shared web extension primitives on demand."""
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, attr_name = target
    return getattr(ensure_module(module_name), attr_name)
