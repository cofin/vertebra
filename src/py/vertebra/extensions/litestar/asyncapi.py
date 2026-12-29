"""Vertebra AsyncAPI extension for litestar-asyncapi."""

from typing import TYPE_CHECKING, Any, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from litestar_asyncapi import AsyncAPIConfig, AsyncAPIPlugin

__all__ = ("create_asyncapi_plugin",)


def create_asyncapi_plugin(
    config: "AsyncAPIConfig | None" = None,
    *,
    title: str = "Vertebra AsyncAPI",
    version: str = "1.0.0",
    path: str = "/asyncapi",
    **kwargs: Any,
) -> "AsyncAPIPlugin":
    """Create an AsyncAPIPlugin configured for Vertebra message and channel schemas."""
    asyncapi_mod = ensure_module("litestar_asyncapi", package="litestar-asyncapi")
    if config is not None:
        return cast("AsyncAPIPlugin", asyncapi_mod.AsyncAPIPlugin(config))

    config_mod = ensure_module("litestar_asyncapi.config", package="litestar-asyncapi")
    resolved_config = asyncapi_mod.AsyncAPIConfig(
        title=title,
        version=version,
        docs=config_mod.DocsConfig(path=path),
        **kwargs,
    )
    return cast("AsyncAPIPlugin", asyncapi_mod.AsyncAPIPlugin(resolved_config))
