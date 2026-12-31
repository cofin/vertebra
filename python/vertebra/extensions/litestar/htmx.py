"""Vertebra HTMX extension for litestar-htmx."""

from typing import TYPE_CHECKING, Any, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from litestar_htmx import HTMXConfig, HTMXPlugin

__all__ = ("create_htmx_plugin",)


def create_htmx_plugin(
    config: "HTMXConfig | None" = None,
    **kwargs: Any,
) -> "HTMXPlugin":
    """Create an HTMXPlugin instance configured for Vertebra applications."""
    htmx_mod = ensure_module("litestar_htmx", package="litestar-htmx")
    if config is not None:
        return cast("HTMXPlugin", htmx_mod.HTMXPlugin(config))

    resolved_config = htmx_mod.HTMXConfig(**kwargs)
    return cast("HTMXPlugin", htmx_mod.HTMXPlugin(resolved_config))
