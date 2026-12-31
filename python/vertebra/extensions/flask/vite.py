"""Vite asset manifest and Jinja2 template context processor for Flask applications."""

from typing import TYPE_CHECKING, Any

from vertebra.extensions.web.vite import BaseViteExtension
from vertebra.framework.frontend.vite import (
    AssetManifest,
    EarlyHintsSpec,
    ViteBridge,
    ViteConfig,
    clear_vite_bridges,
    get_active_vite_bridge,
    get_vertebra_client_path,
    get_vertebra_client_vite_aliases,
    register_vite_bridge,
    vite_asset,
    vite_hmr_client,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from flask import Flask

__all__ = (
    "AssetManifest",
    "EarlyHintsSpec",
    "ViteAssetBridge",
    "ViteBridge",
    "ViteConfig",
    "attach_vite",
    "clear_vite_bridges",
    "get_active_vite_bridge",
    "get_vertebra_client_path",
    "get_vertebra_client_vite_aliases",
    "register_vite_bridge",
    "vite_asset",
    "vite_hmr_client",
)


class ViteAssetBridge(BaseViteExtension):
    """Resolves Vite manifest assets and HMR tags for Flask Jinja2 templates."""

    __slots__ = ()


def attach_vite(
    app: "Flask | Any",
    config: ViteConfig | None = None,
    *,
    attribute: str = "vite",
    bridge_name: str = "default",
) -> ViteAssetBridge:
    """Attach a ``ViteAssetBridge`` to a Flask app and register Jinja2 template helpers."""
    ensure_module("flask", package="flask")
    bridge = ViteAssetBridge(config or ViteConfig())
    register_vite_bridge(bridge.bridge, name=bridge_name)
    setattr(app, attribute, bridge)
    extensions = getattr(app, "extensions", None)
    if isinstance(extensions, dict):
        extensions["vertebra_vite"] = bridge

    if hasattr(app, "context_processor") and callable(app.context_processor):

        def _inject_vite_helpers() -> dict[str, Any]:
            return {
                "vite_hmr_client": bridge.hmr_client_tag,
                "vite_asset": bridge.asset_tags,
            }

        app.context_processor(_inject_vite_helpers)

    return bridge
