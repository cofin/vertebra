"""Shared Vite and Inertia extension base for Starlette and FastAPI."""

from typing import TYPE_CHECKING, Any

from vertebra.extensions.web.state import set_app_state_attr
from vertebra.framework.frontend.vite import ViteBridge, ViteConfig, register_vite_bridge

if TYPE_CHECKING:
    from pathlib import Path

    from vertebra.framework.frontend.assets import AssetManifest, EarlyHintsSpec
    from vertebra.framework.frontend.inertia import InertiaConfig

__all__ = (
    "BaseViteExtension",
    "FastAPIViteExtension",
    "ViteExtension",
)


class BaseViteExtension:
    """Shared Vite/Inertia integration attaching bridge, manifest, and EarlyHints to ``app.state``."""

    __slots__ = ("_bridge", "_inertia_config")

    def __init__(
        self,
        config: ViteConfig | None = None,
        *,
        manifest_path: "str | Path | None" = None,
        manifest: "AssetManifest | None" = None,
        early_hints: "EarlyHintsSpec | None" = None,
        inertia_config: "InertiaConfig | None" = None,
    ) -> None:
        resolved_config = config or ViteConfig(manifest_path=manifest_path)
        self._bridge = ViteBridge(resolved_config, manifest=manifest)
        if early_hints is not None:
            self._bridge._early_hints = early_hints
        self._inertia_config = inertia_config

    @property
    def bridge(self) -> ViteBridge:
        """Underlying neutral ``ViteBridge``."""
        return self._bridge

    @property
    def config(self) -> ViteConfig:
        """Active ``ViteConfig``."""
        return self._bridge.config

    @property
    def manifest(self) -> "AssetManifest | None":
        """Loaded ``AssetManifest`` when available."""
        return self._bridge.manifest

    @property
    def early_hints(self) -> "EarlyHintsSpec":
        """Active ``EarlyHintsSpec``."""
        return self._bridge.early_hints

    def hmr_client_tag(self, *, csp_nonce: str | None = None) -> str:
        """Return the Vite HMR client script tag via the underlying ``ViteBridge``."""
        return self._bridge.hmr_client_tag(csp_nonce=csp_nonce)

    def asset_tags(
        self,
        entry: str,
        *,
        csp_nonce: str | None = None,
        preload_dynamic: bool | None = None,
    ) -> str:
        """Return script and link HTML tags for ``entry`` via the underlying ``ViteBridge``."""
        return self._bridge.asset_tags(
            entry,
            csp_nonce=csp_nonce,
            preload_dynamic=preload_dynamic,
        )

    def _attach_state(self, app: Any) -> Any:
        set_app_state_attr(app, "vite", self)
        set_app_state_attr(app, "vite_bridge", self._bridge)
        set_app_state_attr(app, "asset_manifest", self._bridge.manifest)
        set_app_state_attr(app, "early_hints", self._bridge.early_hints)
        return app


class ViteExtension(BaseViteExtension):
    """Attaches ``ViteBridge``, ``AssetManifest``, and ``EarlyHintsSpec`` to a Starlette or FastAPI app."""

    __slots__ = ()

    def init_app(
        self,
        app: Any,
        *,
        bridge_name: str = "default",
        register_bridge: bool = True,
    ) -> Any:
        """Optionally register the bridge under ``bridge_name`` and attach Vite state to ``app.state``."""
        if register_bridge:
            register_vite_bridge(self._bridge, name=bridge_name)
        return self._attach_state(app)


class FastAPIViteExtension(ViteExtension):
    """FastAPI ``ViteExtension`` attaching app state without registering the global default bridge by default."""

    __slots__ = ()

    def init_app(
        self,
        app: Any,
        *,
        bridge_name: str = "default",
        register_bridge: bool = False,
    ) -> Any:
        """Attach Vite state to ``app.state`` and optionally register the bridge under ``bridge_name``."""
        return super().init_app(app, bridge_name=bridge_name, register_bridge=register_bridge)
