"""Shared Vite and Inertia extension base for Starlette and FastAPI."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.extensions._web.state import set_app_state_attr
from vertebra.framework.vite import ViteBridge, ViteConfig

if TYPE_CHECKING:
    from pathlib import Path

    from vertebra.build._assets import AssetManifest, EarlyHintsSpec
    from vertebra.framework.inertia import InertiaConfig

__all__ = ("BaseViteExtension",)


class BaseViteExtension:
    """Shared Vite/Inertia integration attaching bridge, manifest, and EarlyHints to ``app.state``."""

    __slots__ = ("_bridge", "_inertia_config")

    def __init__(
        self,
        *,
        manifest_path: str | Path | None = None,
        manifest: AssetManifest | None = None,
        early_hints: EarlyHintsSpec | None = None,
        inertia_config: InertiaConfig | None = None,
        config: ViteConfig | None = None,
    ) -> None:
        resolved_config = config or ViteConfig(manifest_path=manifest_path)
        self._bridge = ViteBridge(resolved_config, manifest=manifest)
        if early_hints is not None:
            self._bridge._early_hints = early_hints
        self._inertia_config = inertia_config

    @property
    def bridge(self) -> ViteBridge:
        """Return the underlying neutral ``ViteBridge``."""
        return self._bridge

    @property
    def manifest(self) -> AssetManifest | None:
        """Return the loaded ``AssetManifest`` when available."""
        return self._bridge.manifest

    @property
    def early_hints(self) -> EarlyHintsSpec:
        """Return the active ``EarlyHintsSpec``."""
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
