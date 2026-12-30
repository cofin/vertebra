"""Vertebra Vite extension with wheel-native @vertebra/client asset resolution and static hooks."""

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from vertebra.extensions.litestar._bindings import LazyHostBinder
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from litestar_vite import ViteConfig as LitestarViteConfig
    from litestar_vite import VitePlugin

    from vertebra.framework.frontend.vite import (
        PROTECTED_METADATA_FILENAMES,
        AssetManifest,
        EarlyHintsSpec,
        ManifestEntry,
        ResolvedAssetTags,
        ViteBridge,
        ViteConfig,
        escape_html_json,
        get_vertebra_client_path,
        get_vertebra_client_vite_aliases,
        is_fingerprinted_asset,
        is_protected_build_metadata_path,
    )

    class BundlerVitePlugin(VitePlugin):
        """Slotted VitePlugin subclass exposing resolved @vertebra/client aliases."""

        __slots__ = ("client_aliases",)

        client_aliases: dict[str, str]

        def __init__(
            self,
            config: LitestarViteConfig | None = None,
            *,
            client_aliases: dict[str, str] | None = None,
        ) -> None: ...


__all__ = (
    "PROTECTED_METADATA_FILENAMES",
    "AssetManifest",
    "BundlerVitePlugin",
    "EarlyHintsSpec",
    "ManifestEntry",
    "ResolvedAssetTags",
    "ViteBridge",
    "ViteConfig",
    "create_vite_plugin",
    "escape_html_json",
    "get_vertebra_client_path",
    "get_vertebra_client_vite_aliases",
    "is_fingerprinted_asset",
    "is_protected_build_metadata_path",
)

_FRAMEWORK_EXPORTS = frozenset(
    {
        "PROTECTED_METADATA_FILENAMES",
        "AssetManifest",
        "EarlyHintsSpec",
        "ManifestEntry",
        "ResolvedAssetTags",
        "ViteBridge",
        "ViteConfig",
        "escape_html_json",
        "get_vertebra_client_path",
        "get_vertebra_client_vite_aliases",
        "is_fingerprinted_asset",
        "is_protected_build_metadata_path",
    }
)


def create_vite_plugin(
    config: "LitestarViteConfig | None" = None,
    *,
    bundle_dir: str | Path = "public",
    resource_dir: str | Path = "resources",
    include_client_alias: bool = True,
    **kwargs: Any,
) -> "BundlerVitePlugin":
    """Create a slotted BundlerVitePlugin configured with @vertebra/client asset paths."""
    plugin_cls = cast("type[BundlerVitePlugin]", __getattr__("BundlerVitePlugin"))
    aliases_fn = __getattr__("get_vertebra_client_vite_aliases")
    aliases = aliases_fn() if include_client_alias else {}
    if config is not None:
        return plugin_cls(config, client_aliases=aliases)

    vite_mod = ensure_module("litestar_vite", package="litestar-vite")
    config_mod = import_optional("litestar_vite.config")
    path_config_cls = getattr(config_mod, "PathConfig", None) if config_mod is not None else None
    if path_config_cls is None:
        paths_mod = ensure_module("litestar_vite.config._paths", package="litestar-vite")
        path_config_cls = paths_mod.PathConfig
    resolved_config = vite_mod.ViteConfig(
        paths=path_config_cls(
            bundle_dir=Path(bundle_dir),
            resource_dir=Path(resource_dir),
        ),
        **kwargs,
    )
    return plugin_cls(resolved_config, client_aliases=aliases)


class _BundlerVitePluginImpl:
    """Slotted VitePlugin subclass exposing resolved @vertebra/client aliases."""

    __slots__ = ()

    client_aliases: dict[str, str]

    def __init__(
        self,
        config: "LitestarViteConfig | None" = None,
        *,
        client_aliases: dict[str, str] | None = None,
    ) -> None:
        vite_mod = ensure_module("litestar_vite", package="litestar-vite")
        vite_mod.VitePlugin.__init__(self, config)
        cast("Any", self).client_aliases = dict(client_aliases) if client_aliases is not None else {}


class StaticBeforeRequestHook:
    """Picklable slotted Router before-request hook blocking protected build metadata files with 404."""

    __slots__ = ("asset_url",)

    def __init__(self, asset_url: str = "/static/") -> None:
        self.asset_url = asset_url.rstrip("/")

    def __call__(self, request: Any) -> Any:
        url_obj = getattr(request, "url", None)
        path = str(getattr(url_obj, "path", getattr(request, "path", "")))
        rel_path = (
            path[len(self.asset_url) :].lstrip("/")
            if self.asset_url and (path == self.asset_url or path.startswith(f"{self.asset_url}/"))
            else path.lstrip("/")
        )
        is_protected = __getattr__("is_protected_build_metadata_path")
        if is_protected(rel_path) or is_protected(path):
            response_mod = ensure_module("litestar.response", package="litestar")
            return response_mod.Response(content=b"", status_code=404, media_type="text/plain")
        return None


class StaticAfterRequestHook:
    """Picklable slotted Router after-request hook setting immutable Cache-Control on fingerprinted assets."""

    __slots__ = ("max_age",)

    def __init__(self, max_age: int = 31536000) -> None:
        self.max_age = max_age

    def __call__(self, response: Any) -> Any:
        headers = getattr(response, "headers", None)
        if headers is None:
            return response
        file_path = str(getattr(response, "file_path", "") or "")
        if file_path and __getattr__("is_fingerprinted_asset")(file_path):
            headers["Cache-Control"] = f"public, max-age={self.max_age}, immutable"
        return response


_HOST_BINDER = LazyHostBinder(
    __name__,
    lambda host_bind: {
        "BundlerVitePlugin": host_bind.HostBindingSpec(
            impl_cls=_BundlerVitePluginImpl,
            host_module="litestar_vite",
            host_attr="VitePlugin",
            package="litestar-vite",
            slots=("client_aliases",),
        ),
    },
    exports=__all__,
)


def __getattr__(name: str) -> Any:
    """Lazily resolve framework Vite helpers and host-bound ``BundlerVitePlugin``."""
    if name in _FRAMEWORK_EXPORTS:
        cached = globals().get(name)
        if cached is not None:
            return cached
        vite_fw = ensure_module("vertebra.framework.frontend.vite")
        value = getattr(vite_fw, name)
        globals()[name] = value
        return value
    if name == "BundlerVitePlugin":
        return _HOST_BINDER.getattr(name)
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    """Include lazy exports in module directory listings."""
    return sorted(set(globals()) | set(__all__))
