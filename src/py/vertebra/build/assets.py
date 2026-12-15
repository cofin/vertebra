"""Cycle-safe Vite/Rolldown asset manifest resolution, SRI/CSP tag rendering, and 103 Early Hints."""

from vertebra.framework.frontend.assets import (
    PROTECTED_METADATA_FILENAMES,
    AssetManifest,
    EarlyHintsSpec,
    ManifestEntry,
    ManifestTarget,
    ResolvedAssetTags,
    escape_html_json,
    is_fingerprinted_asset,
    is_protected_build_metadata_path,
)

__all__ = (
    "PROTECTED_METADATA_FILENAMES",
    "AssetManifest",
    "EarlyHintsSpec",
    "ManifestEntry",
    "ManifestTarget",
    "ResolvedAssetTags",
    "escape_html_json",
    "is_fingerprinted_asset",
    "is_protected_build_metadata_path",
)
