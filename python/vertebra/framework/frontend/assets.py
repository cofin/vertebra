"""Cycle-safe Vite/Rolldown asset manifest resolution, client subpath loading, SRI/CSP tags, and 103 Early Hints."""

import html
import re
from pathlib import Path
from typing import Any, Literal

import msgspec

from vertebra.utils.serializers import decode_json
from vertebra.utils.weak_cache import CopyOnWriteBoundedCache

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
    "load_client_subpaths",
)

PROTECTED_METADATA_FILENAMES: frozenset[str] = frozenset(
    {
        "manifest.json",
        ".vite/manifest.json",
        "ssr-manifest.json",
        ".vite/ssr-manifest.json",
        "hot",
        ".vertebra/importmap.json",
        ".litestar.json",
        "tauri.conf.json",
    }
)

_COMPRESSION_SUFFIXES: tuple[str, ...] = (".zst", ".br", ".gz")
_WINDOWS_DEVICE_NAMES: frozenset[str] = frozenset(
    {"con", "prn", "aux", "nul", "conin$", "conout$"}
    | {f"{prefix}{digit}" for prefix in ("com", "lpt") for digit in "123456789\u00b9\u00b2\u00b3"}
)
_FINGERPRINTED_RE = re.compile(r"-[A-Za-z0-9_-]{8,}\.[A-Za-z0-9]+$")
FALLBACK_CLIENT_SUBPATHS: tuple[tuple[str, str, str], ...] = (
    (".", "./index.js", "./index.d.ts"),
    ("./csrf", "./csrf.js", "./csrf.d.ts"),
    ("./vite", "./vite/index.js", "./vite/index.d.ts"),
    ("./react", "./react/index.js", "./react/index.d.ts"),
    ("./vue", "./vue/index.js", "./vue/index.d.ts"),
    ("./svelte", "./svelte/index.js", "./svelte/index.d.ts"),
    ("./angular", "./angular/index.js", "./angular/index.d.ts"),
    ("./htmx", "./htmx/index.js", "./htmx/index.d.ts"),
    ("./store", "./store/index.js", "./store/index.d.ts"),
    ("./hmr", "./hmr/index.js", "./hmr/index.d.ts"),
    ("./sse", "./sse.js", "./sse.d.ts"),
    ("./websocket", "./websocket.js", "./websocket.d.ts"),
    ("./wasm", "./wasm.js", "./wasm.d.ts"),
    ("./arrow", "./arrow.js", "./arrow.d.ts"),
    ("./live", "./live/index.js", "./live/index.d.ts"),
    ("./ords", "./ords/index.js", "./ords/index.d.ts"),
    ("./ords/apex", "./ords/apex.js", "./ords/apex.d.ts"),
    ("./telemetry", "./telemetry.js", "./telemetry.d.ts"),
    ("./router", "./router.js", "./router.d.ts"),
    ("./webmcp", "./webmcp.js", "./webmcp.d.ts"),
    ("./agent", "./agent/index.js", "./agent/index.d.ts"),
    ("./agent/mcp", "./agent/mcp.js", "./agent/mcp.d.ts"),
    ("./agent/a2a", "./agent/a2a.js", "./agent/a2a.d.ts"),
    ("./agent/a2ui", "./agent/a2ui.js", "./agent/a2ui.d.ts"),
    ("./agent/stream", "./agent/stream.js", "./agent/stream.d.ts"),
    ("./agent/workflow", "./agent/workflow.js", "./agent/workflow.d.ts"),
    ("./agent/acp", "./agent/acp.js", "./agent/acp.d.ts"),
)

type ManifestTarget = Literal["worker", "service-worker"]
"""Configured target recorded on standalone worker and service-worker manifest entries."""


def escape_html_json(raw_json: str) -> str:
    """Escape HTML-sensitive characters in JSON strings embedded inside <script> tags."""
    return (
        raw_json.replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def is_protected_build_metadata_path(path: str) -> bool:
    """Return True when path targets protected build metadata, unsafe traversal, a Windows device name, or dev-server state.

    Args:
        path: URL-relative or filesystem-relative path to check.

    Returns:
        True when the path must never be served.
    """
    if not path:
        return False
    if "\x00" in path or "\\" in path:
        return True
    cleaned = path.strip("/")
    if not cleaned:
        return False
    if len(cleaned) >= 2 and cleaned[0].isalpha() and cleaned[1] == ":":
        return True
    for segment in cleaned.split("/"):
        if (
            not segment
            or segment in (".", "..")
            or ":" in segment
            or segment.lower() == ".vertebra"
            or segment.split(".", 1)[0].rstrip(" ").lower() in _WINDOWS_DEVICE_NAMES
        ):
            return True
    normalized = cleaned.lower()
    while True:
        for suffix in _COMPRESSION_SUFFIXES:
            if normalized.endswith(suffix):
                normalized = normalized[: -len(suffix)]
                break
        else:
            break
    if normalized in PROTECTED_METADATA_FILENAMES:
        return True
    return any(normalized.endswith(f"/{suffix}") for suffix in PROTECTED_METADATA_FILENAMES)


def is_fingerprinted_asset(path: str) -> bool:
    """Return True when path has a content-hash fingerprint before its extension."""
    return bool(_FINGERPRINTED_RE.search(path))


def load_client_subpaths(package_json_path: Path | None = None) -> tuple[tuple[str, str, str], ...]:
    """Derive ``(subpath, js_rel, types_rel)`` tuples from ``@vertebra/client`` ``package.json`` ``exports``."""
    candidates = (package_json_path,) if package_json_path is not None else client_package_json_candidates()
    pkg_file = next((p for p in candidates if p.is_file()), None)
    if pkg_file is None:
        return FALLBACK_CLIENT_SUBPATHS

    raw = decode_json(pkg_file.read_text(encoding="utf-8"))
    exports_obj = raw.get("exports") if isinstance(raw, dict) else None
    if not isinstance(exports_obj, dict):
        return FALLBACK_CLIENT_SUBPATHS

    entries: list[tuple[str, str, str]] = []
    for subpath, target in exports_obj.items():
        if not isinstance(target, dict):
            continue
        import_path = str(target.get("import", ""))
        types_path = str(target.get("types", ""))
        if not import_path or not types_path:
            continue
        norm_import = "./" + import_path.removeprefix("./").removeprefix("dist/")
        norm_types = "./" + types_path.removeprefix("./").removeprefix("dist/")
        entries.append((str(subpath), norm_import, norm_types))

    return tuple(entries) if entries else FALLBACK_CLIENT_SUBPATHS


class ManifestEntry(
    msgspec.Struct,
    frozen=True,
    gc=False,
    rename={"is_entry": "isEntry", "is_dynamic_entry": "isDynamicEntry", "dynamic_imports": "dynamicImports"},
):
    """Single entry in a Vite or Rolldown build manifest.json."""

    file: str
    src: str | None = None
    is_entry: bool = False
    is_dynamic_entry: bool = False
    imports: tuple[str, ...] = ()
    dynamic_imports: tuple[str, ...] = ()
    css: tuple[str, ...] = ()
    assets: tuple[str, ...] = ()
    integrity: str | None = None
    crossorigin: str | None = None
    target: ManifestTarget | None = None
    """Configured target of a standalone worker or service-worker bundle; ``None`` for browser graph chunks."""


class EarlyHintsSpec(msgspec.Struct, frozen=True, gc=False):
    """HTTP 103 Early Hints Link header and ASGI http.response.early_hint specification."""

    links: tuple[str, ...] = ()

    def to_link_header(self) -> str:
        """Join all preload links into a single HTTP Link header value."""
        return ", ".join(self.links)

    def to_asgi_event(self) -> dict[str, Any]:
        """Build a spec-compliant ASGI http.response.early_hint event dictionary."""
        return {
            "type": "http.response.early_hint",
            "links": [link.encode("latin-1") for link in self.links],
        }


class ResolvedAssetTags(msgspec.Struct, frozen=True, gc=False):
    """Resolved stylesheet, modulepreload, and module script tags for an entrypoint."""

    entry_file: str
    css_files: tuple[str, ...] = ()
    preload_files: tuple[str, ...] = ()
    dynamic_preload_files: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    early_hints: EarlyHintsSpec = msgspec.field(default_factory=EarlyHintsSpec)
    asset_files: tuple[str, ...] = ()

    def to_html(self) -> str:
        """Join all resolved HTML tags with newlines."""
        return "\n".join(self.tags)


class AssetManifest(msgspec.Struct, frozen=True):
    """Parsed Vite/Rolldown asset manifest with cycle-safe recursive dependency resolution."""

    entries: dict[str, ManifestEntry] = msgspec.field(default_factory=dict)

    @classmethod
    def from_bytes(cls, data: bytes | str) -> "AssetManifest":
        """Decode a JSON manifest payload into an AssetManifest."""
        entries: dict[str, ManifestEntry] = decode_json(data, type=dict[str, ManifestEntry])
        return cls(entries=entries)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "AssetManifest":
        """Convert a dictionary of manifest entries into an AssetManifest."""
        entries: dict[str, ManifestEntry] = {}
        for key, val in raw.items():
            if isinstance(val, ManifestEntry):
                entries[key] = val
            elif isinstance(val, dict):
                entries[key] = msgspec.convert(val, type=ManifestEntry)
        return cls(entries=entries)

    @classmethod
    def from_file(cls, path: Path | str) -> "AssetManifest":
        """Load an AssetManifest from disk, probing .vite/manifest.json when given a directory."""
        target = Path(path)
        if target.is_dir():
            v5 = target / ".vite" / "manifest.json"
            target = v5 if v5.is_file() else (target / "manifest.json")
        if not target.is_file():
            return cls()
        return cls.from_bytes(target.read_bytes())

    def worker_paths(self, prefix: str) -> tuple[str, ...]:
        """Return the served URL paths of dedicated worker bundles.

        Args:
            prefix: Absolute URL path where the static output directory is served, such as ``"/lab/"``.
                A missing trailing slash is added.

        Returns:
            Sorted URL paths of entries whose ``target`` is ``"worker"``, ready for
            ``CrossOriginIsolationPolicy.worker_paths``.
        """
        base = prefix if prefix.endswith("/") else f"{prefix}/"
        return tuple(sorted(f"{base}{entry.file}" for entry in self.entries.values() if entry.target == "worker"))

    def resolve_entry(
        self,
        entry_name: str,
        *,
        asset_url: str = "/static/",
        csp_nonce: str | None = None,
        preload_dynamic: bool = False,
        crossorigin: str | None = None,
    ) -> ResolvedAssetTags:
        """Resolve an entrypoint with cycle-safe recursive imports and CSS collection."""
        root = self.entries.get(entry_name)
        if root is None:
            raise KeyError(f"Asset manifest entry not found: {entry_name!r}")

        entries = self.entries
        cache_key = (id(entries), entry_name, asset_url, preload_dynamic, crossorigin)
        hit = _RESOLVE_CACHE.get(cache_key)
        cached: _CachedEntryResolution | None = None
        if hit is not None:
            deps, candidate = hit
            if all(entries.get(dep_key) is expected for dep_key, expected in deps):
                cached = candidate

        if cached is None:
            deps, cached = self._build_entry_resolution(entry_name, root, asset_url, preload_dynamic, crossorigin)
            _RESOLVE_CACHE.set(cache_key, (deps, cached))

        if not csp_nonce:
            return cached.no_nonce_result
        nonce_attr = f' nonce="{html.escape(csp_nonce, quote=True)}"'
        return ResolvedAssetTags(
            entry_file=cached.entry_file,
            css_files=cached.css_files,
            preload_files=cached.preload_files,
            dynamic_preload_files=cached.dynamic_preload_files,
            tags=tuple(f"{head}{nonce_attr}{tail}" for head, tail in cached.tag_parts),
            early_hints=cached.early_hints,
            asset_files=cached.asset_files,
        )

    def _build_entry_resolution(
        self,
        entry_name: str,
        root: ManifestEntry,
        asset_url: str,
        preload_dynamic: bool,
        crossorigin: str | None,
    ) -> "tuple[tuple[tuple[str, ManifestEntry | None], ...], _CachedEntryResolution]":
        prefix = asset_url.rstrip("/")
        visited_imports: set[str] = {entry_name}
        visited_dynamic: set[str] = set()
        observed: dict[str, ManifestEntry | None] = {entry_name: root}
        css_seen: dict[str, str | None] = dict.fromkeys(root.css, root.crossorigin)
        preload_seen: dict[str, tuple[str | None, str | None]] = {}
        dynamic_seen: dict[str, tuple[str | None, str | None]] = {}
        asset_seen: dict[str, None] = dict.fromkeys(root.assets)
        entries_by_file: dict[str, ManifestEntry] = {entry.file: entry for entry in self.entries.values()}

        def _walk_static(chunk_key: str) -> None:
            if chunk_key in visited_imports:
                return
            visited_imports.add(chunk_key)
            chunk = self.entries.get(chunk_key)
            observed[chunk_key] = chunk
            if chunk is None:
                return
            preload_seen.setdefault(chunk.file, (chunk.integrity, chunk.crossorigin))
            for css_file in chunk.css:
                css_seen.setdefault(css_file, chunk.crossorigin)
            asset_seen.update(dict.fromkeys(chunk.assets))
            for sub_key in chunk.imports:
                _walk_static(sub_key)
            if preload_dynamic:
                for dyn_key in chunk.dynamic_imports:
                    _walk_dynamic(dyn_key)

        def _walk_dynamic(chunk_key: str) -> None:
            if chunk_key in visited_dynamic or chunk_key in visited_imports:
                return
            visited_dynamic.add(chunk_key)
            chunk = self.entries.get(chunk_key)
            observed[chunk_key] = chunk
            if chunk is None:
                return
            dynamic_seen.setdefault(chunk.file, (chunk.integrity, chunk.crossorigin))
            for css_file in chunk.css:
                css_seen.setdefault(css_file, chunk.crossorigin)
            asset_seen.update(dict.fromkeys(chunk.assets))
            for sub_key in chunk.imports:
                _walk_dynamic(sub_key)

        for imp_key in root.imports:
            _walk_static(imp_key)
        if preload_dynamic:
            for dyn_key in root.dynamic_imports:
                _walk_dynamic(dyn_key)

        tag_parts: list[tuple[str, str]] = []
        entry_href = f"{prefix}/{root.file.lstrip('/')}"
        root_cors = _resolve_crossorigin(root.crossorigin, crossorigin, root.integrity)
        links: list[str] = [_format_link_header(entry_href, "modulepreload", "script", root_cors)]

        for css_file, owner_cors in css_seen.items():
            href = f"{prefix}/{css_file.lstrip('/')}"
            css_entry = self.entries.get(css_file) or entries_by_file.get(css_file)
            css_sri = css_entry.integrity if css_entry is not None else None
            css_cors = _resolve_crossorigin(
                css_entry.crossorigin if css_entry is not None else owner_cors,
                crossorigin,
                css_sri,
            )
            css_attrs = _format_sri_and_cors_attrs(css_sri, css_cors)
            tag_parts.append((f'<link rel="stylesheet" href="{html.escape(href, quote=True)}"{css_attrs}', ">"))
            links.append(_format_link_header(href, "preload", "style", css_cors))

        for preload_file, (preload_sri, preload_entry_cors) in preload_seen.items():
            href = f"{prefix}/{preload_file.lstrip('/')}"
            preload_cors = _resolve_crossorigin(preload_entry_cors, crossorigin, preload_sri)
            attrs = _format_sri_and_cors_attrs(preload_sri, preload_cors)
            tag_parts.append((f'<link rel="modulepreload" href="{html.escape(href, quote=True)}"{attrs}', ">"))
            links.append(_format_link_header(href, "modulepreload", "script", preload_cors))

        for dyn_file, (dyn_sri, dyn_entry_cors) in dynamic_seen.items():
            href = f"{prefix}/{dyn_file.lstrip('/')}"
            dyn_cors = _resolve_crossorigin(dyn_entry_cors, crossorigin, dyn_sri)
            attrs = _format_sri_and_cors_attrs(dyn_sri, dyn_cors)
            tag_parts.append((f'<link rel="modulepreload" href="{html.escape(href, quote=True)}"{attrs}', ">"))

        root_attrs = _format_sri_and_cors_attrs(root.integrity, root_cors)
        tag_parts.append(
            (f'<script type="module" src="{html.escape(entry_href, quote=True)}"{root_attrs}', "></script>")
        )

        css_files = tuple(f"{prefix}/{c.lstrip('/')}" for c in css_seen)
        preload_files = tuple(f"{prefix}/{p.lstrip('/')}" for p in preload_seen)
        dynamic_preload_files = tuple(f"{prefix}/{d.lstrip('/')}" for d in dynamic_seen)
        asset_files = tuple(f"{prefix}/{path.lstrip('/')}" for path in asset_seen)
        early_hints = EarlyHintsSpec(links=tuple(links))
        parts_tuple = tuple(tag_parts)
        no_nonce_result = ResolvedAssetTags(
            entry_file=entry_href,
            css_files=css_files,
            preload_files=preload_files,
            dynamic_preload_files=dynamic_preload_files,
            tags=tuple(f"{head}{tail}" for head, tail in parts_tuple),
            early_hints=early_hints,
            asset_files=asset_files,
        )
        return tuple(observed.items()), _CachedEntryResolution(
            entry_file=entry_href,
            css_files=css_files,
            preload_files=preload_files,
            dynamic_preload_files=dynamic_preload_files,
            early_hints=early_hints,
            asset_files=asset_files,
            tag_parts=parts_tuple,
            no_nonce_result=no_nonce_result,
        )


class _CachedEntryResolution(msgspec.Struct, frozen=True, gc=False):
    """Cached manifest entry traversal and nonce-parameterized HTML tag templates."""

    entry_file: str
    css_files: tuple[str, ...]
    preload_files: tuple[str, ...]
    dynamic_preload_files: tuple[str, ...]
    early_hints: EarlyHintsSpec
    asset_files: tuple[str, ...]
    tag_parts: tuple[tuple[str, str], ...]
    no_nonce_result: ResolvedAssetTags


_RESOLVE_CACHE_MAX = 256
_RESOLVE_CACHE: CopyOnWriteBoundedCache[
    tuple[int, str, str, bool, str | None],
    tuple[tuple[tuple[str, ManifestEntry | None], ...], _CachedEntryResolution],
] = CopyOnWriteBoundedCache(maxsize=_RESOLVE_CACHE_MAX)


def _resolve_crossorigin(
    entry_crossorigin: str | None,
    default_crossorigin: str | None,
    integrity: str | None,
) -> str | None:
    """Resolve effective HTML/Link crossorigin keyword from entry metadata, default option, or SRI."""
    raw = entry_crossorigin if entry_crossorigin is not None else default_crossorigin
    if raw is not None:
        cleaned = raw.strip()
        return cleaned or "anonymous"
    return "anonymous" if integrity else None


def _format_sri_and_cors_attrs(sri: str | None, crossorigin: str | None) -> str:
    """Format optional SRI integrity and crossorigin HTML attribute pairs."""
    parts: list[str] = []
    if sri:
        parts.append(f' integrity="{html.escape(sri, quote=True)}"')
    if crossorigin:
        parts.append(f' crossorigin="{html.escape(crossorigin, quote=True)}"')
    return "".join(parts)


def _format_link_header(href: str, rel: str, as_kind: str, crossorigin: str | None) -> str:
    """Format an HTTP Link preload header matching the HTML tag's crossorigin mode."""
    base = f"<{href}>; rel={rel}; as={as_kind}"
    if crossorigin:
        return f"{base}; crossorigin={crossorigin}"
    return base


def client_package_json_candidates() -> tuple[Path, ...]:
    """Return candidate paths to the ``@vertebra/client`` ``package.json`` manifest."""
    return (
        Path(__file__).resolve().parents[4] / "js" / "vertebra-client" / "package.json",
        Path(__file__).resolve().parents[2] / "server" / "_js" / "bundle" / "package.json",
    )
