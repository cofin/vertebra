"""Export a complete browser build as a standalone static application."""

import base64
import contextlib
import errno
import hashlib
import html
import logging
import os
import re
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import quote, unquote, urlsplit

import msgspec

from vertebra.build._assets import AssetManifest, ManifestEntry, escape_html_json
from vertebra.build._config import BuildConfig, BuildEntryConfig
from vertebra.build._import_map import ImportMapGenerator, load_client_subpaths
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

__all__ = ("export_static_spa",)

logger = logging.getLogger(__name__)

_RUNTIME_FILE = "vertebra-config.js"
_HMR_FILE = "vertebra-hmr.js"
_OWNERSHIP_FILE = ".vertebra/spa/manifest.json"
_GENERATED_FILES = frozenset({"index.html", "manifest.json", _RUNTIME_FILE})
_RESERVED = _GENERATED_FILES | {_OWNERSHIP_FILE}
_HMR_CLIENT = """let delay = 100;
function connect() {
  const socket = new WebSocket("/__vertebra/hmr");
  socket.addEventListener("open", () => { delay = 100; });
  socket.addEventListener("message", ({ data }) => {
    if (JSON.parse(data).type === "full-reload") location.reload();
  });
  socket.addEventListener("close", () => {
    setTimeout(connect, delay);
    delay = Math.min(4_000, delay * 2);
  });
}
connect();
"""
_JAVASCRIPT = frozenset({".js", ".mjs", ".cjs", ".jsx", ".ts", ".mts", ".cts", ".tsx"})
_HEAD_CLOSE_RE = re.compile(r"</head\s*>", re.IGNORECASE)
_COMMENT_OR_RAW_TEXT_RE = re.compile(
    r"<(script|style)\b[^>]*>.*?</\1\s*>|(?P<comment><!--.*?-->)",
    re.DOTALL | re.IGNORECASE,
)
_SCRIPT_SRC_RE = re.compile(
    r"<script\b[^>]*?\ssrc\s*=\s*(?:\"([^\"]*)\"|'([^']*)')[^>]*>\s*</script\s*>",
    re.IGNORECASE,
)
_CROSS_DEVICE_ERRNOS = frozenset({errno.EXDEV, errno.EBUSY})
_BUN_DRIVER = r"""
import { dirname, relative, resolve } from "node:path";
const { entry, outdir, assetBase, sdk, minify, workers = {} } = await Bun.stdin.json();
const workerExts = ["", ".ts", ".tsx", ".mts", ".js", ".jsx", ".mjs"];
const tsSwaps = { ".js": [".ts", ".tsx"], ".mjs": [".mts"], ".jsx": [".tsx"] };
const candidatesFor = (spec) => {
  const candidates = workerExts.map((ext) => spec + ext);
  for (const [jsExt, tsExts] of Object.entries(tsSwaps)) {
    if (spec.endsWith(jsExt)) {
      const stem = spec.slice(0, -jsExt.length);
      candidates.push(...tsExts.map((tsExt) => stem + tsExt));
    }
  }
  return candidates;
};
const workerUrlRe = /new\s+URL\(\s*(["'])(\.{1,2}\/[^"'\\]+)\1\s*,\s*import\.meta\.url\s*\)/g;
const rewrittenWorkers = new Set();
const loaderFor = (filePath) => {
  if (filePath.endsWith(".tsx")) return "tsx";
  if (filePath.endsWith(".ts") || filePath.endsWith(".mts") || filePath.endsWith(".cts")) return "ts";
  if (filePath.endsWith(".jsx")) return "jsx";
  return "js";
};
const plugins = [{ name: "vertebra-client", setup(build) {
  build.onResolve({ filter: /^@vertebra\/client(?:\/|$)/ }, ({ path }) =>
    Object.hasOwn(sdk, path) ? { path: sdk[path] } : undefined);
}}];
if (Object.keys(workers).length > 0) {
  plugins.push({ name: "vertebra-worker-urls", setup(build) {
    build.onLoad({ filter: /\.(?:[cm]?[jt]sx?)$/ }, async ({ path }) => {
      const source = await Bun.file(path).text();
      if (!source.includes("import.meta.url")) return undefined;
      const baseDir = dirname(path);
      let changed = false;
      const rewritten = source.replace(workerUrlRe, (match, _quote, spec) => {
        for (const relativeCandidate of candidatesFor(spec)) {
          const candidate = resolve(baseDir, relativeCandidate);
          if (Object.hasOwn(workers, candidate)) {
            changed = true;
            rewrittenWorkers.add(candidate);
            return `new URL(${JSON.stringify(workers[candidate])}, import.meta.url)`;
          }
        }
        return match;
      });
      return changed ? { contents: rewritten, loader: loaderFor(path) } : undefined;
    });
  }});
}
const result = await Bun.build({
  entrypoints: [entry], outdir, target: "browser", format: "esm",
  splitting: true, minify, env: "disable", metafile: true,
  publicPath: assetBase,
  naming: { entry: "[name]-[hash].[ext]", chunk: "[name]-[hash].[ext]", asset: "[name]-[hash].[ext]" },
  loader: { ".wasm": "file" },
  plugins,
});
if (!result.success) {
  throw new Error(result.logs.map((item) => item.message).join("\n") || "Static SPA bundle failed");
}
if (!result.metafile) throw new Error("Static SPA builds require Bun's bundler metafile support");
console.log(JSON.stringify({
  entry: result.outputs.filter(({ kind }) => kind === "entry-point").map(({ path }) => relative(outdir, path)),
  paths: result.outputs.map(({ path }) => relative(outdir, path)),
  graph: result.metafile.outputs,
  rewrittenWorkers: Array.from(rewrittenWorkers),
}));
"""
_SW_BUN_DRIVER = """
import { relative } from "node:path";
const { entry, outdir, sdk, minify } = await Bun.stdin.json();
const result = await Bun.build({
  entrypoints: [entry], outdir, target: "browser", format: "esm",
  splitting: false, minify, env: "disable",
  naming: { entry: "[name].[ext]", chunk: "[name]-[hash].[ext]", asset: "[name]-[hash].[ext]" },
  plugins: [{ name: "vertebra-client", setup(build) {
    build.onResolve({ filter: /^@vertebra\\/client(?:\\/|$)/ }, ({ path }) =>
      Object.hasOwn(sdk, path) ? { path: sdk[path] } : undefined);
  }}],
});
if (!result.success) {
  throw new Error(result.logs.map((item) => item.message).join("\\n") || "Service worker bundle failed");
}
const entries = result.outputs.filter(({ kind }) => kind === "entry-point").map(({ path }) => relative(outdir, path));
console.log(JSON.stringify({ entry: entries }));
"""
_WORKER_BUN_DRIVER = r"""
import { relative } from "node:path";
const { entry, outdir, publicPath, sdk, minify } = await Bun.stdin.json();
const result = await Bun.build({
  entrypoints: [entry], outdir, target: "browser", format: "esm",
  splitting: false, minify, env: "disable", metafile: true,
  publicPath,
  naming: { entry: "[name].[ext]", chunk: "[name]-[hash].[ext]", asset: "[name]-[hash].[ext]" },
  loader: { ".wasm": "file" },
  plugins: [{ name: "vertebra-client", setup(build) {
    build.onResolve({ filter: /^@vertebra\/client(?:\/|$)/ }, ({ path }) =>
      Object.hasOwn(sdk, path) ? { path: sdk[path] } : undefined);
  }}],
});
if (!result.success) {
  throw new Error(result.logs.map((item) => item.message).join("\n") || "Worker bundle failed");
}
console.log(JSON.stringify({
  entry: result.outputs.filter(({ kind }) => kind === "entry-point").map(({ path }) => relative(outdir, path)),
  paths: result.outputs.map(({ path }) => relative(outdir, path)),
}));
"""


class _CompiledWorker(msgspec.Struct, frozen=True, gc=False):
    """Compiled dedicated worker bundle awaiting post-browser staging."""

    cfg: BuildEntryConfig
    rel_path: str
    worker_stage: Path
    entry_file: str
    asset_files: tuple[str, ...]


def export_static_spa(
    project: Path,
    config: BuildConfig,
    *,
    entry: str | None = None,
    api_base_url: str | None = None,
    asset_base_url: str | None = None,
    development: bool = False,
    sdk_client: Path | None = None,
    disable_service_worker: bool = False,
    public_dir: Path | None = None,
) -> Path:
    """Build the selected frontend and atomically publish its verified output tree.

    A production export minifies and, when ``config.precompress`` is set, writes zstd, brotli, and gzip
    siblings for compressible files. A development export does neither. ``sdk_client`` names an
    already copied ``@vertebra/client`` package to alias, so repeated development exports skip the
    per-build SDK copy. Configured ``service-worker`` and dedicated ``worker`` entries are emitted
    without HMR injection and omitted from ``index.html`` script tags.
    """
    project = project.resolve()
    frontend_root = config.resolve_frontend_root(project)
    asset_base = _asset_base(asset_base_url if asset_base_url is not None else config.asset_base_url)
    api_base = _api_base(
        api_base_url if api_base_url is not None else os.environ.get("API_BASE_URL", config.api_base_url)
    )
    source, sw_entries, worker_entries = _select_entries(project, config, entry, frontend_root=frontend_root)
    resolved_public = public_dir if public_dir is not None else (frontend_root / "public")
    template_path: Path | None = None
    template_html: str | None = None
    if config.html_template is not None:
        template_path = config.resolve_frontend_path(project, config.html_template, field_name="html_template")
        if not template_path.is_file():
            msg = f"Configured html_template does not exist: {config.html_template}"
            raise ValueError(msg)
        template_html = template_path.read_text(encoding="utf-8")
        if _head_close_match(template_html) is None:
            raise ValueError("HTML template must contain a closing </head> tag")
        template_html = _strip_entry_scripts(
            template_html,
            template_dir=template_path.parent,
            frontend_root=frontend_root,
            entry_source=source,
        )
    protected_paths = [
        source,
        *(sw_path for _, sw_path in sw_entries),
        *(worker_path for _, worker_path in worker_entries),
    ]
    if template_path is not None:
        protected_paths.append(template_path)
    output = _output_directory(
        project,
        config.outdir,
        protected_paths,
        public_dir=resolved_public,
        frontend_root=frontend_root,
    )
    bun = shutil.which("bun")
    if bun is None:
        raise RuntimeError("Static SPA builds require Bun on PATH")
    bundle_cwd = frontend_root if frontend_root.is_dir() else project
    bun_env = _bun_env(frontend_root)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=f".{output.name}-", dir=output.parent) as scratch_dir:
        scratch = Path(scratch_dir)
        stage = scratch / "output"
        stage.mkdir()
        client = sdk_client if sdk_client is not None else ImportMapGenerator.sync_wheel_client(scratch)
        aliases = _sdk_aliases(client)
        compiled_workers: list[_CompiledWorker] = []
        worker_urls: dict[str, str] = {}
        hashed_worker_sources: dict[str, tuple[BuildEntryConfig, str]] = {}
        seen_worker_outputs: set[str] = set()
        for idx, (worker_cfg, worker_source) in enumerate(worker_entries):
            compiled = _compile_worker(
                bun,
                bundle_cwd,
                worker_cfg,
                worker_source,
                scratch,
                asset_base,
                aliases,
                minify=not development,
                index=idx,
                env=bun_env,
            )
            if compiled.rel_path in seen_worker_outputs:
                raise ValueError(f"Worker output collides with another worker output: {compiled.rel_path}")
            seen_worker_outputs.add(compiled.rel_path)
            compiled_workers.append(compiled)
            resolved_worker_key = str(worker_source.resolve())
            worker_urls[resolved_worker_key] = f"{asset_base}{compiled.rel_path}"
            use_hash = worker_cfg.hash if worker_cfg.hash is not None else (worker_cfg.output is None)
            if use_hash:
                hashed_worker_sources[resolved_worker_key] = (worker_cfg, compiled.rel_path)
        manifest, rewritten_workers = _bundle(
            bun,
            bundle_cwd,
            source,
            stage,
            asset_base,
            aliases,
            minify=not development,
            workers=worker_urls,
            env=bun_env,
        )
        for worker_key, (worker_cfg, rel_path) in hashed_worker_sources.items():
            if worker_key not in rewritten_workers:
                logger.warning(
                    "Configured hashed worker entry %r (emitted as %r) was not referenced by any "
                    "'new URL(..., import.meta.url)' call in browser bundles",
                    worker_cfg.src,
                    rel_path,
                )
        if compiled_workers or sw_entries:
            merged_entries = dict(manifest.entries)
            for compiled in compiled_workers:
                worker_key, worker_entry = _stage_worker(compiled, stage)
                merged_entries[worker_key] = worker_entry
            for idx, (sw_cfg, sw_source) in enumerate(sw_entries):
                sw_key, sw_entry = _bundle_service_worker(
                    bun,
                    bundle_cwd,
                    sw_cfg,
                    sw_source,
                    stage,
                    scratch,
                    aliases,
                    minify=not development,
                    index=idx,
                    env=bun_env,
                )
                merged_entries[sw_key] = sw_entry
            manifest = AssetManifest(entries=merged_entries)
        _write_document(
            stage,
            manifest,
            asset_base,
            api_base,
            development=development,
            disable_service_worker=disable_service_worker,
            title=config.title,
            root_id=config.root_id,
            template_html=template_html,
        )
        _copy_public(resolved_public, stage, exclude=template_path)
        if config.precompress and not development:
            _precompress(stage)
        owner = stage / _OWNERSHIP_FILE
        owner.parent.mkdir(parents=True, exist_ok=True)
        owner.write_text(encode_json(_output_ownership(stage)) + "\n", encoding="utf-8")
        _publish(stage, output, scratch / "previous")
    return output


def _asset_base(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("Asset base URL must be ./ or an absolute path on the static host")
    if value in (".", "./"):
        return "./"
    if value == "/":
        return value
    if not value.startswith("/") or any(char in value for char in "?#\\"):
        raise ValueError("Asset base URL must be ./ or an absolute path on the static host")
    parts = [unquote(part, errors="strict") for part in value.removeprefix("/").removesuffix("/").split("/")]
    if any(part in ("", ".", "..") or any(char in part for char in "/\\") or _has_control(part) for part in parts):
        raise ValueError("Asset base URL contains an invalid path segment")
    return "/" + "/".join(quote(part, safe="-._~") for part in parts) + "/"


def _api_base(value: object) -> str:
    error = "API base URL must be an HTTP(S) endpoint or a same-origin path with no credentials, query or fragment"
    if not isinstance(value, str):
        raise ValueError(error)
    if value == "":
        return value
    if value != value.strip() or _has_control(value) or "\\" in value or value.startswith("//"):
        raise ValueError(error)
    try:
        parts = urlsplit(value)
        _ = parts.port
    except ValueError as exc:
        raise ValueError(error) from exc
    if "?" in value or "#" in value or parts.username is not None or parts.password is not None:
        raise ValueError(error)
    if value.startswith("/") or (parts.scheme in ("http", "https") and parts.hostname):
        return value
    raise ValueError(error)


def _has_control(value: str) -> bool:
    return any(ord(char) < 32 or ord(char) == 127 for char in value)


def _select_entries(
    project: Path,
    config: BuildConfig,
    selected: str | None,
    *,
    frontend_root: Path,
) -> tuple[Path, list[tuple[BuildEntryConfig, Path]], list[tuple[BuildEntryConfig, Path]]]:
    if not frontend_root.is_relative_to(project):
        raise ValueError("The configured frontend_root must stay within the project")
    resolved = config.resolved_entries
    browser_entries = [item for item in resolved if item.target == "browser"]
    sw_entries = [item for item in resolved if item.target == "service-worker"]
    worker_entries = [item for item in resolved if item.target == "worker"]
    browser_paths = [
        config.resolve_frontend_path(project, item.src, field_name="entry src") for item in browser_entries
    ]
    if selected is None:
        if not browser_paths:
            raise ValueError("Configure a frontend entry or select it with --entry")
        if len(browser_paths) > 1:
            raise ValueError("Select one configured frontend entry with --entry")
        source = browser_paths[0]
    else:
        source = config.resolve_frontend_path(project, selected, field_name="entry src")
    if browser_paths and source not in set(browser_paths):
        raise ValueError("The selected frontend entry is not configured in [tool.vertebra]")
    if not source.is_relative_to(project) or not source.is_file() or source.suffix not in _JAVASCRIPT:
        raise ValueError("The static frontend entry must be an existing JS or TS module within the project")

    validated_sw: list[tuple[BuildEntryConfig, Path]] = []
    for sw_cfg in sw_entries:
        sw_source = config.resolve_frontend_path(project, sw_cfg.src, field_name="entry src")
        if not sw_source.is_relative_to(project) or not sw_source.is_file() or sw_source.suffix not in _JAVASCRIPT:
            raise ValueError("The service-worker entry must be an existing JS or TS module within the project")
        validated_sw.append((sw_cfg, sw_source))

    validated_workers: list[tuple[BuildEntryConfig, Path]] = []
    for worker_cfg in worker_entries:
        worker_source = config.resolve_frontend_path(project, worker_cfg.src, field_name="entry src")
        if (
            not worker_source.is_relative_to(project)
            or not worker_source.is_file()
            or worker_source.suffix not in _JAVASCRIPT
        ):
            raise ValueError("The worker entry must be an existing JS or TS module within the project")
        validated_workers.append((worker_cfg, worker_source))
    return source, validated_sw, validated_workers


def _output_directory(
    project: Path,
    configured: str,
    sources: Sequence[Path],
    *,
    public_dir: Path | None = None,
    frontend_root: Path | None = None,
) -> Path:
    effective_frontend_root = frontend_root if frontend_root is not None else project
    target = project / configured
    output = target.resolve()
    protected = (
        public_dir if public_dir is not None else (effective_frontend_root / "public"),
        project / ".git",
        project / ".vertebra",
        effective_frontend_root / "node_modules",
        *sources,
    )
    if (
        target.is_symlink()
        or output in (project, effective_frontend_root)
        or not output.is_relative_to(project)
        or any(path.is_relative_to(output) or output.is_relative_to(path) for path in protected)
        or (output.exists() and not output.is_dir())
    ):
        raise ValueError("The static output directory must be dedicated to the build and inside the project")
    return output


def _bun_env(frontend_root: Path) -> dict[str, str] | None:
    """Return the Bun subprocess environment with the frontend ``node_modules`` first on ``NODE_PATH``.

    Args:
        frontend_root: Resolved frontend root directory.

    Returns:
        A copy of ``os.environ`` whose ``NODE_PATH`` starts with ``<frontend_root>/node_modules``
        followed by any existing entries, or ``None`` when that directory does not exist.
    """
    node_modules = frontend_root / "node_modules"
    if not node_modules.is_dir():
        return None
    existing = [item for item in os.environ.get("NODE_PATH", "").split(os.pathsep) if item]
    env = dict(os.environ)
    env["NODE_PATH"] = os.pathsep.join([str(node_modules), *existing])
    return env


def _sdk_aliases(client: Path | None) -> dict[str, str]:
    if client is None:
        return {}
    return {
        "@vertebra/client" + ("" if subpath == "." else subpath.removeprefix(".")): str(client / file)
        for subpath, file, _ in load_client_subpaths(client / "package.json")
        if (client / file).is_file()
    }


def _bundle(
    bun: str,
    frontend_root: Path,
    source: Path,
    stage: Path,
    asset_base: str,
    sdk: dict[str, str],
    *,
    minify: bool,
    workers: Mapping[str, str] | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[AssetManifest, frozenset[str]]:
    request = {
        "entry": str(source),
        "outdir": str(stage),
        "assetBase": asset_base,
        "sdk": sdk,
        "minify": minify,
        "workers": dict(workers) if workers else {},
    }
    result = subprocess.run(
        [bun, "--eval", _BUN_DRIVER],
        cwd=frontend_root,
        input=encode_json(request),
        capture_output=True,
        check=False,
        text=True,
        env=env,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "Bun did not finish the static frontend build")
    metadata = decode_json(result.stdout)
    rewritten_workers = frozenset(str(item) for item in metadata.get("rewrittenWorkers", ()))
    return _manifest(stage, metadata), rewritten_workers


def _compile_worker(
    bun: str,
    frontend_root: Path,
    worker_cfg: BuildEntryConfig,
    worker_source: Path,
    scratch: Path,
    asset_base: str,
    sdk: dict[str, str],
    *,
    minify: bool,
    index: int,
    env: Mapping[str, str] | None = None,
) -> _CompiledWorker:
    use_hash = worker_cfg.hash if worker_cfg.hash is not None else (worker_cfg.output is None)
    base_rel = PurePosixPath(_relative_artifact(worker_cfg.resolved_output))
    depth = len(base_rel.parent.parts)
    worker_public_path = ("../" * depth) if asset_base == "./" and depth > 0 else asset_base

    worker_stage = scratch / f"worker-{index}"
    worker_stage.mkdir(parents=True, exist_ok=True)
    request = {
        "entry": str(worker_source),
        "outdir": str(worker_stage),
        "publicPath": worker_public_path,
        "sdk": sdk,
        "minify": minify,
    }
    result = subprocess.run(
        [bun, "--eval", _WORKER_BUN_DRIVER],
        cwd=frontend_root,
        input=encode_json(request),
        capture_output=True,
        check=False,
        text=True,
        env=env,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"Bun did not finish building worker {worker_cfg.src}")
    metadata = decode_json(result.stdout)
    emitted = [_relative_artifact(item) for item in metadata.get("entry", ())]
    if len(emitted) != 1 or not (worker_stage / emitted[0]).is_file():
        raise RuntimeError(f"Bun must emit one entry bundle for worker {worker_cfg.src}")
    entry_file = emitted[0]
    all_paths = [_relative_artifact(item) for item in metadata.get("paths", ())]
    asset_files = tuple(sorted({path for path in all_paths if path != entry_file}))
    if any(not (worker_stage / path).is_file() for path in asset_files):
        raise RuntimeError(f"Bun did not emit all declared assets for worker {worker_cfg.src}")

    if use_hash:
        digest = hashlib.sha256((worker_stage / entry_file).read_bytes()).hexdigest()[:8]
        hashed_name = f"{base_rel.stem}-{digest}{base_rel.suffix}"
        rel_path = (base_rel.parent / hashed_name).as_posix()
    else:
        rel_path = base_rel.as_posix()

    if rel_path in _RESERVED or rel_path == _HMR_FILE:
        raise ValueError(f"Worker output collides with a reserved build file: {rel_path}")
    return _CompiledWorker(
        cfg=worker_cfg,
        rel_path=rel_path,
        worker_stage=worker_stage,
        entry_file=entry_file,
        asset_files=asset_files,
    )


def _stage_worker(compiled: _CompiledWorker, stage: Path) -> tuple[str, ManifestEntry]:
    if compiled.rel_path in _RESERVED or compiled.rel_path == _HMR_FILE:
        raise ValueError(f"Worker output collides with a reserved build file: {compiled.rel_path}")
    destination = stage / compiled.rel_path
    if destination.exists():
        raise ValueError(f"Worker output collides with another generated output: {compiled.rel_path}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(compiled.worker_stage / compiled.entry_file, destination)

    for asset_rel in compiled.asset_files:
        if asset_rel in _RESERVED or asset_rel == _HMR_FILE:
            raise ValueError(f"Worker asset collides with a reserved build file: {asset_rel}")
        src_asset = compiled.worker_stage / asset_rel
        dst_asset = stage / asset_rel
        if dst_asset.exists():
            if not dst_asset.is_file() or dst_asset.read_bytes() != src_asset.read_bytes():
                raise ValueError(f"Worker asset collides with another generated output: {asset_rel}")
            continue
        dst_asset.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src_asset, dst_asset)

    return (
        compiled.rel_path,
        ManifestEntry(
            file=compiled.rel_path,
            src=compiled.cfg.src,
            is_entry=False,
            assets=compiled.asset_files,
            integrity=_integrity(destination),
            target="worker",
        ),
    )


def _bundle_service_worker(
    bun: str,
    frontend_root: Path,
    sw_cfg: BuildEntryConfig,
    sw_source: Path,
    stage: Path,
    scratch: Path,
    sdk: dict[str, str],
    *,
    minify: bool,
    index: int,
    env: Mapping[str, str] | None = None,
) -> tuple[str, ManifestEntry]:
    rel_path = _relative_artifact(sw_cfg.resolved_output)
    if rel_path in _RESERVED or rel_path == _HMR_FILE:
        raise ValueError(f"Service worker output collides with a reserved build file: {rel_path}")
    destination = stage / rel_path
    if destination.exists():
        raise ValueError(f"Service worker output collides with another generated output: {rel_path}")

    sw_stage = scratch / f"sw-{index}"
    sw_stage.mkdir(parents=True, exist_ok=True)
    request = {
        "entry": str(sw_source),
        "outdir": str(sw_stage),
        "sdk": sdk,
        "minify": minify,
    }
    result = subprocess.run(
        [bun, "--eval", _SW_BUN_DRIVER],
        cwd=frontend_root,
        input=encode_json(request),
        capture_output=True,
        check=False,
        text=True,
        env=env,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"Bun did not finish building service worker {sw_cfg.src}")
    metadata = decode_json(result.stdout)
    emitted = [_relative_artifact(item) for item in metadata.get("entry", ())]
    if len(emitted) != 1 or not (sw_stage / emitted[0]).is_file():
        raise RuntimeError(f"Bun must emit one entry bundle for service worker {sw_cfg.src}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(sw_stage / emitted[0], destination)
    return (
        rel_path,
        ManifestEntry(
            file=rel_path,
            src=sw_cfg.src,
            is_entry=False,
            integrity=_integrity(destination),
            target="service-worker",
        ),
    )


def _relative_artifact(raw: str) -> str:
    relative = PurePosixPath(raw.removeprefix("./").replace(os.sep, "/"))
    if relative.is_absolute() or not relative.parts or ".." in relative.parts or "\\" in str(relative):
        raise ValueError("The frontend bundler returned an unsafe output path")
    return relative.as_posix()


def _manifest(stage: Path, metadata: Mapping[str, Any]) -> AssetManifest:
    static_entries = [_relative_artifact(entry) for entry in metadata["entry"] if str(entry).endswith(".js")]
    artifacts = {_relative_artifact(path) for path in metadata["paths"]}
    if len(static_entries) != 1 or any(not (stage / path).is_file() for path in artifacts):
        raise RuntimeError("Bun must emit one entry module and a complete browser asset graph")
    graph = {_relative_artifact(path): spec for path, spec in metadata["graph"].items()}
    wasm_assets = tuple(sorted(path for path in artifacts if path.endswith(".wasm")))
    types = ("import-statement", "dynamic-import", "require-call")
    entries: dict[str, ManifestEntry] = {}
    for path, spec in graph.items():
        if not path.endswith(".js") or path not in artifacts:
            continue
        imports: list[str] = []
        dynamic: list[str] = []
        for item in spec.get("imports", ()):
            kind = item.get("kind")
            if kind not in types or item.get("external"):
                continue
            dependency = _relative_artifact(item["path"])
            if dependency not in artifacts:
                continue
            (dynamic if kind == "dynamic-import" else imports).append(dependency)
        css = _relative_artifact(spec["cssBundle"]) if "cssBundle" in spec else None
        entries[path] = ManifestEntry(
            file=path,
            is_entry=path == static_entries[0],
            imports=tuple(imports),
            dynamic_imports=tuple(dynamic),
            css=(css,) if css in artifacts else (),
            assets=wasm_assets if path == static_entries[0] else (),
            integrity=_integrity(stage / path),
        )
    if static_entries[0] not in entries:
        raise RuntimeError("Bun did not include the frontend entry in its browser asset graph")
    return AssetManifest(entries=entries)


def _copy_public(public: Path, stage: Path, *, exclude: Path | None = None) -> None:
    """Copy public files into *stage*, skipping the resolved *exclude* file."""
    if public.is_symlink():
        raise ValueError("The static public directory cannot be a symlink")
    if not public.is_dir():
        return
    for file in sorted(public.rglob("*")):
        if file.is_symlink():
            raise ValueError("Static public files cannot contain symlinks")
        relative = file.relative_to(public)
        output = stage / relative
        if file.is_dir():
            output.mkdir(exist_ok=True)
        elif file.is_file():
            if exclude is not None and file.resolve() == exclude:
                continue
            if relative.as_posix() in _RESERVED or output.exists():
                raise ValueError(f"Static public file collides with a generated output: {relative.as_posix()}")
            shutil.copyfile(file, output)


def _precompress(stage: Path) -> list[str]:
    """Write zstd, brotli, and gzip siblings for compressible staged files and return their relative paths.

    Every regular file except ``manifest.json`` and the ownership file is passed to the native pass,
    which applies the extension filter and size floor and never overwrites an existing sibling.

    Args:
        stage: Staged output directory.

    Returns:
        Sorted relative paths of the written siblings.
    """
    bundler = ensure_module("vertebra._bundler", package="vertebra-core[bundler]", extra="bundler")
    excluded = {"manifest.json", _OWNERSHIP_FILE}
    paths = sorted(
        relative
        for file in stage.rglob("*")
        if file.is_file() and not file.is_symlink() and (relative := file.relative_to(stage).as_posix()) not in excluded
    )
    written: list[str] = bundler.precompress_assets(str(stage), paths)
    return written


def _integrity(file: Path) -> str:
    digest = hashlib.sha384(file.read_bytes()).digest()
    return "sha384-" + base64.b64encode(digest).decode("ascii")


def _comment_spans(template_html: str) -> list[tuple[int, int]]:
    return [match.span("comment") for match in _COMMENT_OR_RAW_TEXT_RE.finditer(template_html) if match["comment"]]


def _in_spans(position: int, spans: Sequence[tuple[int, int]]) -> bool:
    return any(start <= position < end for start, end in spans)


def _head_close_match(template_html: str) -> re.Match[str] | None:
    """Return the first ``</head>`` match outside HTML comments.

    Args:
        template_html: Raw template markup.

    Returns:
        The match for the injection point, or ``None`` when every ``</head>`` sits inside a comment.
    """
    spans = _comment_spans(template_html)
    return next(
        (match for match in _HEAD_CLOSE_RE.finditer(template_html) if not _in_spans(match.start(), spans)),
        None,
    )


def _strip_entry_scripts(
    template_html: str,
    *,
    template_dir: Path,
    frontend_root: Path,
    entry_source: Path,
) -> str:
    """Remove template script elements that load the selected entry source.

    Args:
        template_html: Raw template markup.
        template_dir: Directory containing the template file.
        frontend_root: Resolved frontend root, used for ``src`` values that start with ``/``.
        entry_source: Resolved path of the browser entry being built.

    Returns:
        The markup without matching ``<script>`` elements. Everything else is unchanged.
    """
    spans = _comment_spans(template_html)

    def replace(match: re.Match[str]) -> str:
        if _in_spans(match.start(), spans):
            return match[0]
        raw = match[1] if match[1] is not None else match[2]
        if ":" in raw.split("/", 1)[0] or raw.startswith("//") or "?" in raw or "#" in raw:
            return match[0]
        decoded = unquote(raw)
        if _has_control(decoded):
            return match[0]
        candidate = frontend_root / decoded.lstrip("/") if decoded.startswith("/") else template_dir / decoded
        return "" if candidate.resolve() == entry_source else match[0]

    return _SCRIPT_SRC_RE.sub(replace, template_html)


def _render_index_html(
    template_html: str | None,
    *,
    title: str,
    root_id: str,
    runtime_href: str,
    asset_tags: str,
    hmr_href: str | None,
) -> str:
    """Render the static SPA ``index.html`` shell from defaults or a custom HTML template."""
    escaped_runtime = html.escape(runtime_href, quote=True)
    hmr_script = (
        f'<script type="module" src="{html.escape(hmr_href, quote=True)}"></script>' if hmr_href is not None else ""
    )
    if template_html is None:
        escaped_title = html.escape(title, quote=False)
        escaped_root_id = html.escape(root_id, quote=True)
        hmr = f"\n    {hmr_script}" if hmr_script else ""
        return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>{escaped_title}</title>
    <script src="{escaped_runtime}"></script>
    {asset_tags}{hmr}
  </head>
  <body>
    <div id="{escaped_root_id}"></div>
  </body>
</html>
"""
    match = _head_close_match(template_html)
    if match is None:
        raise ValueError("HTML template must contain a closing </head> tag")
    injected = [f'<script src="{escaped_runtime}"></script>']
    if asset_tags:
        injected.append(asset_tags)
    if hmr_script:
        injected.append(hmr_script)
    block = "\n".join(injected) + "\n"
    return f"{template_html[: match.start()]}{block}{template_html[match.start() :]}"


def _write_document(
    stage: Path,
    manifest: AssetManifest,
    asset_base: str,
    api_base: str,
    *,
    development: bool,
    disable_service_worker: bool = False,
    title: str = "Vertebra",
    root_id: str = "app",
    template_html: str | None = None,
) -> None:
    runtime = stage / _RUNTIME_FILE
    if disable_service_worker:
        defaults = escape_html_json(encode_json({"apiBaseURL": api_base, "disableServiceWorker": True}))
        runtime.write_text(
            f"""(() => {{
  const defaults = {defaults};
  const bootstrap = globalThis.__VERTEBRA_CONFIG__;
  globalThis.__VERTEBRA_CONFIG__ = Object.freeze({{
    apiBaseURL: typeof bootstrap?.apiBaseURL === "string" ? bootstrap.apiBaseURL : defaults.apiBaseURL,
    disableServiceWorker: typeof bootstrap?.disableServiceWorker === "boolean" ? bootstrap.disableServiceWorker : defaults.disableServiceWorker,
  }});
}})();
""",
            encoding="utf-8",
        )
    else:
        defaults = escape_html_json(encode_json({"apiBaseURL": api_base}))
        runtime.write_text(
            f"""(() => {{
  const defaults = {defaults};
  const bootstrap = globalThis.__VERTEBRA_CONFIG__;
  globalThis.__VERTEBRA_CONFIG__ = Object.freeze({{
    apiBaseURL: typeof bootstrap?.apiBaseURL === "string" ? bootstrap.apiBaseURL : defaults.apiBaseURL,
  }});
}})();
""",
            encoding="utf-8",
        )
    main = next(name for name, entry in manifest.entries.items() if entry.is_entry)
    tags = manifest.resolve_entry(main, asset_url=asset_base).to_html()
    runtime_href = f"{asset_base}{_RUNTIME_FILE}"
    hmr_href: str | None = None
    if development:
        (stage / _HMR_FILE).write_text(_HMR_CLIENT, encoding="utf-8")
        hmr_href = f"{asset_base}{_HMR_FILE}"
    (stage / "index.html").write_text(
        _render_index_html(
            template_html,
            title=title,
            root_id=root_id,
            runtime_href=runtime_href,
            asset_tags=tags,
            hmr_href=hmr_href,
        ),
        encoding="utf-8",
    )
    (stage / "manifest.json").write_text(encode_json(manifest.entries) + "\n", encoding="utf-8")


def _publish(stage: Path, output: Path, previous: Path) -> None:
    if output.is_symlink():
        raise ValueError("The static output directory cannot be a symlink")
    had_output = output.exists()
    if had_output:
        if any(output.iterdir()):
            _validate_output_ownership(output)
        _backup_output(output, previous)
    try:
        _remove_tree_if_present(output)
        _place_tree(stage, output)
    except BaseException:
        if had_output:
            with contextlib.suppress(OSError):
                _restore_output(previous, output)
        else:
            with contextlib.suppress(OSError):
                _remove_tree_if_present(output)
        raise


def _backup_output(output: Path, previous: Path) -> None:
    try:
        output.rename(previous)
    except OSError as exc:
        if exc.errno not in _CROSS_DEVICE_ERRNOS:
            raise
        try:
            shutil.copytree(output, previous, symlinks=True)
        except BaseException:
            with contextlib.suppress(OSError):
                _remove_tree_if_present(previous)
            raise


def _place_tree(source: Path, output: Path) -> None:
    if output.exists():
        _copy_directory_children(source, output)
        return
    try:
        source.rename(output)
    except OSError as exc:
        if exc.errno not in _CROSS_DEVICE_ERRNOS:
            raise
        shutil.copytree(source, output, symlinks=True)


def _restore_output(previous: Path, output: Path) -> None:
    _remove_tree_if_present(output)
    _place_tree(previous, output)


def _clear_directory_children(directory: Path) -> None:
    for child in directory.iterdir():
        if child.is_dir() and not child.is_symlink():
            shutil.rmtree(child)
        else:
            child.unlink()


def _copy_directory_children(source: Path, destination: Path) -> None:
    for child in source.iterdir():
        target = destination / child.name
        if child.is_dir() and not child.is_symlink():
            shutil.copytree(child, target, symlinks=True)
        else:
            shutil.copy2(child, target, follow_symlinks=False)


def _remove_tree_if_present(path: Path) -> None:
    if not path.exists() and not path.is_symlink():
        return
    if path.is_dir() and not path.is_symlink():
        _clear_directory_children(path)
        with contextlib.suppress(OSError):
            path.rmdir()
    else:
        path.unlink()


def _output_ownership(directory: Path) -> dict[str, object]:
    paths = []
    for path in sorted(directory.rglob("*")):
        relative = path.relative_to(directory).as_posix()
        if path.is_symlink():
            raise ValueError("The static output contains a symbolic link")
        if relative == _OWNERSHIP_FILE:
            continue
        if path.is_dir():
            paths.append(relative + "/")
        elif path.is_file():
            paths.append(relative)
        else:
            raise ValueError("The static output contains an unsupported filesystem entry")
    if not _GENERATED_FILES.issubset(paths):
        raise ValueError("The static output is missing generated files")
    return {"format": "vertebra-static-spa-v1", "paths": paths}


def _validate_output_ownership(output: Path) -> None:
    error = "Destination does not match a generated static SPA output. Choose a dedicated output directory."
    owner = output / _OWNERSHIP_FILE
    if owner.is_symlink() or not owner.is_file():
        raise ValueError(error)
    try:
        actual = _output_ownership(output)
        expected = decode_json(owner.read_bytes())
    except (OSError, ValueError):
        raise ValueError(error) from None
    if actual != expected:
        raise ValueError(error)
