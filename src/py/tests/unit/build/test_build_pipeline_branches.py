"""Branch-coverage tests for build SPA export, standalone packaging, orchestrator, and watcher."""

import asyncio
import errno
import hashlib
import io
import shutil
import subprocess
import tarfile
import threading
import time
import warnings
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from vertebra.build import _orchestrator as orch_mod
from vertebra.build import spa as spa_mod
from vertebra.build._orchestrator import BuildOrchestrator, _codegen_config_snapshot
from vertebra.build.assets import AssetManifest, ManifestEntry
from vertebra.build.codegen import watch as watch_mod
from vertebra.build.codegen.watch import (
    CodegenWatcher,
    HmrEventRouter,
    _is_watched_codegen_file,
    _should_watch,
    classify_file,
)
from vertebra.build.config import BuildConfig, BuildEntryConfig, JsConfig
from vertebra.build.import_map import ImportMapGenerator
from vertebra.build.packaging import standalone as standalone_mod
from vertebra.build.packaging.standalone import StandaloneBuilder, detect_freethreaded_sdist_packages
from vertebra.build.packaging.targets import BuildTarget
from vertebra.utils.serializers import decode_json, encode_json


def _make_target(
    *,
    os_name: str = "darwin",
    arch: str = "aarch64",
    libc: str = "apple",
    python_version: str = "3.14",
    rust_triple: str | None = None,
) -> BuildTarget:
    """Create a deterministic BuildTarget for packaging branch tests."""
    triple = rust_triple or f"{arch}-{'apple-darwin' if os_name == 'darwin' else f'unknown-{os_name}-{libc}'}"
    return BuildTarget(
        os_name=os_name,
        arch=arch,
        libc=libc,
        python_version=python_version,
        rust_triple=triple,
    )


def _sha256_bytes(data: bytes) -> str:
    """Return hex SHA-256 digest of bytes."""
    return hashlib.sha256(data).hexdigest()


def _make_runtime_tar(
    archive_path: Path,
    entries: list[tuple[str, bytes | str | None, str]],
) -> str:
    """Write a tar archive with explicit member kinds and return its SHA-256 hex digest."""
    with tarfile.open(archive_path, "w") as tar:
        for name, content, kind in entries:
            info = tarfile.TarInfo(name=name)
            if kind == "dir":
                info.type = tarfile.DIRTYPE
                tar.addfile(info)
            elif kind == "sym":
                info.type = tarfile.SYMTYPE
                info.linkname = str(content or "")
                tar.addfile(info)
            elif kind == "fifo":
                info.type = tarfile.FIFOTYPE
                tar.addfile(info)
            else:
                raw = content.encode("utf-8") if isinstance(content, str) else (content or b"")
                info.size = len(raw)
                tar.addfile(info, io.BytesIO(raw))
    return _sha256_bytes(archive_path.read_bytes())


def _write_minimal_spa_output(output: Path) -> None:
    """Populate a valid static SPA output directory with matching ownership metadata."""
    output.mkdir(parents=True, exist_ok=True)
    (output / "index.html").write_text("<html></html>", encoding="utf-8")
    (output / "manifest.json").write_text("{}\n", encoding="utf-8")
    (output / "vertebra-config.js").write_text("globalThis.__VERTEBRA_CONFIG__ = {};\n", encoding="utf-8")
    owner = output / ".vertebra/spa/manifest.json"
    owner.parent.mkdir(parents=True, exist_ok=True)
    owner.write_text(encode_json(spa_mod._output_ownership(output)) + "\n", encoding="utf-8")


def test_spa_asset_base_and_api_base_validation() -> None:
    """Validate accepted and rejected asset base and API base URL forms."""
    assert spa_mod._asset_base(".") == "./"
    assert spa_mod._asset_base("./") == "./"
    assert spa_mod._asset_base("/") == "/"
    assert spa_mod._asset_base("/static/v1") == "/static/v1/"
    assert spa_mod._asset_base("/app%20name/assets/") == "/app%20name/assets/"

    for bad_asset in (123, "static/", "/a?b", "/a#b", "/a\\b", "/a/../b", "/a/./b", "/a//b", "/a/\x01b", "/a/%2fb"):
        with pytest.raises(ValueError, match="Asset base URL"):
            spa_mod._asset_base(bad_asset)

    assert spa_mod._api_base("") == ""
    assert spa_mod._api_base("/api/v1") == "/api/v1"
    assert spa_mod._api_base("https://api.example.com/v1") == "https://api.example.com/v1"
    assert spa_mod._api_base("http://127.0.0.1:8000") == "http://127.0.0.1:8000"

    for bad_api in (
        42,
        " /api",
        "/api\n",
        "/api\\x",
        "//evil.example",
        "http://example.com:99999",
        "https://example.com?a=1",
        "https://example.com#frag",
        "https://user:pass@example.com",
        "ftp://example.com",
        "relative/path",
    ):
        with pytest.raises(ValueError, match="API base URL"):
            spa_mod._api_base(bad_api)


def test_spa_select_entries_and_output_directory_branches(tmp_path: Path) -> None:
    """Exercise entry selection errors, worker/SW validation, and protected output checks."""
    project = tmp_path / "proj"
    project.mkdir()
    src_dir = project / "src"
    src_dir.mkdir()
    entry_a = src_dir / "main.ts"
    entry_b = src_dir / "admin.ts"
    sw_file = src_dir / "sw.ts"
    worker_file = src_dir / "worker.ts"
    css_file = src_dir / "style.css"
    for f in (entry_a, entry_b, sw_file, worker_file, css_file):
        f.write_text("export {};\n", encoding="utf-8")

    with pytest.raises(ValueError, match="frontend_root must stay within"):
        spa_mod._select_entries(project, BuildConfig(), None, frontend_root=tmp_path)

    with pytest.raises(ValueError, match="Configure a frontend entry"):
        spa_mod._select_entries(project, BuildConfig(entries=()), None, frontend_root=project)

    multi_cfg = BuildConfig(
        entry_configs=(
            BuildEntryConfig(src="src/main.ts", target="browser"),
            BuildEntryConfig(src="src/admin.ts", target="browser"),
        )
    )
    with pytest.raises(ValueError, match="Select one configured frontend entry"):
        spa_mod._select_entries(project, multi_cfg, None, frontend_root=project)

    with pytest.raises(ValueError, match="not configured"):
        spa_mod._select_entries(project, multi_cfg, "src/worker.ts", frontend_root=project)

    bad_ext_cfg = BuildConfig(entry_configs=(BuildEntryConfig(src="src/style.css", target="browser"),))
    with pytest.raises(ValueError, match="existing JS or TS module"):
        spa_mod._select_entries(project, bad_ext_cfg, None, frontend_root=project)

    bad_sw_cfg = BuildConfig(
        entry_configs=(
            BuildEntryConfig(src="src/main.ts", target="browser"),
            BuildEntryConfig(src="src/missing-sw.ts", target="service-worker"),
        )
    )
    with pytest.raises(ValueError, match="service-worker entry"):
        spa_mod._select_entries(project, bad_sw_cfg, None, frontend_root=project)

    bad_worker_cfg = BuildConfig(
        entry_configs=(
            BuildEntryConfig(src="src/main.ts", target="browser"),
            BuildEntryConfig(src="src/style.css", target="worker"),
        )
    )
    with pytest.raises(ValueError, match="worker entry"):
        spa_mod._select_entries(project, bad_worker_cfg, None, frontend_root=project)

    full_cfg = BuildConfig(
        entry_configs=(
            BuildEntryConfig(src="src/main.ts", target="browser"),
            BuildEntryConfig(src="src/sw.ts", target="service-worker"),
            BuildEntryConfig(src="src/worker.ts", target="worker"),
        )
    )
    source, sw_list, worker_list = spa_mod._select_entries(project, full_cfg, None, frontend_root=project)
    assert source == entry_a.resolve()
    assert len(sw_list) == 1
    assert len(worker_list) == 1

    sym_out = project / "symdist"
    sym_out.symlink_to(project / "src")
    file_out = project / "notadir"
    file_out.write_text("x", encoding="utf-8")
    for bad_out in ("symdist", ".", "../outside", "public", ".git", ".vertebra", "node_modules", "src", "notadir"):
        with pytest.raises(ValueError, match="dedicated to the build"):
            spa_mod._output_directory(project, bad_out, [entry_a], frontend_root=project)

    assert spa_mod._output_directory(project, "dist", [entry_a], frontend_root=project) == (project / "dist").resolve()


def test_spa_sdk_aliases_relative_artifact_and_manifest(tmp_path: Path) -> None:
    """Exercise SDK alias resolution, unsafe path rejection, and asset graph manifest assembly."""
    assert spa_mod._sdk_aliases(None) == {}

    client_dir = tmp_path / "client"
    client_dir.mkdir(parents=True)
    (client_dir / "index.js").write_text("export const a = 1;", encoding="utf-8")
    (client_dir / "package.json").write_text(
        encode_json(
            {
                "exports": {
                    ".": {"import": "./dist/index.js", "types": "./dist/index.d.ts"},
                    "./missing": {"import": "./dist/missing.js", "types": "./dist/missing.d.ts"},
                }
            }
        ),
        encoding="utf-8",
    )
    aliases = spa_mod._sdk_aliases(client_dir)
    assert aliases == {"@vertebra/client": str(client_dir / "index.js")}

    assert spa_mod._relative_artifact("./assets/app.js") == "assets/app.js"
    for unsafe in ("/abs/a.js", "", "../escape.js", "a\\b.js"):
        with pytest.raises(ValueError, match="unsafe output path"):
            spa_mod._relative_artifact(unsafe)

    stage = tmp_path / "stage"
    stage.mkdir()
    (stage / "app-1.js").write_text("import './chunk-1.js';", encoding="utf-8")
    (stage / "chunk-1.js").write_text("export const x = 1;", encoding="utf-8")
    (stage / "lazy-1.js").write_text("export const y = 2;", encoding="utf-8")
    (stage / "app-1.css").write_text("body{}", encoding="utf-8")
    (stage / "core.wasm").write_bytes(b"\x00asm")

    manifest = spa_mod._manifest(
        stage,
        {
            "entry": ["app-1.js"],
            "paths": ["app-1.js", "chunk-1.js", "lazy-1.js", "app-1.css", "core.wasm"],
            "graph": {
                "app-1.js": {
                    "cssBundle": "app-1.css",
                    "imports": [
                        {"kind": "import-statement", "path": "chunk-1.js"},
                        {"kind": "dynamic-import", "path": "lazy-1.js"},
                        {"kind": "import-statement", "path": "ext.js", "external": True},
                        {"kind": "import-statement", "path": "ghost.js"},
                        {"kind": "url-token", "path": "core.wasm"},
                    ],
                },
                "chunk-1.js": {"imports": []},
                "app-1.css": {"imports": []},
            },
        },
    )
    entry = manifest.entries["app-1.js"]
    assert entry.is_entry is True
    assert entry.imports == ("chunk-1.js",)
    assert entry.dynamic_imports == ("lazy-1.js",)
    assert entry.css == ("app-1.css",)
    assert entry.assets == ("core.wasm",)
    assert entry.integrity is not None
    assert entry.integrity.startswith("sha384-")

    with pytest.raises(RuntimeError, match="complete browser asset graph"):
        spa_mod._manifest(stage, {"entry": [], "paths": ["app-1.js"], "graph": {}})

    with pytest.raises(RuntimeError, match="did not include the frontend entry"):
        spa_mod._manifest(stage, {"entry": ["app-1.js"], "paths": ["app-1.js"], "graph": {}})


def test_spa_worker_and_service_worker_compilation_and_staging(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise worker and service worker bundling, hashing, asset dedup, and collision guards."""
    scratch = tmp_path / "scratch"
    stage = tmp_path / "stage"
    scratch.mkdir()
    stage.mkdir()
    entry_src = tmp_path / "main.ts"
    entry_src.write_text("export {};", encoding="utf-8")
    worker_src = tmp_path / "w.ts"
    worker_src.write_text("self.onmessage = () => {};", encoding="utf-8")
    sw_src = tmp_path / "sw.ts"
    sw_src.write_text("self.addEventListener('fetch', () => {});", encoding="utf-8")

    worker_cfg = BuildEntryConfig(src="w.ts", target="worker", output="workers/calc.js", hash=True)
    sw_cfg = BuildEntryConfig(src="sw.ts", target="service-worker", output="sw.js")

    def _fake_batch_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        req = decode_json(kwargs["input"])
        assert req["workers"][0]["publicPath"] == "../"
        browser_outdir = Path(req["outdir"])
        (browser_outdir / "app.js").write_text("console.log('app');", encoding="utf-8")
        worker_outdir = Path(req["workers"][0]["outdir"])
        (worker_outdir / "calc.js").write_text("console.log('worker');", encoding="utf-8")
        (worker_outdir / "extra.wasm").write_bytes(b"\x00asm")
        sw_outdir = Path(req["serviceWorkers"][0]["outdir"])
        (sw_outdir / "sw.js").write_text("self.addEventListener('fetch', () => {});", encoding="utf-8")
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=encode_json(
                {
                    "entry": ["app.js"],
                    "paths": ["app.js"],
                    "graph": {"app.js": {"imports": []}},
                    "workers": [{"entry": ["calc.js"], "paths": ["calc.js", "extra.wasm"]}],
                    "serviceWorkers": [{"entry": ["sw.js"]}],
                    "rewrittenWorkers": [],
                }
            ),
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_batch_run)
    _manifest, compiled_workers, sw_outputs, _rewritten, _hashed = spa_mod._bundle_batch(
        "bun",
        tmp_path,
        entry_src,
        stage,
        scratch,
        "./",
        {},
        worker_entries=[(worker_cfg, worker_src)],
        sw_entries=[(sw_cfg, sw_src)],
        minify=True,
        env=None,
    )
    assert len(compiled_workers) == 1
    compiled = compiled_workers[0]
    assert compiled.rel_path.startswith("workers/calc-")
    assert compiled.rel_path.endswith(".js")
    assert compiled.asset_files == ("extra.wasm",)

    (stage / "extra.wasm").write_bytes(b"\x00asm")
    key, entry = spa_mod._stage_worker(compiled, stage)
    assert key == compiled.rel_path
    assert entry.target == "worker"
    assert (stage / compiled.rel_path).is_file()

    with pytest.raises(ValueError, match="collides with another generated output"):
        spa_mod._stage_worker(compiled, stage)

    (stage / "extra.wasm").write_bytes(b"different")
    compiled_alt = spa_mod._CompiledWorker(
        cfg=worker_cfg,
        rel_path="workers/calc-alt.js",
        worker_stage=compiled.worker_stage,
        entry_file=compiled.entry_file,
        asset_files=("extra.wasm",),
    )
    with pytest.raises(ValueError, match="Worker asset collides"):
        spa_mod._stage_worker(compiled_alt, stage)

    reserved_worker = spa_mod._CompiledWorker(
        cfg=worker_cfg,
        rel_path="index.html",
        worker_stage=compiled.worker_stage,
        entry_file=compiled.entry_file,
        asset_files=(),
    )
    with pytest.raises(ValueError, match="reserved build file"):
        spa_mod._stage_worker(reserved_worker, stage)

    reserved_asset_worker = spa_mod._CompiledWorker(
        cfg=worker_cfg,
        rel_path="workers/ok2.js",
        worker_stage=compiled.worker_stage,
        entry_file=compiled.entry_file,
        asset_files=("vertebra-hmr.js",),
    )
    with pytest.raises(ValueError, match="Worker asset collides with a reserved"):
        spa_mod._stage_worker(reserved_asset_worker, stage)

    assert len(sw_outputs) == 1
    sw_out_cfg, sw_rel_path, sw_stage, sw_emitted = sw_outputs[0]
    sw_key, sw_entry = spa_mod._stage_service_worker(sw_out_cfg, sw_rel_path, sw_stage, sw_emitted, stage)
    assert sw_key == "sw.js"
    assert sw_entry.target == "service-worker"

    with pytest.raises(ValueError, match="collides with another generated output"):
        spa_mod._stage_service_worker(sw_out_cfg, sw_rel_path, sw_stage, sw_emitted, stage)

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **kwargs: subprocess.CompletedProcess(cmd, 1, stdout="", stderr="boom"),
    )
    with pytest.raises(RuntimeError, match="boom"):
        spa_mod._bundle_batch(
            "bun",
            tmp_path,
            entry_src,
            stage,
            scratch,
            "/",
            {},
            worker_entries=[(worker_cfg, worker_src)],
            sw_entries=[],
            minify=False,
            env=None,
        )

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **kwargs: subprocess.CompletedProcess(
            cmd,
            0,
            stdout=encode_json(
                {
                    "entry": ["app.js"],
                    "paths": ["app.js"],
                    "graph": {"app.js": {"imports": []}},
                    "workers": [{"entry": []}],
                    "serviceWorkers": [],
                }
            ),
            stderr="",
        ),
    )
    with pytest.raises(RuntimeError, match="emit one entry bundle"):
        spa_mod._bundle_batch(
            "bun",
            tmp_path,
            entry_src,
            stage,
            scratch,
            "/",
            {},
            worker_entries=[(worker_cfg, worker_src)],
            sw_entries=[],
            minify=False,
            env=None,
        )

    sw_cfg_reserved = BuildEntryConfig(src="sw.ts", target="service-worker", output="index.html")
    with pytest.raises(ValueError, match="reserved build file"):
        spa_mod._bundle_batch(
            "bun",
            tmp_path,
            entry_src,
            stage,
            scratch,
            "/",
            {},
            worker_entries=[],
            sw_entries=[(sw_cfg_reserved, sw_src)],
            minify=True,
            env=None,
        )


def test_spa_html_rendering_public_copy_and_atomic_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise HTML template injection, public copy guards, ownership checks, and rollback."""
    frontend = tmp_path / "fe"
    frontend.mkdir()
    entry_src = (frontend / "src/main.ts").resolve()
    entry_src.parent.mkdir(parents=True)
    entry_src.write_text("export {};", encoding="utf-8")

    raw_html = (
        "<html><head><!-- </head> <script src='/src/main.ts'></script> -->"
        "<script src='/src/main.ts'></script>"
        "<script src='./src/main.ts'></script>"
        "<script src='https://cdn.example/a.js'></script>"
        "<script src='/other.js?v=1'></script>"
        "<script src='/bad\x01.js'></script>"
        "</head><body></body></html>"
    )
    stripped = spa_mod._strip_entry_scripts(
        raw_html,
        template_dir=frontend,
        frontend_root=frontend,
        entry_source=entry_src,
    )
    assert "<!-- </head> <script src='/src/main.ts'></script> -->" in stripped
    assert "https://cdn.example/a.js" in stripped
    assert "/other.js?v=1" in stripped
    assert "<script src='./src/main.ts'></script>" not in stripped

    rendered_tpl = spa_mod._render_index_html(
        stripped,
        title="Ignored",
        root_id="root",
        runtime_href="/vertebra-config.js",
        asset_tags='<script type="module" src="/app.js"></script>',
        hmr_href="/vertebra-hmr.js",
    )
    assert "/vertebra-config.js" in rendered_tpl
    assert "/vertebra-hmr.js" in rendered_tpl

    with pytest.raises(ValueError, match="closing </head>"):
        spa_mod._render_index_html(
            "<html><!-- </head> --><body></body></html>",
            title="T",
            root_id="app",
            runtime_href="/r.js",
            asset_tags="",
            hmr_href=None,
        )

    default_html = spa_mod._render_index_html(
        None,
        title="<App & Co>",
        root_id='root"id',
        runtime_href="/vertebra-config.js",
        asset_tags='<script src="/app.js"></script>',
        hmr_href=None,
    )
    assert "&lt;App &amp; Co&gt;" in default_html
    assert 'id="root&quot;id"' in default_html

    stage = tmp_path / "doc_stage"
    stage.mkdir()
    manifest = AssetManifest(entries={"app.js": ManifestEntry(file="app.js", is_entry=True)})
    spa_mod._write_document(
        stage,
        manifest,
        "/",
        "/api",
        development=True,
        disable_service_worker=True,
    )
    assert (stage / "vertebra-hmr.js").is_file()
    assert "disableServiceWorker" in (stage / "vertebra-config.js").read_text(encoding="utf-8")

    public = tmp_path / "public"
    (public / "icons").mkdir(parents=True)
    (public / "icons/logo.svg").write_text("<svg/>", encoding="utf-8")
    tpl_file = public / "index.html"
    tpl_file.write_text("<html><head></head></html>", encoding="utf-8")
    spa_mod._copy_public(public, stage, exclude=tpl_file.resolve())
    assert (stage / "icons/logo.svg").is_file()

    (public / "manifest.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="collides with a generated output"):
        spa_mod._copy_public(public, stage, exclude=None)
    (public / "manifest.json").unlink()

    (public / "link.txt").symlink_to(public / "icons/logo.svg")
    fresh_stage = tmp_path / "fresh_stage"
    fresh_stage.mkdir()
    with pytest.raises(ValueError, match="cannot contain symlinks"):
        spa_mod._copy_public(public, fresh_stage, exclude=tpl_file.resolve())
    (public / "link.txt").unlink()

    sym_public = tmp_path / "sym_public"
    sym_public.symlink_to(public)
    with pytest.raises(ValueError, match="cannot be a symlink"):
        spa_mod._copy_public(sym_public, stage, exclude=None)

    spa_mod._copy_public(tmp_path / "missing_public", stage, exclude=None)

    out_dir = tmp_path / "published"
    stage_a = tmp_path / "stage_a"
    _write_minimal_spa_output(stage_a)
    spa_mod._publish(stage_a, out_dir, tmp_path / "prev_a")
    assert (out_dir / "index.html").is_file()

    (out_dir / "rogue.txt").write_text("tamper", encoding="utf-8")
    stage_b = tmp_path / "stage_b"
    _write_minimal_spa_output(stage_b)
    with pytest.raises(ValueError, match="does not match a generated static SPA output"):
        spa_mod._publish(stage_b, out_dir, tmp_path / "prev_b")
    (out_dir / "rogue.txt").unlink()

    def _fail_place(_src: Path, _dst: Path) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(spa_mod, "_place_tree", _fail_place)
    stage_c = tmp_path / "stage_c"
    _write_minimal_spa_output(stage_c)
    with pytest.raises(OSError, match="disk full"):
        spa_mod._publish(stage_c, out_dir, tmp_path / "prev_c")


def test_spa_export_static_spa_end_to_end_and_exdev_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Exercise export_static_spa with mocked Bun, precompress, and EXDEV backup/place fallbacks."""
    project = tmp_path / "app"
    (project / "src").mkdir(parents=True)
    (project / "public").mkdir()
    (project / "src/main.ts").write_text("console.log('hi');", encoding="utf-8")
    (project / "src/worker.ts").write_text("self.onmessage = () => {};", encoding="utf-8")
    (project / "src/sw.ts").write_text("self.onfetch = () => {};", encoding="utf-8")
    (project / "index.html").write_text("<html><head></head><body></body></html>", encoding="utf-8")
    (project / "public/robots.txt").write_text("User-agent: *", encoding="utf-8")

    cfg = BuildConfig(
        entry_configs=(
            BuildEntryConfig(src="src/main.ts", target="browser"),
            BuildEntryConfig(src="src/worker.ts", target="worker", hash=True),
            BuildEntryConfig(src="src/sw.ts", target="service-worker", output="sw.js"),
        ),
        outdir="dist",
        html_template="index.html",
        precompress=True,
    )

    monkeypatch.setattr(shutil, "which", lambda _name: None)
    with pytest.raises(RuntimeError, match="require Bun on PATH"):
        spa_mod.export_static_spa(project, cfg)

    monkeypatch.setattr(shutil, "which", lambda _name: "/usr/local/bin/bun")
    monkeypatch.setattr(ImportMapGenerator, "sync_wheel_client", staticmethod(lambda _dir: None))

    def _fake_bun(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        req = decode_json(kwargs["input"])
        outdir = Path(req["outdir"])
        (outdir / "main-abc.js").write_text("console.log(1);", encoding="utf-8")
        workers_meta: list[dict[str, Any]] = []
        for worker_spec in req.get("workers", ()):
            worker_outdir = Path(worker_spec["outdir"])
            (worker_outdir / "worker.js").write_text("worker", encoding="utf-8")
            workers_meta.append({"entry": ["worker.js"], "paths": ["worker.js"]})
        sw_meta: list[dict[str, Any]] = []
        for sw_spec in req.get("serviceWorkers", ()):
            sw_outdir = Path(sw_spec["outdir"])
            (sw_outdir / "sw.js").write_text("sw", encoding="utf-8")
            sw_meta.append({"entry": ["sw.js"]})
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=encode_json(
                {
                    "entry": ["main-abc.js"],
                    "paths": ["main-abc.js"],
                    "graph": {"main-abc.js": {"imports": []}},
                    "workers": workers_meta,
                    "serviceWorkers": sw_meta,
                    "rewrittenWorkers": [],
                }
            ),
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_bun)
    precompressed_calls: list[list[str]] = []

    def _record_precompress(_stage: str, paths: list[str]) -> list[str]:
        precompressed_calls.append(paths)
        return []

    monkeypatch.setattr(
        spa_mod,
        "ensure_module",
        lambda *_a, **_kw: SimpleNamespace(precompress_assets=_record_precompress),
    )

    with caplog.at_level("WARNING"):
        published = spa_mod.export_static_spa(project, cfg)
    assert published == (project / "dist").resolve()
    assert (published / "index.html").is_file()
    assert (published / "sw.js").is_file()
    assert (published / "robots.txt").is_file()
    assert precompressed_calls and "manifest.json" not in precompressed_calls[0]
    assert any("was not referenced" in rec.message for rec in caplog.records)

    src_exdev = tmp_path / "exdev_src"
    src_exdev.mkdir()
    (src_exdev / "sub").mkdir()
    (src_exdev / "sub/a.txt").write_text("ok", encoding="utf-8")
    dst_exdev = tmp_path / "exdev_dst"
    orig_rename = Path.rename

    def _exdev_rename(self: Path, target: Path) -> Path:
        if self in (src_exdev, dst_exdev):
            raise OSError(errno.EXDEV, "cross-device")
        return orig_rename(self, target)

    monkeypatch.setattr(Path, "rename", _exdev_rename)
    spa_mod._place_tree(src_exdev, dst_exdev)
    assert (dst_exdev / "sub/a.txt").read_text(encoding="utf-8") == "ok"

    backup_dst = tmp_path / "exdev_backup"
    spa_mod._backup_output(dst_exdev, backup_dst)
    assert (backup_dst / "sub/a.txt").read_text(encoding="utf-8") == "ok"


def test_standalone_freethreaded_wheel_and_lockfile_detection(tmp_path: Path) -> None:
    """Exercise free-threaded wheel compatibility tags and lockfile inspection."""
    gil_target = _make_target(python_version="3.14")
    assert detect_freethreaded_sdist_packages(tmp_path, gil_target) == ()

    ft_darwin = _make_target(os_name="darwin", arch="aarch64", python_version="3.14t")
    ft_linux_musl = _make_target(os_name="linux", arch="x86_64", libc="musl", python_version="3.14t")
    ft_linux_glibc = _make_target(os_name="linux", arch="x86_64", libc="gnu", python_version="3.14t")
    ft_win = _make_target(os_name="windows", arch="x86_64", python_version="3.14t")

    assert standalone_mod._platform_tag_matches("musllinux_1_2_x86_64", ft_linux_musl) is True
    assert standalone_mod._platform_tag_matches("manylinux_2_17_x86_64", ft_linux_glibc) is True
    assert standalone_mod._platform_tag_matches("linux_x86_64", ft_linux_glibc) is True
    assert standalone_mod._platform_tag_matches("macosx_14_0_arm64", ft_darwin) is True
    assert standalone_mod._platform_tag_matches("macosx_14_0_universal2", ft_darwin) is True
    assert standalone_mod._platform_tag_matches("linux_aarch64", ft_darwin) is False
    assert standalone_mod._platform_tag_matches("win_amd64", ft_win) is True
    assert (
        standalone_mod._platform_tag_matches("unknown_any", _make_target(os_name="freebsd", python_version="3.14t"))
        is False
    )

    assert (
        standalone_mod._wheel_filename("https://files.example/pkg-1.0-py3-none-any.whl") == "pkg-1.0-py3-none-any.whl"
    )
    assert (
        standalone_mod._wheel_filename({"url": "https://files.example/pkg-1.0-cp314-abi3t-macosx_14_0_arm64.whl"})
        is not None
    )
    assert standalone_mod._wheel_filename({"filename": "notawheel.tar.gz"}) is None
    assert standalone_mod._wheel_filename(123) is None
    assert standalone_mod._parse_wheel_tags("bad.whl") is None

    assert (
        standalone_mod._wheel_entry_compatible("pkg-1.0-cp313-abi3t-macosx_14_0_arm64.whl", "cp314t", ft_darwin) is True
    )
    assert (
        standalone_mod._wheel_entry_compatible("pkg-1.0-cp315-abi3t-macosx_14_0_arm64.whl", "cp314t", ft_darwin)
        is False
    )
    assert (
        standalone_mod._wheel_entry_compatible("pkg-1.0-cp314-cp314-macosx_14_0_arm64.whl", "cp314t", ft_darwin)
        is False
    )

    (tmp_path / "uv.lock").write_text(
        """
[[package]]
name = "workspace-pkg"
version = "0.1.0"

[[package]]
name = "pure-pkg"
version = "1.0.0"
wheels = [{ filename = "pure_pkg-1.0.0-py3-none-any.whl" }]

[[package]]
name = "sdist-only"
version = "2.0.0"
sdist = { url = "https://example.com/sdist_only-2.0.0.tar.gz" }
""",
        encoding="utf-8",
    )
    (tmp_path / "pylock.toml").write_text("not valid [ toml", encoding="utf-8")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        flagged = detect_freethreaded_sdist_packages(tmp_path, ft_darwin)
    assert flagged == ("sdist-only==2.0.0",)
    assert any("Skipping unreadable lockfile" in str(item.message) for item in caught)


def test_standalone_requirements_tar_binary_and_relocation_helpers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise requirements lock parsing, tar archive validation, binary checks, and relocation."""
    good_hash = "a" * 64
    req_file = tmp_path / "requirements.lock"
    req_file.write_text(
        f"# header\nmsgspec==0.19.0 \\\n  --hash=sha256:{good_hash} # inline\n",
        encoding="utf-8",
    )
    assert b"msgspec==0.19.0" in standalone_mod._read_requirements_lock(req_file)

    bad_req = tmp_path / "bad.lock"
    bad_req.write_text("msgspec>=0.19.0\n", encoding="utf-8")
    with pytest.raises(ValueError, match="pinned versions and SHA-256"):
        standalone_mod._read_requirements_lock(bad_req)

    with pytest.raises(ValueError, match="pinned SHA-256 digest"):
        standalone_mod._expected_hash("short", "Archive")

    valid_tar = tmp_path / "python.tar"
    digest = _make_runtime_tar(
        valid_tar,
        [
            ("python", None, "dir"),
            ("python/install", None, "dir"),
            ("python/install/bin", None, "dir"),
            ("python/install/bin/python3", b"bin", "file"),
            ("python/install/bin/python", "python3", "sym"),
        ],
    )
    with pytest.raises(ValueError, match="SHA-256 digest mismatch"):
        standalone_mod._stage_python(valid_tar, "0" * 64, tmp_path / "u0", tmp_path / "r0")

    standalone_mod._stage_python(valid_tar, digest, tmp_path / "u1", tmp_path / "r1")
    assert (tmp_path / "r1/bin/python3").is_file()

    unsafe_tar = tmp_path / "unsafe.tar"
    unsafe_digest = _make_runtime_tar(unsafe_tar, [("../escape", b"x", "file")])
    with pytest.raises(ValueError, match="Unsafe runtime archive member"):
        standalone_mod._stage_python(unsafe_tar, unsafe_digest, tmp_path / "u2", tmp_path / "r2")

    fifo_tar = tmp_path / "fifo.tar"
    fifo_digest = _make_runtime_tar(fifo_tar, [("python/pipe", None, "fifo")])
    with pytest.raises(ValueError, match="Unsafe runtime archive member"):
        standalone_mod._stage_python(fifo_tar, fifo_digest, tmp_path / "u3", tmp_path / "r3")

    escaping_sym_tar = tmp_path / "sym.tar"
    sym_digest = _make_runtime_tar(
        escaping_sym_tar,
        [
            ("python/bin/python3", b"bin", "file"),
            ("python/bin/bad", "../../outside", "sym"),
        ],
    )
    with pytest.raises(ValueError, match="runtime archive link"):
        standalone_mod._stage_python(escaping_sym_tar, sym_digest, tmp_path / "u4", tmp_path / "r4")

    macho_bin = tmp_path / "macho"
    macho_header = (
        b"\xcf\xfa\xed\xfe"
        + (0x0100000C).to_bytes(4, "little")
        + b"\x00\x00\x00\x00"
        + (2).to_bytes(4, "little")
        + b"\x00\x00\x00\x00"
    )
    macho_bin.write_bytes(macho_header)
    darwin_target = _make_target(os_name="darwin", arch="aarch64", python_version="3.14")
    standalone_mod._check_native_binary(macho_bin, darwin_target, "Python runtime")

    bad_bin = tmp_path / "badbin"
    bad_bin.write_bytes(b"NOTABINARY0000000000")
    with pytest.raises(ValueError, match="does not match target"):
        standalone_mod._check_native_binary(bad_bin, darwin_target, "Python runtime")

    elf_bin = tmp_path / "elf"
    elf_header = b"\x7fELF\x02\x01" + b"\x00" * 10 + (3).to_bytes(2, "little") + (62).to_bytes(2, "little")
    elf_bin.write_bytes(elf_header)
    linux_target = _make_target(os_name="linux", arch="x86_64", libc="gnu", python_version="3.14")

    monkeypatch.setattr(
        standalone_mod,
        "_run_checked",
        lambda _cmd, _label, **_kw: "[Requesting program interpreter: /lib64/ld-linux-x86-64.so.2]",
    )
    standalone_mod._check_native_binary(elf_bin, linux_target, "Python runtime")

    monkeypatch.setattr(standalone_mod, "_run_checked", lambda _cmd, _label, **_kw: "no interpreter")
    with pytest.raises(ValueError, match="GNU Linux dynamic loader"):
        standalone_mod._check_native_binary(elf_bin, linux_target, "Python runtime")

    monkeypatch.setattr(
        standalone_mod,
        "_run_checked",
        lambda _cmd, _label, **_kw: "header\n\t@rpath/libpython3.14.dylib (compatibility)\n",
    )
    assert standalone_mod._linked_python(macho_bin, darwin_target, "Server") == (
        "@rpath/libpython3.14.dylib",
        "libpython3.14.dylib",
    )

    monkeypatch.setattr(
        standalone_mod,
        "_run_checked",
        lambda _cmd, _label, **_kw: "cmd LC_RPATH\n  cmdsize 32\n  path @loader_path/../lib (offset 12)\n",
    )
    assert (
        standalone_mod._relocatable_runtime_reference(
            macho_bin, darwin_target, "@rpath/libpython3.14.dylib", "libpython3.14.dylib"
        )
        is True
    )
    assert (
        standalone_mod._relocatable_runtime_reference(
            macho_bin, darwin_target, "/usr/lib/libpython3.14.dylib", "libpython3.14.dylib"
        )
        is False
    )

    monkeypatch.setattr(
        standalone_mod,
        "_run_checked",
        lambda _cmd, _label, **_kw: " 0x00000001 (RUNPATH) Library runpath: [$ORIGIN/../lib]\n",
    )
    assert (
        standalone_mod._relocatable_runtime_reference(
            elf_bin, linux_target, "libpython3.14.so.1.0", "libpython3.14.so.1.0"
        )
        is True
    )
    assert (
        standalone_mod._relocatable_runtime_reference(
            elf_bin, linux_target, "/usr/lib/libpython3.14.so.1.0", "libpython3.14.so.1.0"
        )
        is False
    )


def test_standalone_builder_build_and_sidecar_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise StandaloneBuilder.build(), sidecar validation errors, and sidecar bootstrap rendering."""
    target = _make_target(os_name="darwin", arch="aarch64", python_version="3.14t")
    missing_builder = StandaloneBuilder(tmp_path / "missing", target)
    with pytest.raises(FileNotFoundError, match="Project directory does not exist"):
        missing_builder.build(tmp_path / "out")

    fake_repo = tmp_path / "repo"
    (fake_repo / "src/rs/vertebra-core").mkdir(parents=True)
    (fake_repo / "src/py/vertebra").mkdir(parents=True)
    with pytest.raises(ValueError, match="Refusing to bundle Vertebra"):
        StandaloneBuilder(fake_repo, target, include_agent_skills=True).build(tmp_path / "out_repo")

    project = tmp_path / "myapp"
    project.mkdir()
    (project / "app.py").write_text("def app():\n    return 0\n", encoding="utf-8")
    (project / ".agents/skills/demo").mkdir(parents=True)
    (project / ".agents/skills/demo/SKILL.md").write_text("# demo\n", encoding="utf-8")
    server_bin = tmp_path / "vertebra-server"
    server_bin.write_bytes(b"#!/bin/sh\nexit 0\n")

    builder = StandaloneBuilder(
        project,
        target,
        entrypoint="app:app",
        server_binary=server_bin,
        include_agent_skills=True,
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = builder.build(
            tmp_path / "dist_app",
            freethreaded_sdist_packages=("legacy-ext==1.0.0",),
        )
    assert (out / "__main__.py").is_file()
    assert (out / "bin/vertebra-server").is_file()
    assert (out / "app/.agents/skills/demo/SKILL.md").is_file()
    manifest = decode_json((out / "manifest.json").read_bytes())
    assert manifest["agent_skills_staged"] is True
    assert manifest["freethreaded_sdist_warnings"] == ["legacy-ext==1.0.0"]
    assert any("legacy-ext==1.0.0" in str(item.message) for item in caught)

    bad_srv_builder = StandaloneBuilder(project, target, server_binary=tmp_path / "no-server")
    with pytest.raises(FileNotFoundError, match="Server binary does not exist"):
        bad_srv_builder.build(tmp_path / "dist_bad", emit_warnings=False)

    assert "os.execve" in builder._render_sidecar_bootstrap("server")
    assert "_accepts_zero_positional_args" in builder._render_sidecar_bootstrap("command")

    with pytest.raises(ValueError, match="Unsupported Tauri sidecar entry kind"):
        builder.build_sidecar(
            tmp_path / "sc",
            runtime_archive=server_bin,
            runtime_sha256="a" * 64,
            wheelhouse=tmp_path,
            requirements_lock=server_bin,
            server_sha256="a" * 64,
            entry_kind=cast("Any", "invalid"),
        )

    stage_dir = tmp_path / "sc_stage"
    (stage_dir / "runtime/bin").mkdir(parents=True)
    (stage_dir / "runtime/bin/python3").write_bytes(b"py")
    (stage_dir / "bin").mkdir()
    (stage_dir / "bin/vertebra-server").write_bytes(b"srv")
    (stage_dir / "site-packages").mkdir()
    (stage_dir / "__main__.py").write_text("print('ok')\n", encoding="utf-8")
    srv_hash = _sha256_bytes(b"srv")
    staged_paths = standalone_mod._staged_paths(stage_dir)
    sc_manifest = encode_json(
        {
            "server_binary": "bin/vertebra-server",
            "entry_kind": "server",
            "staged_paths": staged_paths,
            "runtime": {"python": "runtime/bin/python3", "server_sha256": srv_hash},
        }
    )
    (stage_dir / "manifest.json").write_text(sc_manifest, encoding="utf-8")
    (stage_dir / "build-manifest.json").write_text(sc_manifest, encoding="utf-8")
    standalone_mod._validate_staged_output(stage_dir)

    (stage_dir / "build-manifest.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="does not match a generated Tauri sidecar output"):
        standalone_mod._validate_staged_output(stage_dir)

    monkeypatch.setattr(shutil, "which", lambda _name: None)
    with pytest.raises(ValueError, match="requires uv on PATH"):
        standalone_mod._install_wheels(stage_dir, tmp_path / "scratch_w", tmp_path, b"")

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 0, stdout="server\n", stderr=""),
    )
    assert standalone_mod._probe_entry_kind(stage_dir, "app", "app") == "server"

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 1, stdout="", stderr="ImportError: nope\n"),
    )
    with pytest.raises(ValueError, match="Unable to classify"):
        standalone_mod._probe_entry_kind(stage_dir, "app", "app")

    darwin_target = _make_target(os_name="darwin", arch="aarch64", python_version="3.14")
    val_stage = tmp_path / "val_stage"
    (val_stage / "runtime/bin").mkdir(parents=True)
    (val_stage / "runtime/lib/python3.14").mkdir(parents=True)
    (val_stage / "runtime/lib/libpython3.14.dylib").write_bytes(b"lib")
    (val_stage / "runtime/bin/python3").write_bytes(b"py")
    monkeypatch.setattr(standalone_mod, "_check_native_binary", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        standalone_mod,
        "_linked_python",
        lambda *_a, **_kw: ("@loader_path/../lib/libpython3.14.dylib", "libpython3.14.dylib"),
    )
    monkeypatch.setattr(
        standalone_mod,
        "_run_checked",
        lambda *_a, **_kw: encode_json(
            {
                "implementation": "cpython",
                "platform": "darwin",
                "machine": "arm64",
                "version": "3.14.0",
                "free_threaded": False,
                "base_prefix": str((val_stage / "runtime").resolve()),
                "stdlib": str((val_stage / "runtime/lib/python3.14").resolve()),
                "library": "libpython3.14.dylib",
            }
        ),
    )
    meta = standalone_mod._validate_python(val_stage, darwin_target)
    assert meta["stdlib"] == "runtime/lib/python3.14"

    reloc_cmds: list[list[str]] = []

    def _record_cmd(cmd: list[str], _label: str, **_kw: Any) -> str:
        reloc_cmds.append(cmd)
        return ""

    monkeypatch.setattr(standalone_mod, "_run_checked", _record_cmd)
    srv_path = val_stage / "srv"
    srv_path.write_bytes(b"srv")
    assert standalone_mod._validate_server(srv_path, val_stage / "runtime/lib", darwin_target) == "libpython3.14.dylib"
    assert any(cmd[0] == "install_name_tool" for cmd in reloc_cmds)
    assert any(cmd[0] == "codesign" for cmd in reloc_cmds)

    linux_target = _make_target(os_name="linux", arch="x86_64", libc="gnu", python_version="3.14")
    (val_stage / "runtime/lib/libpython3.14.so.1.0").write_bytes(b"lib")
    monkeypatch.setattr(
        standalone_mod,
        "_linked_python",
        lambda *_a, **_kw: ("/usr/lib/libpython3.14.so.1.0", "libpython3.14.so.1.0"),
    )
    with pytest.raises(ValueError, match="absolute libpython loader path"):
        standalone_mod._validate_server(srv_path, val_stage / "runtime/lib", linux_target)

    monkeypatch.setattr(shutil, "which", lambda _name: "/usr/local/bin/uv")
    scratch_uv = tmp_path / "scratch_uv"
    scratch_uv.mkdir()
    standalone_mod._install_wheels(val_stage, scratch_uv, tmp_path, b"")
    assert (val_stage / "site-packages").is_dir()

    (val_stage / "app").mkdir()
    (val_stage / "app/a.pyc").write_bytes(b"pyc")
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 0, stdout="", stderr=""),
    )
    assert standalone_mod._compile_bytecode(val_stage, val_stage / "runtime/lib/python3.14") == 1

    pub_stage = tmp_path / "pub_stage"
    pub_stage.mkdir()
    (pub_stage / "ok.txt").write_text("new", encoding="utf-8")
    pub_out = tmp_path / "pub_out"
    standalone_mod._publish_directory(pub_stage, pub_out, tmp_path / "pub_prev")
    assert (pub_out / "ok.txt").read_text(encoding="utf-8") == "new"

    sym_pub = tmp_path / "sym_pub"
    sym_pub.symlink_to(pub_out)
    with pytest.raises(ValueError, match="cannot be a symbolic link"):
        standalone_mod._publish_directory(pub_stage, sym_pub, tmp_path / "pub_prev2")

    sc_project = tmp_path / "sc_proj"
    sc_project.mkdir()
    (sc_project / "app.py").write_text("def app():\n    return 0\n", encoding="utf-8")
    sc_archive = tmp_path / "py.tar"
    sc_archive.write_bytes(b"tar")
    sc_srv = tmp_path / "sc_srv"
    sc_srv.write_bytes(b"srvbin")
    sc_wheels = tmp_path / "sc_wheels"
    sc_wheels.mkdir()
    sc_lock = tmp_path / "sc_reqs.lock"
    sc_lock.write_text(f"pkg==1.0.0 --hash=sha256:{'b' * 64}\n", encoding="utf-8")

    monkeypatch.setattr(BuildTarget, "require_native_sidecar_staging", lambda _self: None)
    monkeypatch.setattr(
        standalone_mod,
        "_stage_python",
        lambda _a, _d, _s, rt: (
            (rt / "bin").mkdir(parents=True),
            (rt / "bin/python3").write_bytes(b"py"),
            (rt / "lib/python3.14").mkdir(parents=True),
        ),
    )
    monkeypatch.setattr(
        standalone_mod,
        "_validate_python",
        lambda _st, _t: {"version": "3.14.0", "stdlib": "runtime/lib/python3.14"},
    )
    monkeypatch.setattr(standalone_mod, "_validate_server", lambda *_a, **_kw: "libpython3.14.dylib")
    monkeypatch.setattr(
        standalone_mod,
        "_install_wheels",
        lambda st, *_a, **_kw: (st / "site-packages").mkdir(exist_ok=True),
    )
    monkeypatch.setattr(standalone_mod, "_probe_entry_kind", lambda *_a, **_kw: "command")
    monkeypatch.setattr(standalone_mod, "_compile_bytecode", lambda *_a, **_kw: 1)

    sc_builder = StandaloneBuilder(sc_project, darwin_target, entrypoint="app:app", server_binary=sc_srv)
    sc_out = sc_builder.build_sidecar(
        tmp_path / "sc_dist",
        runtime_archive=sc_archive,
        runtime_sha256=_sha256_bytes(b"tar"),
        wheelhouse=sc_wheels,
        requirements_lock=sc_lock,
        server_sha256=_sha256_bytes(b"srvbin"),
    )
    assert (sc_out / "__main__.py").is_file()
    assert decode_json((sc_out / "manifest.json").read_bytes())["entry_kind"] == "command"


def test_orchestrator_build_codegen_vite_and_native_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise BuildOrchestrator production, static, Vite fallback, codegen, and dev watch paths."""
    project = tmp_path / "project"
    (project / "src").mkdir(parents=True)
    entry = project / "src/main.ts"
    entry.write_text("export {};", encoding="utf-8")

    no_fe_orch = BuildOrchestrator(project, BuildConfig(entries=(), codegen=False))
    assert no_fe_orch.build() is False
    assert no_fe_orch.dev_proxy_url is None
    assert no_fe_orch.is_watching is False

    cfg = BuildConfig(
        entry_configs=(BuildEntryConfig(src="src/main.ts", target="browser"),),
        codegen=True,
        app="myapp:app",
        bundler="native",
        js=JsConfig(dependencies=("alpinejs@3.14.0",)),
    )
    snapshot = _codegen_config_snapshot(cfg)
    assert isinstance(snapshot["codegen_targets"], list)

    orch = BuildOrchestrator(project, cfg, hmr_base_url="http://127.0.0.1:8000")
    assert orch._normalize_css_hmr_path("src/a.css", project) == "src/a.css"
    assert orch._normalize_css_hmr_path(str(project / "src/a.css"), project) == "src/a.css"
    assert orch._normalize_css_hmr_path(str(tmp_path / "external.css"), project) == "external.css"

    vite_exports = orch.export_litestar_artifacts(
        SimpleNamespace(
            plugins=SimpleNamespace(plugins=[SimpleNamespace(export_vite_metadata=lambda: {"entry": "a.js"})]),
            state={"asyncapi": SimpleNamespace(export_asyncapi_schema=lambda: {"asyncapi": "3.0.0"})},
        ),
        output_dir=tmp_path / "artifacts",
    )
    assert set(vite_exports) == {"vite", "asyncapi"}
    assert (tmp_path / "artifacts/litestar-vite.json").is_file()
    assert (tmp_path / "artifacts/asyncapi.json").is_file()

    assert BuildOrchestrator(project, BuildConfig(dev_port=5199))._resolve_dev_port() == 5199
    auto_port = orch._resolve_dev_port()
    assert 5173 <= auto_port < 5200
    with pytest.raises(RuntimeError, match="No available port"):
        BuildOrchestrator._find_available_port(start=5199, end=5199)

    vite_build_calls: list[Path] = []
    monkeypatch.setattr(orch_mod, "run_vite_build", vite_build_calls.append)
    monkeypatch.setattr(orch_mod, "ensure_module", lambda *_a, **_kw: (_ for _ in ()).throw(ImportError("no native")))
    monkeypatch.setattr(ImportMapGenerator, "write", staticmethod(lambda *_a, **_kw: None))
    monkeypatch.setattr(ImportMapGenerator, "sync_wheel_client", staticmethod(lambda *_a, **_kw: None))
    monkeypatch.setattr(orch, "_run_codegen", lambda **_kw: None)

    assert orch.build() is True
    assert vite_build_calls == [project.resolve()]

    (project / "vertebra-js.lock").write_text("{}", encoding="utf-8")
    install_calls: list[tuple[Path, bool, bool]] = []
    monkeypatch.setattr(
        orch_mod,
        "install_js_dependencies",
        lambda p, *, frozen, offline: install_calls.append((p, frozen, offline)),
    )
    orch._resolve_js_deps()
    assert install_calls == [(project.resolve(), True, True)]

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 0, stdout="", stderr=""),
    )
    assert orch._run_codegen_subprocess() is True

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 1, stdout="", stderr="syntax error"),
    )
    assert orch._run_codegen_subprocess() is False

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: (_ for _ in ()).throw(subprocess.TimeoutExpired("python", 30)),
    )
    assert orch._run_codegen_subprocess() is False

    events_notified: list[tuple[str, str]] = []
    done_event = threading.Event()

    class _FakeBundler:
        is_dev_mode = True

        def __init__(self, _cfg: Any, dev_config: Any = None) -> None:
            self.dev_config = dev_config
            self.stopped = False
            self._polls = 0

        def build(self) -> Any:
            return SimpleNamespace(outputs=["app.js"], duration_ms=5)

        def start_dev(self) -> None:
            return None

        def poll_events(self, _timeout: int) -> list[str]:
            self._polls += 1
            if self._polls == 1:
                return [str(project / "src/style.css")]
            if self._polls == 2:
                return [str(project / "src/main.ts")]
            if self._polls == 3:
                done_event.set()
                raise RuntimeError("transient poll error")
            time.sleep(0.02)
            return []

        def stop_dev(self) -> None:
            self.stopped = True

    fake_native = SimpleNamespace(
        BundleEntrySpec=SimpleNamespace,
        BundleConfig=SimpleNamespace,
        BundleDevConfig=lambda **kw: SimpleNamespace(extensions=["ts", "js"], **kw),
        Bundler=_FakeBundler,
    )

    class _FakeNotifier:
        def __init__(self, _base: str) -> None:
            pass

        def notify_css_update(self, path: str) -> None:
            events_notified.append(("css", path))

        def notify_reload(self, *, reason: str) -> None:
            events_notified.append(("reload", reason))

        def notify_types_update(self) -> None:
            events_notified.append(("types", ""))

    monkeypatch.setattr(orch_mod, "ensure_module", lambda *_a, **_kw: fake_native)
    monkeypatch.setattr(orch_mod, "HmrNotifier", _FakeNotifier)
    orch._run_native(dev=True)
    assert done_event.wait(timeout=2.0)
    orch.stop()
    assert ("css", "src/style.css") in events_notified
    assert ("reload", "src/main.ts") in events_notified

    monkeypatch.setattr(orch_mod, "export_static_spa", lambda proj, *_a, **_kw: proj / "dist")
    assert orch.build_static() == project.resolve() / "dist"

    class _FakeViteServer:
        def __init__(self, _root: Path, port: int, *, base: str | None = None) -> None:
            del base
            self.proxy_url = f"http://127.0.0.1:{port}"
            self.started = False
            self.stopped = False

        def start(self) -> None:
            self.started = True

        def stop(self) -> None:
            self.stopped = True

    monkeypatch.setattr(orch_mod, "DevServerProcess", _FakeViteServer)
    vite_orch = BuildOrchestrator(
        project,
        BuildConfig(entry_configs=(BuildEntryConfig(src="src/main.ts", target="browser"),), bundler="vite"),
    )
    vite_orch._run_vite(dev=True)
    assert vite_orch.dev_proxy_url == "http://127.0.0.1:5173"
    vite_orch.stop()

    no_app_orch = BuildOrchestrator(project, BuildConfig(codegen=True, app=""))
    no_app_orch._run_codegen()

    emitted_routes: list[Any] = []

    class _FakeCodegenPlugin:
        def __init__(self, _cfg: Any) -> None:
            pass

        def emit_all(self, routes: Any, *, app: Any = None) -> None:
            del app
            emitted_routes.extend(routes)

    monkeypatch.setattr(orch_mod, "import_app", lambda _path: SimpleNamespace(plugins=None, state=None))
    monkeypatch.setattr(orch_mod, "RouteCollector", lambda: SimpleNamespace(collect=lambda _app: ["r1"]))
    monkeypatch.setattr(orch_mod, "CodegenPlugin", _FakeCodegenPlugin)
    cg_out = BuildOrchestrator(project, BuildConfig(codegen=True, app="pkg:app")).codegen_only(
        output_dir=tmp_path / "cg_out"
    )
    assert cg_out == tmp_path / "cg_out"
    assert emitted_routes == ["r1"]

    monkeypatch.setattr(orch_mod, "import_app", lambda _path: (_ for _ in ()).throw(RuntimeError("bad app")))
    with pytest.raises(RuntimeError, match="bad app"):
        BuildOrchestrator(project, BuildConfig(codegen=True, app="pkg:bad"))._run_codegen()

    captured_cb: list[Any] = []

    class _FakeCodegenWatcher:
        def __init__(self, _dir: Path, cb: Any) -> None:
            captured_cb.append(cb)
            self.is_running = True

        def start(self) -> None:
            return None

        def stop(self) -> None:
            self.is_running = False

    monkeypatch.setattr(orch_mod, "CodegenWatcher", _FakeCodegenWatcher)
    dev_orch = BuildOrchestrator(
        project,
        BuildConfig(entries=(), codegen=True, app="pkg:app"),
        hmr_base_url="http://127.0.0.1:8000",
    )
    monkeypatch.setattr(dev_orch, "_run_codegen", lambda **_kw: None)
    monkeypatch.setattr(dev_orch, "_run_codegen_subprocess", lambda **_kw: True)
    dev_orch.dev(watch_codegen=True)
    assert bool(dev_orch.is_watching)
    captured_cb[0]()
    assert ("types", "") in events_notified
    dev_orch.stop()

    assert isinstance(BuildOrchestrator._render_routes_ts([]), str)


def test_codegen_watcher_and_hmr_event_router_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise file classification, CodegenWatcher mtime/native loops, and HmrEventRouter."""
    assert classify_file("pyproject.toml") == "config"
    assert classify_file("app/views.py") == "python"
    assert classify_file("src/App.tsx") == "frontend"
    assert classify_file("README.md") == "unknown"

    assert _should_watch(Path("src/app.py")) is True
    assert _should_watch(Path(".git/config")) is False
    assert _is_watched_codegen_file(Path("src/app.py")) is True
    assert _is_watched_codegen_file(Path("pyproject.toml")) is True
    assert _is_watched_codegen_file(Path("src/app.css")) is False
    assert _is_watched_codegen_file(Path("__pycache__/app.py")) is False

    project = tmp_path / "watch_proj"
    project.mkdir()
    py_file = project / "app.py"
    py_file.write_text("x = 1\n", encoding="utf-8")

    monkeypatch.setattr(watch_mod, "import_optional", lambda _name: None)
    called = threading.Event()
    call_count = 0

    def _flaky_callback() -> None:
        nonlocal call_count
        call_count += 1
        called.set()
        if call_count == 1:
            raise RuntimeError("callback failure recovered")

    watcher = CodegenWatcher(project, _flaky_callback, poll_interval=0.02)
    watcher.start()
    watcher.start()
    assert bool(watcher.is_running)
    assert not bool(watcher.uses_native_watcher)
    time.sleep(0.04)
    py_file.write_text("x = 2\n", encoding="utf-8")
    assert called.wait(timeout=2.0)
    watcher.stop()
    assert not bool(watcher.is_running)

    native_called = threading.Event()

    class _FakeSourceWatcher:
        def __init__(self, _dirs: list[str], _exts: list[str], _debounce: int) -> None:
            self._polls = 0
            self.stopped = False

        def start(self) -> None:
            return None

        def poll_events(self, _timeout: int) -> list[str]:
            self._polls += 1
            if self._polls == 1:
                return [str(project / "README.md")]
            if self._polls == 2:
                return [str(py_file)]
            if self._polls == 3:
                raise RuntimeError("poll glitch")
            time.sleep(0.02)
            return []

        def stop(self) -> None:
            self.stopped = True

    monkeypatch.setattr(watch_mod, "import_optional", lambda _name: SimpleNamespace(SourceWatcher=_FakeSourceWatcher))
    native_watcher = CodegenWatcher(project, native_called.set, poll_interval=0.02)
    native_watcher.start()
    assert native_watcher.uses_native_watcher is True
    assert native_called.wait(timeout=2.0)
    native_watcher.stop()

    class _FailingStartWatcher(_FakeSourceWatcher):
        def start(self) -> None:
            raise OSError("inotify limit")

    monkeypatch.setattr(watch_mod, "import_optional", lambda _name: SimpleNamespace(SourceWatcher=_FailingStartWatcher))
    fallback_watcher = CodegenWatcher(project, lambda: None, poll_interval=0.05)
    fallback_watcher.start()
    assert fallback_watcher.uses_native_watcher is False
    fallback_watcher.stop()

    invalidated: list[list[Path]] = []
    hmr_updates: list[list[str]] = []
    router = HmrEventRouter(
        bridge=SimpleNamespace(invalidate=lambda *, changed_files: invalidated.append(changed_files)),
        on_hmr_update=hmr_updates.append,
    )
    router.route_event(["pyproject.toml", "pyproject.toml", "a.py", "a.py", "b.ts", "notes.md"])
    assert invalidated == [[Path("a.py")]]
    assert hmr_updates == [["b.ts"]]

    async def _exercise_router_broadcast() -> None:
        loop = asyncio.get_running_loop()
        router.set_event_loop(loop)
        delivered: list[str] = []
        closed_flags: list[str] = []

        class _GoodClient:
            async def send_text(self, payload: str) -> None:
                delivered.append(payload)

        class _AsyncStaleClient:
            async def send_text(self, _payload: str) -> None:
                raise ConnectionError("gone")

            async def close(self) -> None:
                closed_flags.append("async")

        class _SyncStaleClient:
            async def send_text(self, _payload: str) -> None:
                raise ConnectionError("gone")

            def close(self) -> None:
                closed_flags.append("sync")
                raise RuntimeError("close error suppressed")

        good = _GoodClient()
        stale_a = _AsyncStaleClient()
        stale_s = _SyncStaleClient()
        router.subscribe(good)
        router.subscribe(stale_a)
        router.subscribe(stale_s)
        assert router.client_count == 3

        router.route_event(["pyproject.toml", "app.css"])
        await asyncio.sleep(0.05)
        assert router.client_count == 1
        assert len(delivered) == 2
        assert set(closed_flags) == {"async", "sync"}
        router.unsubscribe(good)
        assert router.client_count == 0

    asyncio.run(_exercise_router_broadcast())

    closed_loop = asyncio.new_event_loop()
    closed_loop.close()
    router.set_event_loop(closed_loop)
    router.route_event(["pyproject.toml"])
