"""Public static SPA build tests using the browser asset graph."""

import base64
import errno
import gzip
import hashlib
import logging
import os
import re
import shutil
import subprocess
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from click.testing import CliRunner

from vertebra.build import spa as spa_mod
from vertebra.build.config import BuildConfig, BuildEntryConfig
from vertebra.build.import_map import ImportMapGenerator
from vertebra.build.spa import (
    _OWNERSHIP_FILE,
    _CompiledWorker,
    _output_ownership,
    _publish,
    _stage_worker,
    export_static_spa,
)
from vertebra.cli.build import build as build_cmd
from vertebra.framework.config import CrossOriginIsolationPolicy
from vertebra.framework.frontend.assets import AssetManifest, ManifestEntry, is_fingerprinted_asset
from vertebra.utils.serializers import decode_json, encode_json


def _project(path: Path, config: str = 'entry = "src/main.ts"') -> None:
    (path / "src").mkdir()
    (path / "pyproject.toml").write_text(f"[tool.vertebra]\n{config}\n", encoding="utf-8")
    (path / "src" / "main.ts").write_text('document.body.dataset.ready = "main";\n', encoding="utf-8")


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
@pytest.mark.parametrize("asset_base", ["./", "/portal"])
def test_static_cli_builds_hashed_sdk_css_lazy_wasm_and_public_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, asset_base: str
) -> None:
    _project(tmp_path, f'entry = "src/main.ts"\nasset_base_url = "{asset_base}"')
    src = tmp_path / "src"
    (src / "main.ts").write_text(
        """import { HttpClient } from "@vertebra/client";
import "./main.css";
import wasmURL from "./fixture.wasm";
const config = globalThis.__VERTEBRA_CONFIG__;
document.body.dataset.wasm = wasmURL;
document.body.dataset.client = String(new HttpClient({ baseURL: config.apiBaseURL }) instanceof HttpClient);
void import("./lazy").then(({ useLazy }) => useLazy());
""",
        encoding="utf-8",
    )
    (src / "lazy.ts").write_text('export function useLazy() { document.body.dataset.lazy = "ready"; }')
    (src / "main.css").write_text('body { color: #102030; background-image: url("./tile.svg"); }\n')
    (src / "tile.svg").write_text('<svg xmlns="http://www.w3.org/2000/svg"/>\n')
    wasm = b"\x00asm\x01\x00\x00\x00"
    (src / "fixture.wasm").write_bytes(wasm)
    (tmp_path / "public").mkdir()
    (tmp_path / "public" / "robots.txt").write_text("User-agent: *\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("API_BASE_URL", raising=False)
    base = "./" if asset_base == "./" else "/portal/"

    result = CliRunner().invoke(build_cmd, ["--target", "static", "--api-base-url", "https://api.example.test/v1"])
    assert result.exit_code == 0, result.output
    dist = tmp_path / "dist"
    index = (dist / "index.html").read_text()
    assert '<div id="app"></div>' in index
    assert f'src="{base}vertebra-config.js"' in index
    assert 'integrity="sha384-' in index
    assert re.search(rf'href="{re.escape(base)}main-[a-z0-9]{{8}}\.css"', index)
    root = re.search(r'<script type="module" src="[^\"]*/(?P<entry>main-[a-z0-9]{8}\.js)"', index)
    assert root is not None
    assert index.index("vertebra-config.js") < index.index(root["entry"])
    source = (dist / root["entry"]).read_text()
    assert "@vertebra/client" not in source
    css = next(dist.glob("main-*.css")).read_text()
    assert "#102030" in css and ("data:image/svg+xml" in css or bool(list(dist.glob("tile-*.svg"))))
    lazy = next(dist.glob("lazy-*.js"))
    assert f"{base}{lazy.name}" in source
    emitted_wasm = next(dist.glob("fixture-*.wasm"))
    assert emitted_wasm.read_bytes() == wasm
    assert f"{base}{emitted_wasm.name}" in source
    assert (dist / "robots.txt").read_text() == "User-agent: *\n"
    runtime = (dist / "vertebra-config.js").read_text()
    assert '"apiBaseURL":"https://api.example.test/v1"' in runtime


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_api_base_priority_escaping_and_assets_are_independent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _project(tmp_path, 'entry = "src/main.ts"\napi_base_url = "https://configured.example/v1"')
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("API_BASE_URL", raising=False)
    runner = CliRunner()
    expected = "https://configured.example/v1"

    def export(*args: str) -> tuple[dict[str, str], str]:
        result = runner.invoke(build_cmd, ["--target", "static", *args])
        assert result.exit_code == 0, result.output
        output = tmp_path / "dist"
        assets = {
            file.name: hashlib.sha256(file.read_bytes()).hexdigest()
            for file in output.iterdir()
            if file.is_file() and file.name != "vertebra-config.js"
        }
        return assets, (output / "vertebra-config.js").read_text()

    original, runtime = export()
    assert expected in runtime
    monkeypatch.setenv("API_BASE_URL", "https://environment.example")
    from_env, runtime = export()
    assert from_env == original and "https://environment.example" in runtime
    from_cli, runtime = export("--api-base-url", "https://argument.example/</script><meta>")
    assert from_cli == original and "https://argument.example/" in runtime
    assert "</script>" not in runtime and "\\u003c/script\\u003e" in runtime
    bootstrap = subprocess.run(
        [
            "bun",
            "--eval",
            (
                'globalThis.__VERTEBRA_CONFIG__ = {apiBaseURL:"http://127.0.0.1:4312"};'
                'await import("./vertebra-config.js");'
                "console.log(globalThis.__VERTEBRA_CONFIG__.apiBaseURL);"
            ),
        ],
        cwd=tmp_path / "dist",
        check=True,
        capture_output=True,
        text=True,
    )
    assert bootstrap.stdout.strip() == "http://127.0.0.1:4312"


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_requires_explicit_multi_entry_and_keeps_previous_build_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _project(tmp_path, 'entry = ["src/main.ts", "src/second.ts"]')
    second = tmp_path / "src" / "second.ts"
    second.write_text('document.body.dataset.page = "second";')
    monkeypatch.chdir(tmp_path)
    runner = CliRunner()
    build_args = ["--target", "static"]
    unselected = runner.invoke(build_cmd, build_args)
    assert unselected.exit_code != 0 and "--entry" in unselected.output
    selected = runner.invoke(build_cmd, [*build_args, "--entry", "src/second.ts"])
    assert selected.exit_code == 0, selected.output
    previous = (tmp_path / "dist" / "index.html").read_bytes()
    second.write_text("import './missing-module'\n")
    failed = runner.invoke(build_cmd, [*build_args, "--entry", "src/second.ts"])
    assert failed.exit_code != 0 and "missing-module" in failed.output
    assert (tmp_path / "dist" / "index.html").read_bytes() == previous


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_build_preserves_unowned_files_and_replaces_generated_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _project(tmp_path, 'entry = "src/main.ts"\noutdir = "site"')
    monkeypatch.chdir(tmp_path)
    site = tmp_path / "site"
    site.mkdir()
    user_file = site / "notes.md"
    user_file.write_bytes(b"Keep this file")
    runner = CliRunner()
    args = ["--target", "static"]

    rejected = runner.invoke(build_cmd, args)
    assert rejected.exit_code != 0 and "generated static SPA output" in " ".join(rejected.output.split())
    assert user_file.read_bytes() == b"Keep this file"
    assert not (site / "index.html").exists()

    user_file.unlink()
    first = runner.invoke(build_cmd, args)
    assert first.exit_code == 0, first.output
    first_entry = next(site.glob("main-*.js"))
    (tmp_path / "src" / "main.ts").write_text('document.body.dataset.ready = "changed";\n')
    rebuilt = runner.invoke(build_cmd, args)
    assert rebuilt.exit_code == 0, rebuilt.output
    assert not first_entry.exists()

    user_file.write_bytes(b"Keep this file in an exported tree")
    index = (site / "index.html").read_bytes()
    rejected = runner.invoke(build_cmd, args)
    assert rejected.exit_code != 0 and "generated static SPA output" in " ".join(rejected.output.split())
    assert user_file.read_bytes() == b"Keep this file in an exported tree"
    assert (site / "index.html").read_bytes() == index


def test_native_default_build_keeps_bundle_entrypoint_and_validates_static_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _project(tmp_path)
    monkeypatch.chdir(tmp_path)
    runner = CliRunner()
    invalid = runner.invoke(build_cmd, ["--api-base-url", "https://example.test"])
    assert invalid.exit_code != 0 and "--target static" in invalid.output
    for asset_base in ("//evil.example/", "/a/../b/", "https://evil.example", "/%2e%2e/"):
        result = runner.invoke(build_cmd, ["--target", "static", "--asset-base-url", asset_base])
        assert result.exit_code != 0 and "asset base" in result.output.lower()
    assert not (tmp_path / "dist").exists()
    pytest.importorskip("vertebra.build._native")
    default_build = runner.invoke(build_cmd, [])
    assert default_build.exit_code == 0, default_build.output
    assert (tmp_path / "dist" / "main.js").is_file()
    assert not (tmp_path / "dist" / "index.html").exists()


_SIBLINGS = (".br", ".gz", ".zst")
_BIG_MODULE = 'export const banner = "' + "vertebra static asset " * 200 + '";\n'


def _siblings(directory: Path) -> list[Path]:
    return sorted(path for path in directory.rglob("*") if path.suffix in _SIBLINGS)


def test_native_precompress_writes_decodable_siblings(tmp_path: Path) -> None:
    bundler = pytest.importorskip("vertebra.build._native")
    source = b"export const value = 'vertebra';\n" * 512
    (tmp_path / "app.js").write_bytes(source)
    (tmp_path / "tiny.js").write_bytes(b"export {};\n")
    assert bundler.precompress_assets(str(tmp_path), ["app.js", "tiny.js"]) == ["app.js.br", "app.js.gz", "app.js.zst"]
    assert gzip.decompress((tmp_path / "app.js.gz").read_bytes()) == source
    assert not list(tmp_path.glob("tiny.js.*"))


def _large_entry_project(path: Path, config: str = 'entry = "src/main.ts"') -> None:
    _project(path, config)
    (path / "src" / "big.ts").write_text(_BIG_MODULE, encoding="utf-8")
    (path / "src" / "main.ts").write_text(
        'import { banner } from "./big";\n'
        "function measure() {\n"
        "  const veryLongLocalIdentifierName = Math.random();\n"
        "  return veryLongLocalIdentifierName * 2;\n"
        "}\n"
        "document.body.dataset.banner = banner + String(measure());\n",
        encoding="utf-8",
    )


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_writes_precompressed_siblings_in_ownership_manifest(tmp_path: Path) -> None:
    pytest.importorskip("vertebra.build._native")
    _large_entry_project(tmp_path)
    output = export_static_spa(tmp_path, BuildConfig.load(tmp_path))
    entry = next(path for path in output.glob("main-*.js") if path.suffix == ".js")
    owned = decode_json((output / ".vertebra" / "spa" / "manifest.json").read_bytes())["paths"]
    relative = entry.relative_to(output).as_posix()
    for suffix in _SIBLINGS:
        sibling = output / f"{relative}{suffix}"
        assert sibling.is_file()
        assert f"{relative}{suffix}" in owned
    assert gzip.decompress((output / f"{relative}.gz").read_bytes()) == entry.read_bytes()
    assert not list(output.glob("manifest.json.*"))


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_honors_precompress_setting(tmp_path: Path) -> None:
    pytest.importorskip("vertebra.build._native")
    disabled = tmp_path / "disabled"
    disabled.mkdir()
    _large_entry_project(disabled, 'entry = "src/main.ts"\nprecompress = false')
    assert _siblings(export_static_spa(disabled, BuildConfig.load(disabled))) == []

    enabled = tmp_path / "enabled"
    enabled.mkdir()
    _large_entry_project(enabled)
    (enabled / "public").mkdir()
    vendor = b"window.vendor = true;\n" * 200
    (enabled / "public" / "vendor.js").write_bytes(vendor)
    (enabled / "public" / "vendor.js.gz").write_bytes(b"prebuilt gzip")
    config = BuildConfig.load(enabled)
    development = export_static_spa(enabled, config, development=True)
    assert _siblings(development) == [development / "vendor.js.gz"]
    output = export_static_spa(enabled, config)
    output = export_static_spa(enabled, config)
    assert (output / "vendor.js.gz").read_bytes() == b"prebuilt gzip"
    assert (output / "vendor.js.zst").is_file() and (output / "vendor.js.br").is_file()


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_development_export_skips_minification_and_precompression(tmp_path: Path) -> None:
    pytest.importorskip("vertebra.build._native")
    _large_entry_project(tmp_path)
    config = BuildConfig.load(tmp_path)

    def entry_source(output: Path) -> str:
        return next(path for path in output.glob("main-*.js") if path.suffix == ".js").read_text()

    production = export_static_spa(tmp_path, config)
    assert "veryLongLocalIdentifierName" not in entry_source(production)
    development = export_static_spa(tmp_path, config, development=True)
    assert "veryLongLocalIdentifierName" in entry_source(development)
    assert _siblings(development) == []
    assert (development / "vertebra-hmr.js").is_file()
    assert "vertebra-hmr.js" in (development / "index.html").read_text()


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_uses_supplied_sdk_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = tmp_path / "project"
    project.mkdir()
    _project(project)
    (project / "src" / "main.ts").write_text(
        'import { HttpClient } from "@vertebra/client";\ndocument.body.dataset.client = String(typeof HttpClient);\n',
        encoding="utf-8",
    )
    client = ImportMapGenerator.sync_wheel_client(tmp_path / "sdk")
    if client is None:
        pytest.skip("The @vertebra/client package is not available in this checkout")

    def refuse(output_dir: Path) -> Path | None:
        raise AssertionError(f"unexpected SDK copy into {output_dir}")

    monkeypatch.setattr(ImportMapGenerator, "sync_wheel_client", staticmethod(refuse))
    output = export_static_spa(project, BuildConfig.load(project), development=True, sdk_client=client)
    source = next(path for path in output.glob("main-*.js") if path.suffix == ".js").read_text()
    assert "@vertebra/client" not in source


@pytest.mark.skipif(
    not os.getenv("VERTEBRA_TEST_FIREFOX"), reason="Set VERTEBRA_TEST_FIREFOX for the real browser gate"
)
@pytest.mark.parametrize(("asset_base", "prefix"), [("./", "/"), ("/portal/", "/portal/")])
def test_export_runs_and_reloads_in_firefox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, asset_base: str, prefix: str
) -> None:
    _project(tmp_path, f'entry = "src/main.ts"\nasset_base_url = "{asset_base}"')
    source = tmp_path / "src"
    (source / "main.ts").write_text(
        """import { HttpClient } from "@vertebra/client";
import "./main.css";
import wasmURL from "./fixture.wasm";
const key = "spa-navigated";
if (!sessionStorage.getItem(key)) {
  sessionStorage.setItem(key, "yes");
  if (location.pathname === "/") location.hash = "#/details";
  else history.pushState({}, "", "details");
  location.reload();
} else {
  const color = getComputedStyle(document.body).color;
  const image = new Image();
  image.src = getComputedStyle(document.body).backgroundImage.slice(5, -2);
  await image.decode();
  const { instance } = await WebAssembly.instantiateStreaming(fetch(wasmURL));
  const { lazy } = await import("./lazy");
  const config = globalThis.__VERTEBRA_CONFIG__;
  const client = new HttpClient({ baseURL: config.apiBaseURL });
  const fontCount = (await document.fonts.load("16px VertebraFixture")).length;
  const proof = [color, image.naturalWidth, instance instanceof WebAssembly.Instance,
    lazy(), client instanceof HttpClient, fontCount, location.pathname + location.hash];
  await fetch("/__spa-proof?result=" + encodeURIComponent(JSON.stringify(proof)));
}
""",
        encoding="utf-8",
    )
    css = 'body { color: #102030; background-image: url("./tile.svg"); }\n'
    font = os.getenv("VERTEBRA_TEST_SPA_FONT") or next(
        (
            item
            for item in ("/System/Library/Fonts/Monaco.ttf", "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf")
            if Path(item).is_file()
        ),
        None,
    )
    if font:
        shutil.copyfile(font, source / "fixture.ttf")
        css += '@font-face { font-family: VertebraFixture; src: url("./fixture.ttf") format("truetype"); }\n'
    (source / "main.css").write_text(css)
    (source / "tile.svg").write_text('<svg xmlns="http://www.w3.org/2000/svg" height="2" width="3"/>\n')
    (source / "fixture.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00")
    (source / "lazy.ts").write_text('export function lazy() { return "loaded"; }')
    monkeypatch.chdir(tmp_path)
    result = CliRunner().invoke(build_cmd, ["--target", "static", "--api-base-url", "/mock-api"])
    assert result.exit_code == 0, result.output
    dist = tmp_path / "dist"
    ready = threading.Event()
    values: list[str] = []

    class Handler(SimpleHTTPRequestHandler):
        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            if parsed.path == "/__spa-proof":
                values.extend(parse_qs(parsed.query)["result"])
                ready.set()
                self.send_response(204)
                self.end_headers()
                return
            if not parsed.path.startswith(prefix):
                self.send_error(404)
                return
            resource = parsed.path.removeprefix(prefix)
            self.path = f"/{resource or 'index.html'}" if "." in resource else "/index.html"
            super().do_GET()

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=dist)) as server:
        thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        thread.start()
        profile = tmp_path / "firefox-profile"
        profile.mkdir()
        (profile / "user.js").write_text(
            'user_pref("app.update.auto", false);\n'
            'user_pref("browser.shell.checkDefaultBrowser", false);\n'
            'user_pref("network.captive-portal-service.enabled", false);\n'
            'user_pref("network.connectivity-service.enabled", false);\n',
            encoding="utf-8",
        )
        with subprocess.Popen(
            [
                os.environ["VERTEBRA_TEST_FIREFOX"],
                "--headless",
                "--no-remote",
                "--profile",
                str(profile),
                f"http://127.0.0.1:{server.server_port}{prefix}",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as browser:
            try:
                assert ready.wait(12), "The SPA did not report successful browser navigation and reload"
            finally:
                browser.terminate()
                browser.wait(timeout=5)
                server.shutdown()
                thread.join(timeout=5)
    route = "/#/details" if asset_base == "./" else "/portal/details"
    assert values == [f'["rgb(16, 32, 48)",3,true,"loaded",true,{int(bool(font))},"{route}"]']


def _write_owned_spa_tree(directory: Path, marker: str, extra_files: dict[str, str] | None = None) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "index.html").write_text(f"<html>{marker}</html>\n", encoding="utf-8")
    (directory / "manifest.json").write_text(f'{{"marker":"{marker}"}}\n', encoding="utf-8")
    (directory / "vertebra-config.js").write_text(f'window.__MARKER__ = "{marker}";\n', encoding="utf-8")
    for relative, content in (extra_files or {}).items():
        target = directory / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    owner = directory / _OWNERSHIP_FILE
    owner.parent.mkdir(parents=True, exist_ok=True)
    owner.write_text(encode_json(_output_ownership(directory)) + "\n", encoding="utf-8")


def _snapshot_tree(directory: Path) -> dict[str, bytes]:
    return {
        path.relative_to(directory).as_posix(): path.read_bytes()
        for path in sorted(directory.rglob("*"))
        if path.is_file()
    }


def test_publish_exdev_fresh_output_copies_cleanly(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(stage, "v1", {"assets/app-1234.js": "console.log('v1');\n"})
    expected = _snapshot_tree(stage)

    def fail_exdev(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(errno.EXDEV, "Invalid cross-device link", str(self), str(target))

    monkeypatch.setattr(Path, "rename", fail_exdev)
    _publish(stage, output, previous)

    assert output.is_dir()
    assert _snapshot_tree(output) == expected
    assert not previous.exists()


@pytest.mark.parametrize("err_no", [errno.EXDEV, errno.EBUSY])
def test_publish_cross_device_replaces_existing_owned_output_and_removes_stale_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, err_no: int
) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(output, "old", {"assets/stale-0000.js": "old\n", "legacy.txt": "remove me\n"})
    _write_owned_spa_tree(stage, "new", {"assets/fresh-9999.js": "new\n"})
    expected = _snapshot_tree(stage)

    def fail_rename(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(err_no, os.strerror(err_no), str(self), str(target))

    monkeypatch.setattr(Path, "rename", fail_rename)
    _publish(stage, output, previous)

    assert _snapshot_tree(output) == expected
    assert not (output / "assets" / "stale-0000.js").exists()
    assert not (output / "legacy.txt").exists()


def test_publish_mountpoint_ebusy_replaces_children_in_place(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(output, "old", {"assets/stale.js": "old\n"})
    _write_owned_spa_tree(stage, "new", {"assets/fresh.js": "new\n"})
    expected = _snapshot_tree(stage)
    original_inode = output.stat().st_ino
    real_rmdir = Path.rmdir

    def fail_rename(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(errno.EBUSY, "Device or resource busy", str(self), str(target))

    def fail_mountpoint_rmdir(self: Path) -> None:
        if self == output:
            raise OSError(errno.EBUSY, "Device or resource busy", str(self))
        real_rmdir(self)

    monkeypatch.setattr(Path, "rename", fail_rename)
    monkeypatch.setattr(Path, "rmdir", fail_mountpoint_rmdir)
    _publish(stage, output, previous)

    assert output.stat().st_ino == original_inode
    assert _snapshot_tree(output) == expected
    assert not (output / "assets" / "stale.js").exists()


def test_publish_exdev_mid_copy_failure_rolls_back_previous_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(output, "original", {"assets/keep.js": "keep\n"})
    _write_owned_spa_tree(stage, "broken", {"assets/partial.js": "partial\n"})
    original_snapshot = _snapshot_tree(output)
    real_copytree = shutil.copytree

    def fail_exdev(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(errno.EXDEV, "Invalid cross-device link", str(self), str(target))

    def failing_copytree(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
        if Path(src) == stage:
            Path(dst).mkdir(parents=True, exist_ok=True)
            (Path(dst) / "partial.js").write_text("corrupt", encoding="utf-8")
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_copytree(src, dst, *args, **kwargs)

    monkeypatch.setattr(Path, "rename", fail_exdev)
    monkeypatch.setattr(shutil, "copytree", failing_copytree)

    with pytest.raises(OSError) as exc_info:
        _publish(stage, output, previous)

    assert exc_info.value.errno == errno.ENOSPC
    assert _snapshot_tree(output) == original_snapshot


def test_publish_mountpoint_mid_copy_failure_rolls_back_in_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(output, "original", {"assets/keep.js": "keep\n"})
    _write_owned_spa_tree(stage, "broken", {"assets/partial.js": "partial\n"})
    original_snapshot = _snapshot_tree(output)
    real_rmdir = Path.rmdir
    real_copy2 = shutil.copy2

    def fail_ebusy(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(errno.EBUSY, "Device or resource busy", str(self), str(target))

    def fail_mountpoint_rmdir(self: Path) -> None:
        if self == output:
            raise OSError(errno.EBUSY, "Device or resource busy", str(self))
        real_rmdir(self)

    def failing_copy2(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
        src_path = Path(src)
        if src_path.is_relative_to(stage) and src_path.name == "manifest.json":
            raise OSError(errno.EIO, "Input/output error")
        return real_copy2(src, dst, *args, **kwargs)

    monkeypatch.setattr(Path, "rename", fail_ebusy)
    monkeypatch.setattr(Path, "rmdir", fail_mountpoint_rmdir)
    monkeypatch.setattr(shutil, "copy2", failing_copy2)

    with pytest.raises(OSError) as exc_info:
        _publish(stage, output, previous)

    assert exc_info.value.errno == errno.EIO
    assert _snapshot_tree(output) == original_snapshot


def test_publish_exdev_fresh_output_mid_copy_failure_cleans_partial_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(stage, "broken")

    def fail_exdev(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(errno.EXDEV, "Invalid cross-device link", str(self), str(target))

    def failing_copytree(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
        Path(dst).mkdir(parents=True, exist_ok=True)
        (Path(dst) / "index.html").write_text("partial", encoding="utf-8")
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(Path, "rename", fail_exdev)
    monkeypatch.setattr(shutil, "copytree", failing_copytree)

    with pytest.raises(OSError) as exc_info:
        _publish(stage, output, previous)

    assert exc_info.value.errno == errno.ENOSPC
    assert not output.exists()


def test_publish_non_exdev_rename_error_rolls_back_and_reraises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(output, "original")
    _write_owned_spa_tree(stage, "next")
    original_snapshot = _snapshot_tree(output)
    real_rename = Path.rename

    def fail_stage_rename(self: Path, target: str | os.PathLike[str]) -> Path:
        if self == stage:
            raise OSError(errno.EACCES, "Permission denied", str(self), str(target))
        return real_rename(self, target)

    monkeypatch.setattr(Path, "rename", fail_stage_rename)

    with pytest.raises(OSError) as exc_info:
        _publish(stage, output, previous)

    assert exc_info.value.errno == errno.EACCES
    assert _snapshot_tree(output) == original_snapshot


def test_publish_rejects_unowned_output_before_exdev_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stage = tmp_path / "stage"
    output = tmp_path / "dist"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(stage, "v1")
    output.mkdir()
    user_file = output / "notes.md"
    user_file.write_text("do not delete\n", encoding="utf-8")

    def fail_exdev(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(errno.EXDEV, "Invalid cross-device link", str(self), str(target))

    monkeypatch.setattr(Path, "rename", fail_exdev)

    with pytest.raises(ValueError, match="generated static SPA output"):
        _publish(stage, output, previous)

    assert user_file.read_text(encoding="utf-8") == "do not delete\n"
    assert not (output / "index.html").exists()
    assert not previous.exists()


def test_publish_rejects_symlink_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stage = tmp_path / "stage"
    real_dir = tmp_path / "real-dist"
    output = tmp_path / "dist-link"
    previous = tmp_path / "previous"
    _write_owned_spa_tree(stage, "v1")
    _write_owned_spa_tree(real_dir, "keep")
    output.symlink_to(real_dir, target_is_directory=True)
    expected = _snapshot_tree(real_dir)

    def fail_exdev(self: Path, target: str | os.PathLike[str]) -> Path:
        raise OSError(errno.EXDEV, "Invalid cross-device link", str(self), str(target))

    monkeypatch.setattr(Path, "rename", fail_exdev)

    with pytest.raises(ValueError, match="cannot be a symlink"):
        _publish(stage, output, previous)

    assert output.is_symlink()
    assert _snapshot_tree(real_dir) == expected
    assert not previous.exists()


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_builds_service_worker_unhashed_without_hmr_or_script_tag(tmp_path: Path) -> None:
    """Browser + service-worker entries export cleanly without --entry, HMR, or HTML script tags."""
    pytest.importorskip("vertebra.build._native")
    _project(
        tmp_path,
        """\
entry = "src/main.ts"

[[tool.vertebra.entries]]
src = "src/sw.ts"
target = "service-worker"
output = "sw.js"
""",
    )
    (tmp_path / "src" / "sw.ts").write_text(
        'const payload = "' + "offline-cache-entry " * 120 + '";\n'
        'self.addEventListener("fetch", () => console.log(payload));\n',
        encoding="utf-8",
    )
    config = BuildConfig.load(tmp_path)

    dev_out = export_static_spa(tmp_path, config, development=True)
    assert (dev_out / "sw.js").is_file()
    dev_sw = (dev_out / "sw.js").read_text(encoding="utf-8")
    assert "/__vertebra/hmr" not in dev_sw
    assert "vertebra-hmr.js" not in dev_sw
    dev_index = (dev_out / "index.html").read_text(encoding="utf-8")
    assert "sw.js" not in dev_index
    assert "vertebra-hmr.js" in dev_index

    prod_out = export_static_spa(tmp_path, config, development=False)
    assert (prod_out / "sw.js").is_file()
    prod_index = (prod_out / "index.html").read_text(encoding="utf-8")
    assert "sw.js" not in prod_index
    manifest = decode_json((prod_out / "manifest.json").read_bytes())
    assert "sw.js" in manifest
    assert manifest["sw.js"]["file"] == "sw.js"
    assert manifest["sw.js"]["isEntry"] is False
    owned = decode_json((prod_out / _OWNERSHIP_FILE).read_bytes())["paths"]
    assert "sw.js" in owned
    for suffix in _SIBLINGS:
        assert (prod_out / f"sw.js{suffix}").is_file()
        assert f"sw.js{suffix}" in owned


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_rejects_public_collision_with_service_worker_and_supports_disable_flag(tmp_path: Path) -> None:
    """Public file colliding with sw.js is rejected, and disable_service_worker sets runtime flag."""
    _project(
        tmp_path,
        """\
entry = "src/main.ts"

[[tool.vertebra.entries]]
src = "src/sw.ts"
target = "service-worker"
output = "sw.js"
""",
    )
    (tmp_path / "src" / "sw.ts").write_text('self.addEventListener("install", () => {});\n', encoding="utf-8")
    (tmp_path / "public").mkdir()
    (tmp_path / "public" / "sw.js").write_text("console.log('collision');\n", encoding="utf-8")
    config = BuildConfig.load(tmp_path)

    with pytest.raises(ValueError, match="collides with a generated output: sw.js"):
        export_static_spa(tmp_path, config, development=True)

    (tmp_path / "public" / "sw.js").unlink()
    output = export_static_spa(tmp_path, config, development=True, disable_service_worker=True)
    runtime_js = (output / "vertebra-config.js").read_text(encoding="utf-8")
    assert '"disableServiceWorker":true' in runtime_js


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_resolves_entries_public_and_node_modules_from_frontend_root(tmp_path: Path) -> None:
    """Exporting with frontend_root resolves entries, public/, and node_modules under frontend_root while anchoring outdir at project."""
    frontend = tmp_path / "frontend"
    (frontend / "src").mkdir(parents=True)
    (frontend / "public").mkdir(parents=True)
    pkg_dir = frontend / "node_modules" / "pkg"
    pkg_dir.mkdir(parents=True)
    (pkg_dir / "package.json").write_text('{"name":"pkg","type":"module","main":"index.js"}\n', encoding="utf-8")
    (pkg_dir / "index.js").write_text('export const label = "from-frontend-node-modules";\n', encoding="utf-8")
    (frontend / "src" / "main.ts").write_text(
        'import { label } from "pkg";\ndocument.body.dataset.label = label;\n',
        encoding="utf-8",
    )
    (frontend / "public" / "logo.txt").write_text("frontend-logo\n", encoding="utf-8")
    (tmp_path / "public").mkdir()
    (tmp_path / "public" / "root-only.txt").write_text("ignored\n", encoding="utf-8")
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\nentry = "src/main.ts"\noutdir = "dist"\nprecompress = false\n',
        encoding="utf-8",
    )

    output = export_static_spa(tmp_path, BuildConfig.load(tmp_path))

    assert output == (tmp_path / "dist").resolve()
    assert not (frontend / "dist").exists()
    assert (output / "logo.txt").read_text(encoding="utf-8") == "frontend-logo\n"
    assert not (output / "root-only.txt").exists()
    entry_bundle = next(path for path in output.glob("main-*.js") if path.suffix == ".js")
    assert "from-frontend-node-modules" in entry_bundle.read_text(encoding="utf-8")


def _node_package(directory: Path, name: str, label: str) -> None:
    directory.mkdir(parents=True)
    (directory / "package.json").write_text(
        f'{{"name":"{name}","type":"module","main":"index.js"}}\n', encoding="utf-8"
    )
    (directory / "index.js").write_text(f'export const label = "{label}";\n', encoding="utf-8")


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_cli_polyglot_src_js_layout_resolves_frontend_packages_for_project_root_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sources outside frontend_root resolve frontend_root/node_modules packages ahead of same-named caller packages."""
    frontend = tmp_path / "src" / "js"
    (frontend / "src").mkdir(parents=True)
    (frontend / "public").mkdir()
    (frontend / "public" / "logo.txt").write_text("polyglot-logo\n", encoding="utf-8")
    _node_package(frontend / "node_modules" / "pkg", "pkg", "from-src-js-node-modules")
    generated = tmp_path / ".vertebra" / "generated"
    generated.mkdir(parents=True)
    (generated / "schemas.ts").write_text('export { label as schemaLabel } from "pkg";\n', encoding="utf-8")
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "calc.worker.ts").write_text('import { label } from "pkg";\nself.postMessage(label);\n', encoding="utf-8")
    (shared / "sw.ts").write_text(
        'import { label } from "pkg";\nself.addEventListener("install", () => console.log(label));\n',
        encoding="utf-8",
    )
    main = 'import { schemaLabel } from "../../../.vertebra/generated/schemas.ts";\n'
    main += "document.body.dataset.schema = schemaLabel;\n"
    extra = tmp_path / "extra_modules"
    _node_package(extra / "pkg", "pkg", "shadowed-caller-pkg")
    _node_package(extra / "extra-pkg", "extra-pkg", "from-caller-node-path")
    monkeypatch.setenv("NODE_PATH", str(extra))
    main += 'import { label as extraLabel } from "extra-pkg";\ndocument.body.dataset.extra = extraLabel;\n'
    (frontend / "src" / "main.ts").write_text(main, encoding="utf-8")
    (tmp_path / "pyproject.toml").write_text(
        """\
[tool.vertebra]
frontend_root = "src/js"
entry = "src/main.ts"
outdir = "src/py/app/static/dist"
precompress = false

[[tool.vertebra.entries]]
src = "shared/calc.worker.ts"
target = "worker"
output = "calc.worker.js"

[[tool.vertebra.entries]]
src = "shared/sw.ts"
target = "service-worker"
output = "sw.js"
""",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    node_path_before = os.environ.get("NODE_PATH")

    result = CliRunner().invoke(build_cmd, ["--target", "static"])

    assert result.exit_code == 0, result.output
    output = tmp_path / "src" / "py" / "app" / "static" / "dist"
    entry_bundle = next(output.glob("main-*.js")).read_text(encoding="utf-8")
    assert "from-src-js-node-modules" in entry_bundle
    assert "shadowed-caller-pkg" not in entry_bundle
    assert "from-caller-node-path" in entry_bundle
    assert "from-src-js-node-modules" in (output / "calc.worker.js").read_text(encoding="utf-8")
    assert "from-src-js-node-modules" in (output / "sw.js").read_text(encoding="utf-8")
    assert (output / "logo.txt").read_text(encoding="utf-8") == "polyglot-logo\n"
    assert os.environ.get("NODE_PATH") == node_path_before


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
@pytest.mark.parametrize(
    ("title", "root_id", "expected_title", "expected_root"),
    [
        ("Vertebra", "app", "<title>Vertebra</title>", '<div id="app"></div>'),
        (
            'Portal <script>&"Docs"',
            "root",
            '<title>Portal &lt;script&gt;&amp;"Docs"</title>',
            '<div id="root"></div>',
        ),
    ],
)
def test_static_export_default_shell_escapes_title_and_renders_root_id(
    tmp_path: Path,
    title: str,
    root_id: str,
    expected_title: str,
    expected_root: str,
) -> None:
    """Default HTML shell escapes HTML metacharacters in title and renders the configured root_id."""
    _project(tmp_path)
    config = BuildConfig(entry="src/main.ts", title=title, root_id=root_id, precompress=False)

    output = export_static_spa(tmp_path, config)
    index = (output / "index.html").read_text(encoding="utf-8")

    assert expected_title in index
    assert expected_root in index
    assert "<script>&" not in index
    if title == "Vertebra" and root_id == "app":
        assert index.startswith('<!doctype html>\n<html lang="en">\n  <head>\n')
        assert index.endswith('  </head>\n  <body>\n    <div id="app"></div>\n  </body>\n</html>\n')


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
@pytest.mark.parametrize("head_close", ["</head>", "</HEAD>", "</Head >"])
@pytest.mark.parametrize("development", [False, True])
def test_static_export_custom_html_template_injects_scripts_before_closing_head(
    tmp_path: Path,
    head_close: str,
    development: bool,
) -> None:
    """Custom html_template preserves markup verbatim and injects config, SRI tags, and optional HMR before </head>."""
    frontend = tmp_path / "frontend"
    (frontend / "src").mkdir(parents=True)
    (frontend / "src" / "main.ts").write_text('document.body.dataset.custom = "ok";\n', encoding="utf-8")
    template_content = (
        "<!doctype html>\n"
        '<html lang="en">\n'
        "  <head>\n"
        '    <meta charset="utf-8">\n'
        '    <meta name="theme-color" content="#102030">\n'
        '    <link rel="preconnect" href="https://fonts.example.test">\n'
        "    <title>Custom Portal</title>\n"
        f"  {head_close}\n"
        '  <body class="dark-theme" data-shell="custom">\n'
        '    <main id="mount-point">Loading</main>\n'
        "  </body>\n"
        "</html>\n"
    )
    (frontend / "shell.html").write_text(template_content, encoding="utf-8")
    config = BuildConfig(
        frontend_root="frontend",
        entry="src/main.ts",
        html_template="shell.html",
        precompress=False,
    )

    output = export_static_spa(tmp_path, config, development=development)
    index = (output / "index.html").read_text(encoding="utf-8")

    assert "<title>Custom Portal</title>" in index
    assert '<meta name="theme-color" content="#102030">' in index
    assert '<link rel="preconnect" href="https://fonts.example.test">' in index
    assert '<body class="dark-theme" data-shell="custom">' in index
    assert '<main id="mount-point">Loading</main>' in index
    assert '<div id="app"></div>' not in index

    config_pos = index.index('<script src="./vertebra-config.js"></script>')
    entry_match = re.search(
        r'<script type="module" src="\./main-[a-z0-9]{8}\.js" integrity="sha384-[^"]+" crossorigin="anonymous"></script>',
        index,
    )
    assert entry_match is not None
    head_close_pos = index.index(head_close)
    assert config_pos < entry_match.start() < head_close_pos

    if development:
        hmr_pos = index.index('<script type="module" src="./vertebra-hmr.js"></script>')
        assert entry_match.end() <= hmr_pos < head_close_pos
    else:
        assert "vertebra-hmr.js" not in index


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_rejects_invalid_html_template_without_clobbering_previous_output(tmp_path: Path) -> None:
    """Missing </head>, missing template file, and symlinked template raise ValueError before publishing."""
    _project(tmp_path)
    base_config = BuildConfig(entry="src/main.ts", precompress=False)
    output = export_static_spa(tmp_path, base_config)
    previous_index = (output / "index.html").read_bytes()

    (tmp_path / "no-head.html").write_text(
        "<!doctype html><html><body><div id='app'></div></body></html>\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="closing </head> tag"):
        export_static_spa(tmp_path, BuildConfig(entry="src/main.ts", html_template="no-head.html", precompress=False))
    assert (output / "index.html").read_bytes() == previous_index

    with pytest.raises(ValueError, match="does not exist"):
        export_static_spa(tmp_path, BuildConfig(entry="src/main.ts", html_template="missing.html", precompress=False))
    assert (output / "index.html").read_bytes() == previous_index

    external_template = tmp_path / "real.html"
    external_template.write_text("<html><head></head><body></body></html>\n", encoding="utf-8")
    (tmp_path / "link.html").symlink_to(external_template)
    with pytest.raises(ValueError, match="symbolic link"):
        export_static_spa(tmp_path, BuildConfig(entry="src/main.ts", html_template="link.html", precompress=False))
    assert (output / "index.html").read_bytes() == previous_index


_ENTRY_TAG_RE = re.compile(
    r'<script type="module" src="\./main-[a-z0-9]{8}\.js" integrity="sha384-[^"]+" crossorigin="anonymous"></script>'
)


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
@pytest.mark.parametrize(
    ("template", "markup", "removed"),
    [
        ("index.html", '<script type="module" src="/src/main.ts"></script>', True),
        ("index.html", '<script type="module" src="./src/main.ts"></script>', True),
        ("index.html", '<script type="module" src="src/main.ts"></script>', True),
        ("index.html", '<script type="module" src="/src/main.ts" data-src="x"></script>', True),
        ("index.html", "<script type='module' src='/src/main.ts'></script>", True),
        ("index.html", '<script type="module" SRC="/src/main.ts"></script>', True),
        ("index.html", '<script type="module" srcset="/src/main.ts"></script>', False),
        ("index.html", '<script type="module" x-src="/src/main.ts"></script>', False),
        ("web/index.html", '<script type="module" src="src/main.ts"></script>', False),
        ("web/index.html", '<script type="module" src="../src/main.ts"></script>', True),
        ("web/index.html", '<script type="module" src="/src/main.ts"></script>', True),
    ],
)
def test_static_export_template_entry_script_matching(
    tmp_path: Path, template: str, markup: str, removed: bool
) -> None:
    """Only a whitespace-separated, quoted src naming the entry source removes its script; other scripts stay verbatim."""
    frontend = tmp_path / "frontend"
    (frontend / "src").mkdir(parents=True)
    (frontend / "src" / "main.ts").write_text('document.body.dataset.entry = "ok";\n', encoding="utf-8")
    analytics = '<script src="/analytics.js">init()</script>'
    kept = (
        '<script src="https://cdn.example.test/x.js"></script>',
        '<!-- <script type="module" src="/src/main.ts"></script> -->',
        '<script type="module" src="/src/other.ts"></script>',
        '<script src="/src/main%00.ts"></script>',
    )
    template_path = frontend / template
    template_path.parent.mkdir(parents=True, exist_ok=True)
    template_path.write_text(
        '<!doctype html>\n<html>\n<head>\n<title>T</title>\n</head>\n<body>\n<div id="app"></div>\n'
        f"{analytics}{markup}\n" + "".join(f"{tag}\n" for tag in kept) + "</body>\n</html>\n",
        encoding="utf-8",
    )
    config = BuildConfig(frontend_root="frontend", entry="src/main.ts", html_template=template, precompress=False)

    output = export_static_spa(tmp_path, config)
    index = (output / "index.html").read_text(encoding="utf-8")

    assert (f"{analytics}\n" if removed else f"{analytics}{markup}\n") in index
    for tag in kept:
        assert tag in index
    entry_tags = _ENTRY_TAG_RE.findall(index)
    assert len(entry_tags) == 1
    assert index.index(entry_tags[0]) < index.index("</head>")


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_template_inside_public_dir_is_not_copied(tmp_path: Path) -> None:
    """A template stored in public/ is used as the shell and skipped by the public copy."""
    frontend = tmp_path / "frontend"
    (frontend / "src").mkdir(parents=True)
    (frontend / "public").mkdir()
    (frontend / "src" / "main.ts").write_text('document.body.dataset.cra = "ok";\n', encoding="utf-8")
    (frontend / "public" / "index.html").write_text(
        '<!doctype html>\n<html>\n<head>\n<title>CRA</title>\n</head>\n<body>\n<div id="root"></div>\n</body>\n</html>\n',
        encoding="utf-8",
    )
    (frontend / "public" / "favicon.ico").write_bytes(b"\x00\x00\x01\x00")
    (frontend / "public" / "manifest.webmanifest").write_text('{"name":"CRA"}\n', encoding="utf-8")
    config = BuildConfig(
        frontend_root="frontend",
        entry="src/main.ts",
        html_template="public/index.html",
        root_id="root",
        precompress=False,
    )

    export_static_spa(tmp_path, config)
    output = export_static_spa(tmp_path, config)

    index_bytes = (output / "index.html").read_bytes()
    index = index_bytes.decode("utf-8")
    assert '<div id="root"></div>' in index
    assert '<script src="./vertebra-config.js"></script>' in index
    assert (output / "favicon.ico").read_bytes() == b"\x00\x00\x01\x00"
    assert (output / "manifest.webmanifest").read_text(encoding="utf-8") == '{"name":"CRA"}\n'
    owned = decode_json((output / _OWNERSHIP_FILE).read_bytes())["paths"]
    assert owned.count("index.html") == 1

    (frontend / "public" / "manifest.json").write_text("{}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="collides with a generated output: manifest.json"):
        export_static_spa(tmp_path, config)
    assert (output / "index.html").read_bytes() == index_bytes


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_template_head_lookup_ignores_comments(tmp_path: Path) -> None:
    """The </head> injection point skips commented markup, and a template with only a commented </head> is rejected."""
    _project(tmp_path)
    (tmp_path / "commented.html").write_text(
        "<html>\n<head>\n<!-- </head> -->\n<title>Commented</title>\n</head>\n<body></body>\n</html>\n",
        encoding="utf-8",
    )
    output = export_static_spa(
        tmp_path, BuildConfig(entry="src/main.ts", html_template="commented.html", precompress=False)
    )
    index_bytes = (output / "index.html").read_bytes()
    index = index_bytes.decode("utf-8")
    config_pos = index.index('<script src="./vertebra-config.js"></script>')
    assert index.index("<!-- </head> -->") < config_pos < index.index("</head>\n<body>")

    (tmp_path / "only-commented.html").write_text(
        "<html>\n<head>\n<!-- </head> -->\n<body></body>\n</html>\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="closing </head> tag"):
        export_static_spa(
            tmp_path, BuildConfig(entry="src/main.ts", html_template="only-commented.html", precompress=False)
        )
    assert (output / "index.html").read_bytes() == index_bytes


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_template_head_lookup_ignores_comment_markers_in_script_bodies(tmp_path: Path) -> None:
    """A comment opener inside an inline script body does not hide the real </head>."""
    _project(tmp_path)
    (tmp_path / "inline.html").write_text(
        '<html><head><script>const m="<!--";</script></head><body><!-- note --><div id="app"></div></body></html>\n',
        encoding="utf-8",
    )

    output = export_static_spa(
        tmp_path, BuildConfig(entry="src/main.ts", html_template="inline.html", precompress=False)
    )

    index = (output / "index.html").read_text(encoding="utf-8")
    assert index.index('const m="<!--";</script>') < index.index("./vertebra-config.js") < index.index("</head>")


@pytest.mark.parametrize(
    ("outdir", "html_template"),
    [
        ("frontend", None),
        ("frontend/node_modules", None),
        ("frontend/node_modules/cache", None),
        ("frontend/templates", "templates/index.html"),
    ],
)
def test_static_export_rejects_outdir_colliding_with_frontend_root_or_protected_paths(
    tmp_path: Path,
    outdir: str,
    html_template: str | None,
) -> None:
    """Output directories colliding with frontend_root, frontend_root/node_modules, or html_template raise ValueError."""
    frontend = tmp_path / "frontend"
    (frontend / "src").mkdir(parents=True)
    (frontend / "src" / "main.ts").write_text('console.log("hi");\n', encoding="utf-8")
    if html_template is not None:
        tpl_path = frontend / html_template
        tpl_path.parent.mkdir(parents=True, exist_ok=True)
        tpl_path.write_text("<html><head></head><body></body></html>\n", encoding="utf-8")

    config = BuildConfig(
        frontend_root="frontend",
        entry="src/main.ts",
        outdir=outdir,
        html_template=html_template,
        precompress=False,
    )
    with pytest.raises(ValueError, match="dedicated to the build"):
        export_static_spa(tmp_path, config)


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_bundles_dedicated_worker_with_wasm_sdk_url_rewrite_sri_and_precompress(
    tmp_path: Path,
) -> None:
    """Dedicated worker bundles as ESM with WASM, @vertebra/client, rewritten browser URL, SRI, and precompression."""
    pytest.importorskip("vertebra.build._native")
    _project(
        tmp_path,
        """\
entry = "src/main.ts"

[[tool.vertebra.entries]]
src = "src/calc.worker.ts"
target = "worker"
""",
    )
    src = tmp_path / "src"
    wasm_bytes = b"\x00asm\x01\x00\x00\x00" + (b"\x00\x01\x02\x03vertebra-wasm-section" * 96)
    (src / "fixture.wasm").write_bytes(wasm_bytes)
    (src / "calc.worker.ts").write_text(
        'import { HttpClient } from "@vertebra/client";\n'
        'import wasmUrl from "./fixture.wasm";\n'
        'const banner = "' + "worker-compute-payload " * 120 + '";\n'
        "self.onmessage = () => {\n"
        '  const client = new HttpClient({ baseURL: "https://api.example.test" });\n'
        "  self.postMessage({ banner, wasmUrl, hasClient: client instanceof HttpClient });\n"
        "};\n",
        encoding="utf-8",
    )
    (src / "main.ts").write_text(
        'const worker = new Worker(new URL("./calc.worker.ts", import.meta.url), { type: "module" });\n'
        "globalThis.__VERTEBRA_WORKER__ = worker;\n",
        encoding="utf-8",
    )

    output = export_static_spa(tmp_path, BuildConfig.load(tmp_path), development=False)

    worker_files = [path for path in output.glob("calc.worker-*.js") if path.suffix == ".js"]
    assert len(worker_files) == 1
    worker_file = worker_files[0]
    worker_rel = worker_file.relative_to(output).as_posix()
    assert re.fullmatch(r"calc\.worker-[0-9a-f]{8}\.js", worker_rel)
    assert is_fingerprinted_asset(worker_rel)

    worker_code = worker_file.read_text(encoding="utf-8")
    assert "@vertebra/client" not in worker_code
    assert "/__vertebra/hmr" not in worker_code

    wasm_files = [path for path in output.glob("fixture-*.wasm") if path.suffix == ".wasm"]
    assert len(wasm_files) == 1
    wasm_file = wasm_files[0]
    wasm_rel = wasm_file.relative_to(output).as_posix()
    assert wasm_file.read_bytes() == wasm_bytes
    assert f"./{wasm_rel}" in worker_code

    main_file = next(path for path in output.glob("main-*.js") if path.suffix == ".js")
    main_code = main_file.read_text(encoding="utf-8")
    assert "./calc.worker.ts" not in main_code
    assert (
        f'new URL("./{worker_rel}",import.meta.url)' in main_code
        or f'new URL("./{worker_rel}", import.meta.url)' in main_code
    )

    index_html = (output / "index.html").read_text(encoding="utf-8")
    assert worker_rel not in index_html

    manifest = decode_json((output / "manifest.json").read_bytes())
    assert worker_rel in manifest
    worker_manifest = manifest[worker_rel]
    expected_sri = "sha384-" + base64.b64encode(hashlib.sha384(worker_file.read_bytes()).digest()).decode("ascii")
    assert worker_manifest["file"] == worker_rel
    assert worker_manifest["src"] == "src/calc.worker.ts"
    assert worker_manifest["isEntry"] is False
    assert worker_manifest["assets"] == [wasm_rel]
    assert worker_manifest["integrity"] == expected_sri

    owned = decode_json((output / _OWNERSHIP_FILE).read_bytes())["paths"]
    assert worker_rel in owned
    assert wasm_rel in owned
    for suffix in _SIBLINGS:
        assert (output / f"{worker_rel}{suffix}").is_file()
        assert f"{worker_rel}{suffix}" in owned
        assert (output / f"{wasm_rel}{suffix}").is_file()
        assert f"{wasm_rel}{suffix}" in owned


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_worker_explicit_output_aligns_with_cross_origin_isolation_and_skips_hmr(
    tmp_path: Path,
) -> None:
    """Explicit worker output emits unhashed path aligned with CrossOriginIsolationPolicy and never injects HMR."""
    _project(
        tmp_path,
        """\
entry = "src/main.ts"
asset_base_url = "/lab/"
precompress = false

[[tool.vertebra.entries]]
src = "src/calc.worker.ts"
target = "worker"
output = "worker.js"
""",
    )
    src = tmp_path / "src"
    (src / "calc.worker.ts").write_text(
        "self.onmessage = (event) => self.postMessage({ ok: true, value: event.data });\n",
        encoding="utf-8",
    )
    (src / "main.ts").write_text(
        'const worker = new Worker(new URL("./calc.worker", import.meta.url), { type: "module" });\n'
        "globalThis.__VERTEBRA_WORKER__ = worker;\n",
        encoding="utf-8",
    )

    policy = CrossOriginIsolationPolicy(
        mode="require-corp",
        frontend_prefix="/lab",
        worker_paths=("/lab/worker.js",),
    )
    config = BuildConfig.load(tmp_path)

    dev_out = export_static_spa(tmp_path, config, development=True)
    worker_file = dev_out / "worker.js"
    assert worker_file.is_file()
    worker_code = worker_file.read_text(encoding="utf-8")
    assert "/__vertebra/hmr" not in worker_code
    assert "vertebra-hmr.js" not in worker_code

    dev_index = (dev_out / "index.html").read_text(encoding="utf-8")
    assert "worker.js" not in dev_index
    assert "vertebra-hmr.js" in dev_index

    main_file = next(path for path in dev_out.glob("main-*.js") if path.suffix == ".js")
    main_code = main_file.read_text(encoding="utf-8")
    assert 'new URL("/lab/worker.js", import.meta.url)' in main_code
    assert "/lab/worker.js" in policy.worker_paths

    manifest = decode_json((dev_out / "manifest.json").read_bytes())
    assert manifest["worker.js"]["file"] == "worker.js"
    assert manifest["worker.js"]["isEntry"] is False


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
@pytest.mark.parametrize(
    ("output_opt", "hash_opt", "expected_pattern", "expected_fingerprinted", "expected_wasm_prefix"),
    [
        ("workers/calc.js", True, r"workers/calc-[0-9a-f]{8}\.js", True, "../fixture-"),
        (None, False, r"calc\.worker\.js", False, "./fixture-"),
    ],
)
def test_static_export_worker_hashing_and_nested_relative_wasm_public_path(
    tmp_path: Path,
    output_opt: str | None,
    hash_opt: bool,
    expected_pattern: str,
    expected_fingerprinted: bool,
    expected_wasm_prefix: str,
) -> None:
    """Explicit hash flags control fingerprinting and nested workers use relative ../ publicPath for root WASM."""
    _project(tmp_path, 'entry = "src/main.ts"\nprecompress = false')
    src = tmp_path / "src"
    (src / "fixture.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00")
    (src / "calc.worker.ts").write_text(
        'import wasmUrl from "./fixture.wasm";\nself.onmessage = () => self.postMessage(wasmUrl);\n',
        encoding="utf-8",
    )
    (src / "main.ts").write_text(
        'globalThis.__W__ = new Worker(new URL("./calc.worker.ts", import.meta.url), { type: "module" });\n',
        encoding="utf-8",
    )
    config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(BuildEntryConfig(src="src/calc.worker.ts", target="worker", output=output_opt, hash=hash_opt),),
    )

    output = export_static_spa(tmp_path, config)
    manifest = decode_json((output / "manifest.json").read_bytes())
    worker_keys = [key for key, item in manifest.items() if item.get("src") == "src/calc.worker.ts"]
    assert len(worker_keys) == 1
    worker_rel = worker_keys[0]
    assert re.fullmatch(expected_pattern, worker_rel)
    assert is_fingerprinted_asset(worker_rel) is expected_fingerprinted

    worker_code = (output / worker_rel).read_text(encoding="utf-8")
    assert expected_wasm_prefix in worker_code
    wasm_rel = manifest[worker_rel]["assets"][0]
    assert (output / wasm_rel).is_file()


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
@pytest.mark.parametrize("reserved", ["index.html", "manifest.json", "vertebra-config.js", "vertebra-hmr.js"])
def test_static_export_rejects_worker_colliding_with_reserved_files(tmp_path: Path, reserved: str) -> None:
    """Worker output targeting a reserved build artifact raises ValueError."""
    _project(tmp_path)
    (tmp_path / "src" / "calc.worker.ts").write_text("self.onmessage = () => {};\n", encoding="utf-8")
    config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(BuildEntryConfig(src="src/calc.worker.ts", target="worker", output=reserved),),
    )

    with pytest.raises(ValueError, match=f"collides with a reserved build file: {re.escape(reserved)}"):
        export_static_spa(tmp_path, config)


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_rejects_worker_collisions_and_deduplicates_identical_wasm(tmp_path: Path) -> None:
    """Worker collisions with browser outputs, mismatched WASM, or public files raise ValueError; identical WASM deduplicates."""
    _project(tmp_path, 'entry = "src/main.ts"\nprecompress = false')
    src = tmp_path / "src"
    wasm_bytes = b"\x00asm\x01\x00\x00\x00shared-bytes"
    (src / "fixture.wasm").write_bytes(wasm_bytes)
    (src / "main.ts").write_text(
        'import wasmUrl from "./fixture.wasm";\n'
        "globalThis.__MAIN_WASM__ = wasmUrl;\n"
        'globalThis.__W__ = new Worker(new URL("./calc.worker.ts", import.meta.url), { type: "module" });\n',
        encoding="utf-8",
    )
    (src / "calc.worker.ts").write_text(
        'import wasmUrl from "./fixture.wasm";\nself.onmessage = () => self.postMessage(wasmUrl);\n',
        encoding="utf-8",
    )

    shared_config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(BuildEntryConfig(src="src/calc.worker.ts", target="worker", output="worker.js"),),
    )
    shared_out = export_static_spa(tmp_path, shared_config)
    wasm_files = list(shared_out.glob("fixture-*.wasm"))
    assert len(wasm_files) == 1
    assert wasm_files[0].read_bytes() == wasm_bytes
    manifest = decode_json((shared_out / "manifest.json").read_bytes())
    main_key = next(key for key, item in manifest.items() if item["isEntry"])
    assert manifest[main_key]["assets"] == [wasm_files[0].name]
    assert manifest["worker.js"]["assets"] == [wasm_files[0].name]

    (tmp_path / "public").mkdir()
    (tmp_path / "public" / "worker.js").write_text("console.log('public collision');\n", encoding="utf-8")
    with pytest.raises(ValueError, match="collides with a generated output: worker.js"):
        export_static_spa(tmp_path, shared_config)
    (tmp_path / "public" / "worker.js").unlink()

    (src / "static_main.ts").write_text('document.body.dataset.ready = "static";\n', encoding="utf-8")
    browser_only = export_static_spa(tmp_path, BuildConfig(entry="src/static_main.ts", precompress=False))
    main_bundle_name = next(path.name for path in browser_only.glob("static_main-*.js") if path.suffix == ".js")
    browser_collision = BuildConfig(
        entry="src/static_main.ts",
        precompress=False,
        entry_configs=(BuildEntryConfig(src="src/calc.worker.ts", target="worker", output=main_bundle_name),),
    )
    with pytest.raises(ValueError, match=f"collides with another generated output: {re.escape(main_bundle_name)}"):
        export_static_spa(tmp_path, browser_collision)

    missing_worker = BuildConfig(
        entry="src/static_main.ts",
        precompress=False,
        entry_configs=(BuildEntryConfig(src="src/missing.worker.ts", target="worker"),),
    )
    with pytest.raises(ValueError, match="worker entry must be an existing JS or TS module"):
        export_static_spa(tmp_path, missing_worker)

    stage = tmp_path / "stage-collision"
    worker_stage = tmp_path / "worker-stage"
    stage.mkdir()
    worker_stage.mkdir()
    (worker_stage / "calc.worker.js").write_text("export {};\n", encoding="utf-8")
    (worker_stage / "fixture-deadbeef.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00worker-v2")
    (stage / "fixture-deadbeef.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00browser-v1")
    compiled = _CompiledWorker(
        cfg=BuildEntryConfig(src="src/calc.worker.ts", target="worker", output="worker.js"),
        rel_path="worker.js",
        worker_stage=worker_stage,
        entry_file="calc.worker.js",
        asset_files=("fixture-deadbeef.wasm",),
    )
    with pytest.raises(ValueError, match="collides with another generated output: fixture-deadbeef.wasm"):
        _stage_worker(compiled, stage)


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_warns_only_for_unreferenced_hashed_workers(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Hashed workers never referenced by new URL(..., import.meta.url) log a warning; referenced or unhashed ones do not."""
    _project(tmp_path, 'entry = "src/main.ts"\nprecompress = false')
    src = tmp_path / "src"
    (src / "used.worker.ts").write_text("self.onmessage = () => self.postMessage('used');\n", encoding="utf-8")
    (src / "orphan.worker.ts").write_text("self.onmessage = () => self.postMessage('orphan');\n", encoding="utf-8")
    (src / "stable.worker.ts").write_text("self.onmessage = () => self.postMessage('stable');\n", encoding="utf-8")
    (src / "main.ts").write_text(
        'globalThis.__W__ = new Worker(new URL("./used.worker.ts", import.meta.url), { type: "module" });\n',
        encoding="utf-8",
    )

    config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(
            BuildEntryConfig(src="src/used.worker.ts", target="worker"),
            BuildEntryConfig(src="src/orphan.worker.ts", target="worker"),
            BuildEntryConfig(src="src/stable.worker.ts", target="worker", output="stable.worker.js"),
        ),
    )

    with caplog.at_level(logging.WARNING, logger="vertebra.build.spa"):
        export_static_spa(tmp_path, config)

    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "src/orphan.worker.ts" in warnings[0]
    assert "new URL(..., import.meta.url)" in warnings[0]


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
@pytest.mark.parametrize(
    ("worker_source", "specifier"),
    [
        ("calc.worker.ts", "./calc.worker.js"),
        ("calc.worker.tsx", "./calc.worker.js"),
        ("calc.worker.mts", "./calc.worker.mjs"),
        ("calc.worker.tsx", "./calc.worker.jsx"),
    ],
)
def test_static_export_maps_js_worker_specifier_to_typescript_entry(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    worker_source: str,
    specifier: str,
) -> None:
    """A JavaScript worker specifier for a configured TypeScript worker entry is rewritten to the emitted worker URL."""
    _project(tmp_path, 'entry = "src/main.ts"\nprecompress = false')
    src = tmp_path / "src"
    (src / worker_source).write_text("self.onmessage = () => self.postMessage('calc');\n", encoding="utf-8")
    (src / "main.ts").write_text(
        f'globalThis.__W__ = new Worker(new URL("{specifier}", import.meta.url), {{ type: "module" }});\n',
        encoding="utf-8",
    )
    config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(BuildEntryConfig(src=f"src/{worker_source}", target="worker"),),
    )

    with caplog.at_level(logging.WARNING, logger="vertebra.build.spa"):
        output = export_static_spa(tmp_path, config)

    main_code = next(output.glob("main-*.js")).read_text(encoding="utf-8")
    rewritten = re.search(r'new URL\("\./(calc\.worker-[0-9a-f]{8}\.js)",\s*import\.meta\.url\)', main_code)
    assert rewritten is not None
    assert (output / rewritten[1]).is_file()
    assert not any("was not referenced" in record.getMessage() for record in caplog.records)


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_worker_specifier_prefers_exact_source_over_typescript_swap(tmp_path: Path) -> None:
    """When both w.js and w.ts are configured workers, ./w.js maps to the exact w.js entry."""
    _project(tmp_path, 'entry = "src/main.ts"\nprecompress = false')
    src = tmp_path / "src"
    (src / "w.js").write_text("self.postMessage('exact');\n", encoding="utf-8")
    (src / "w.ts").write_text("self.postMessage('swapped');\n", encoding="utf-8")
    (src / "main.ts").write_text(
        'globalThis.__W__ = new Worker(new URL("./w.js", import.meta.url), { type: "module" });\n',
        encoding="utf-8",
    )
    config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(
            BuildEntryConfig(src="src/w.js", target="worker", output="exact.js"),
            BuildEntryConfig(src="src/w.ts", target="worker", output="swapped.js"),
        ),
    )

    output = export_static_spa(tmp_path, config)

    main_code = next(output.glob("main-*.js")).read_text(encoding="utf-8")
    assert re.search(r'new URL\("\./exact\.js",\s*import\.meta\.url\)', main_code)
    assert "swapped.js" not in main_code


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_manifest_tags_worker_targets_for_isolation_policy(tmp_path: Path) -> None:
    """manifest.json tags worker and service-worker targets so worker_paths feeds the isolation policy."""
    _project(
        tmp_path,
        """\
entry = "src/main.ts"
asset_base_url = "/lab/"
precompress = false

[[tool.vertebra.entries]]
src = "src/calc.worker.ts"
target = "worker"

[[tool.vertebra.entries]]
src = "src/sw.ts"
target = "service-worker"
output = "sw.js"
""",
    )
    src = tmp_path / "src"
    (src / "calc.worker.ts").write_text("self.onmessage = () => self.postMessage('calc');\n", encoding="utf-8")
    (src / "sw.ts").write_text('self.addEventListener("install", () => {});\n', encoding="utf-8")
    (src / "main.ts").write_text(
        'globalThis.__W__ = new Worker(new URL("./calc.worker.ts", import.meta.url), { type: "module" });\n',
        encoding="utf-8",
    )

    output = export_static_spa(tmp_path, BuildConfig.load(tmp_path))

    manifest = decode_json((output / "manifest.json").read_bytes())
    worker_rel = next(path.name for path in output.glob("calc.worker-*.js"))
    main_rel = next(key for key, entry in manifest.items() if entry["isEntry"])
    assert manifest[worker_rel]["target"] == "worker"
    assert manifest["sw.js"]["target"] == "service-worker"
    assert manifest[main_rel]["target"] is None
    paths = AssetManifest.from_file(output / "manifest.json").worker_paths("/lab/")
    assert paths == (f"/lab/{worker_rel}",)
    policy = CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/lab", worker_paths=paths)
    assert policy.worker_paths == paths


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_export_batches_browser_workers_and_service_worker_into_single_bun_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Browser entry + 2 workers + 1 service worker execute in a single Bun subprocess call."""
    _project(tmp_path, 'entry = "src/main.ts"\nprecompress = false')
    src = tmp_path / "src"
    (src / "alpha.worker.ts").write_text("self.onmessage = () => self.postMessage('alpha');\n", encoding="utf-8")
    (src / "beta.worker.ts").write_text("self.onmessage = () => self.postMessage('beta');\n", encoding="utf-8")
    (src / "sw.ts").write_text('self.addEventListener("install", () => {});\n', encoding="utf-8")
    (src / "main.ts").write_text(
        'globalThis.__A__ = new Worker(new URL("./alpha.worker.ts", import.meta.url), { type: "module" });\n'
        'globalThis.__B__ = new Worker(new URL("./beta.worker.ts", import.meta.url), { type: "module" });\n',
        encoding="utf-8",
    )
    config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(
            BuildEntryConfig(src="src/alpha.worker.ts", target="worker"),
            BuildEntryConfig(src="src/beta.worker.ts", target="worker", output="workers/beta.js"),
            BuildEntryConfig(src="src/sw.ts", target="service-worker", output="sw.js"),
        ),
    )

    bun_calls = 0
    orig_run = subprocess.run

    def _counting_run(*args: Any, **kwargs: Any) -> Any:
        nonlocal bun_calls
        cmd = args[0] if args else kwargs.get("args")
        if isinstance(cmd, list) and cmd and Path(str(cmd[0])).name.startswith("bun"):
            bun_calls += 1
        return orig_run(*args, **kwargs)

    monkeypatch.setattr("vertebra.build.spa.subprocess.run", _counting_run)

    output = export_static_spa(tmp_path, config)
    assert bun_calls == 1

    manifest = decode_json((output / "manifest.json").read_bytes())
    alpha_rel = next(path.name for path in output.glob("alpha.worker-*.js"))
    assert manifest[alpha_rel]["target"] == "worker"
    assert manifest["workers/beta.js"]["target"] == "worker"
    assert manifest["sw.js"]["target"] == "service-worker"
    main_code = next(output.glob("main-*.js")).read_text(encoding="utf-8")
    assert alpha_rel in main_code
    assert "workers/beta.js" in main_code

    (src / "dup.worker.ts").write_text("self.onmessage = () => self.postMessage('alpha');\n", encoding="utf-8")
    colliding_config = BuildConfig(
        entry="src/main.ts",
        precompress=False,
        entry_configs=(
            BuildEntryConfig(src="src/alpha.worker.ts", target="worker", output="same.js", hash=True),
            BuildEntryConfig(src="src/dup.worker.ts", target="worker", output="same.js", hash=True),
        ),
    )
    with pytest.raises(ValueError, match="Duplicate build entry output path"):
        export_static_spa(tmp_path, colliding_config)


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
    """Validate accepted asset base and API base URL forms."""
    assert spa_mod._asset_base(".") == "./"
    assert spa_mod._asset_base("./") == "./"
    assert spa_mod._asset_base("/") == "/"
    assert spa_mod._asset_base("/static/v1") == "/static/v1/"
    assert spa_mod._asset_base("/app%20name/assets/") == "/app%20name/assets/"

    assert spa_mod._api_base("") == ""
    assert spa_mod._api_base("/api/v1") == "/api/v1"
    assert spa_mod._api_base("https://api.example.com/v1") == "https://api.example.com/v1"
    assert spa_mod._api_base("http://127.0.0.1:8000") == "http://127.0.0.1:8000"


@pytest.mark.parametrize(
    "bad_asset",
    [123, "static/", "/a?b", "/a#b", "/a\\b", "/a/../b", "/a/./b", "/a//b", "/a/\x01b", "/a/%2fb"],
)
def test_spa_asset_base_rejects_invalid(bad_asset: Any) -> None:
    """Reject malformed or unsafe SPA asset base URLs."""
    with pytest.raises(ValueError, match="Asset base URL"):
        spa_mod._asset_base(bad_asset)


@pytest.mark.parametrize(
    "bad_api",
    [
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
    ],
)
def test_spa_api_base_rejects_invalid(bad_api: Any) -> None:
    """Reject malformed or unsafe SPA API base URLs."""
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

    assert spa_mod._output_directory(project, "dist", [entry_a], frontend_root=project) == (project / "dist").resolve()


@pytest.mark.parametrize(
    "bad_out",
    ["symdist", ".", "../outside", "public", ".git", ".vertebra", "node_modules", "src", "notadir"],
)
def test_spa_output_directory_rejects_protected_paths(tmp_path: Path, bad_out: str) -> None:
    """Reject symlinked, escaping, non-directory, and protected SPA output paths."""
    project = tmp_path / "proj"
    src_dir = project / "src"
    src_dir.mkdir(parents=True)
    entry_a = src_dir / "main.ts"
    entry_a.write_text("export {};\n", encoding="utf-8")
    (project / "symdist").symlink_to(src_dir)
    (project / "notadir").write_text("x", encoding="utf-8")

    with pytest.raises(ValueError, match="dedicated to the build"):
        spa_mod._output_directory(project, bad_out, [entry_a], frontend_root=project)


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


@pytest.mark.parametrize("unsafe", ["/abs/a.js", "", "../escape.js", "a\\b.js"])
def test_spa_relative_artifact_rejects_unsafe_paths(unsafe: str) -> None:
    """Reject absolute, empty, escaping, and backslash-separated artifact paths."""
    with pytest.raises(ValueError, match="unsafe output path"):
        spa_mod._relative_artifact(unsafe)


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
                    "workers": [
                        {
                            "entry": ["calc.js"],
                            "paths": ["calc.js", "extra.wasm"],
                            "relPath": "workers/calc-1234abcd.js",
                        }
                    ],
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
            workers_meta.append({"entry": ["worker.js"], "paths": ["worker.js"], "relPath": "worker-1234abcd.js"})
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


@pytest.mark.parametrize(
    ("worker_meta", "exc_type", "match"),
    [
        ({"entry": ["calc.js"], "paths": ["calc.js"]}, RuntimeError, "did not return a hashed output path"),
        (
            {"entry": ["calc.js"], "paths": ["calc.js"], "relPath": ""},
            RuntimeError,
            "did not return a hashed output path",
        ),
        (
            {"entry": ["calc.js"], "paths": ["calc.js"], "relPath": "../calc-1234abcd.js"},
            ValueError,
            "unsafe output path",
        ),
        (
            {"entry": ["calc.js"], "paths": ["calc.js"], "relPath": "other/calc-1234abcd.js"},
            ValueError,
            "escaped its configured directory",
        ),
        (
            {"entry": ["calc.js"], "paths": ["calc.js"], "relPath": "calc-1234abcd.js"},
            ValueError,
            "escaped its configured directory",
        ),
    ],
    ids=["missing", "empty", "parent-traversal", "sibling-dir", "root-dir"],
)
def test_spa_bundle_batch_rejects_missing_or_escaping_worker_rel_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    worker_meta: dict[str, Any],
    exc_type: type[Exception],
    match: str,
) -> None:
    """Hashed worker metadata must provide a relPath inside the configured worker parent directory."""
    scratch = tmp_path / "scratch"
    stage = tmp_path / "stage"
    scratch.mkdir()
    stage.mkdir()
    entry_src = tmp_path / "main.ts"
    entry_src.write_text("export {};", encoding="utf-8")
    worker_src = tmp_path / "w.ts"
    worker_src.write_text("self.onmessage = () => {};", encoding="utf-8")
    worker_cfg = BuildEntryConfig(src="w.ts", target="worker", output="workers/calc.js", hash=True)

    def _fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        req = decode_json(kwargs["input"])
        (Path(req["outdir"]) / "app.js").write_text("console.log('app');", encoding="utf-8")
        (Path(req["workers"][0]["outdir"]) / "calc.js").write_text("console.log('w');", encoding="utf-8")
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=encode_json(
                {
                    "entry": ["app.js"],
                    "paths": ["app.js"],
                    "graph": {"app.js": {"imports": []}},
                    "workers": [worker_meta],
                    "serviceWorkers": [],
                    "rewrittenWorkers": [],
                }
            ),
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_run)
    with pytest.raises(exc_type, match=match):
        spa_mod._bundle_batch(
            "bun",
            tmp_path,
            entry_src,
            stage,
            scratch,
            "./",
            {},
            worker_entries=[(worker_cfg, worker_src)],
            sw_entries=[],
            minify=True,
            env=None,
        )
