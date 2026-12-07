"""Public static SPA build tests using the browser asset graph."""

import errno
import gzip
import hashlib
import os
import re
import shutil
import subprocess
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from click.testing import CliRunner

from vertebra.build._config import BuildConfig
from vertebra.build._import_map import ImportMapGenerator
from vertebra.build.spa import _OWNERSHIP_FILE, _output_ownership, _publish, export_static_spa
from vertebra.cli.js import js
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

    result = CliRunner().invoke(js, ["build", "--target", "static", "--api-base-url", "https://api.example.test/v1"])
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
        result = runner.invoke(js, ["build", "--target", "static", *args])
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
            'globalThis.__VERTEBRA_CONFIG__ = {apiBaseURL:"http://127.0.0.1:4312"};'
            'await import("./vertebra-config.js");'
            "console.log(globalThis.__VERTEBRA_CONFIG__.apiBaseURL);",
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
    build = ["build", "--target", "static"]
    unselected = runner.invoke(js, build)
    assert unselected.exit_code != 0 and "--entry" in unselected.output
    selected = runner.invoke(js, [*build, "--entry", "src/second.ts"])
    assert selected.exit_code == 0, selected.output
    previous = (tmp_path / "dist" / "index.html").read_bytes()
    second.write_text("import './missing-module'\n")
    failed = runner.invoke(js, [*build, "--entry", "src/second.ts"])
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
    args = ["build", "--target", "static"]

    rejected = runner.invoke(js, args)
    assert rejected.exit_code != 0 and "generated static SPA output" in " ".join(rejected.output.split())
    assert user_file.read_bytes() == b"Keep this file"
    assert not (site / "index.html").exists()

    user_file.unlink()
    first = runner.invoke(js, args)
    assert first.exit_code == 0, first.output
    first_entry = next(site.glob("main-*.js"))
    (tmp_path / "src" / "main.ts").write_text('document.body.dataset.ready = "changed";\n')
    rebuilt = runner.invoke(js, args)
    assert rebuilt.exit_code == 0, rebuilt.output
    assert not first_entry.exists()

    user_file.write_bytes(b"Keep this file in an exported tree")
    index = (site / "index.html").read_bytes()
    rejected = runner.invoke(js, args)
    assert rejected.exit_code != 0 and "generated static SPA output" in " ".join(rejected.output.split())
    assert user_file.read_bytes() == b"Keep this file in an exported tree"
    assert (site / "index.html").read_bytes() == index


def test_native_default_build_keeps_bundle_entrypoint_and_validates_static_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _project(tmp_path)
    monkeypatch.chdir(tmp_path)
    runner = CliRunner()
    invalid = runner.invoke(js, ["build", "--api-base-url", "https://example.test"])
    assert invalid.exit_code != 0 and "--target static" in invalid.output
    for asset_base in ("//evil.example/", "/a/../b/", "https://evil.example", "/%2e%2e/"):
        result = runner.invoke(js, ["build", "--target", "static", "--asset-base-url", asset_base])
        assert result.exit_code != 0 and "asset base" in result.output.lower()
    assert not (tmp_path / "dist").exists()
    pytest.importorskip("vertebra._bundler")
    default_build = runner.invoke(js, ["build"])
    assert default_build.exit_code == 0, default_build.output
    assert (tmp_path / "dist" / "main.js").is_file()
    assert not (tmp_path / "dist" / "index.html").exists()


_SIBLINGS = (".br", ".gz", ".zst")
_BIG_MODULE = 'export const banner = "' + "vertebra static asset " * 200 + '";\n'


def _siblings(directory: Path) -> list[Path]:
    return sorted(path for path in directory.rglob("*") if path.suffix in _SIBLINGS)


def test_native_precompress_writes_decodable_siblings(tmp_path: Path) -> None:
    bundler = pytest.importorskip("vertebra._bundler")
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
    pytest.importorskip("vertebra._bundler")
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
    pytest.importorskip("vertebra._bundler")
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
    pytest.importorskip("vertebra._bundler")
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
    result = CliRunner().invoke(js, ["build", "--target", "static", "--api-base-url", "/mock-api"])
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
        thread = threading.Thread(target=server.serve_forever, daemon=True)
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
    pytest.importorskip("vertebra._bundler")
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
