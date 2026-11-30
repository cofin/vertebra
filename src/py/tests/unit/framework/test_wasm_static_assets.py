"""Dev launch and browser artifact graph coverage for WebAssembly assets."""

from __future__ import annotations

import importlib
import pkgutil
import shutil
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra.build._assets import AssetManifest
from vertebra.build._config import BuildConfig
from vertebra.build._vite import DevServerProcess
from vertebra.build.spa import export_static_spa
from vertebra.framework.dev import DevMiddleware, TypeBridge
from vertebra.utils.serializers import decode_json

_WASM = b"\x00asm\x01\x00\x00\x00"


def test_dev_dispatch_receives_the_ready_scoped_vite_frontend(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Pass a known, ready loopback upstream and the Vertebra policy to the actual dev launcher."""
    dev = importlib.import_module("vertebra.cli.dev")
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nentry = "src/app.ts"\nbundler = "vite"\ndev-port = 5191\n',
    )
    (tmp_path / "wasm_app.py").write_text(
        "from vertebra import CrossOriginIsolationPolicy, Vertebra\n"
        "app = Vertebra(cross_origin_isolation=CrossOriginIsolationPolicy(mode='require-corp', frontend_prefix='/site'))\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    vitestarts: list[DevServerProcess] = []

    def start(upstream: DevServerProcess) -> None:
        vitestarts.append(upstream)

    monkeypatch.setattr(DevServerProcess, "start", start)
    monkeypatch.setattr(dev, "build_server_command", lambda: ["vertebra-server"])
    startup: dict[str, str] = {}

    def run(**kwargs: object) -> int:
        assert len(vitestarts) == 1, "the Vite upstream must be ready before server launch"
        env = kwargs["env"]
        assert isinstance(env, dict)
        startup.update(env)
        return 0

    monkeypatch.setattr(dev, "run_supervisor", run)
    result = CliRunner().invoke(dev.dev, ["wasm_app:app", "--no-tui", "--no-banner", "--no-reload"])

    assert result.exit_code == 0, result.output
    assert startup["VERTEBRA_VITE_PROXY"] == "http://127.0.0.1:5191"
    assert decode_json(startup["VERTEBRA_OFFLOAD_CONFIG"])["cross_origin_isolation"]["frontend_prefix"] == "/site"
    monkeypatch.setattr(shutil, "which", lambda executable: executable)
    assert vitestarts[0]._resolve_argv() == [
        "vite",
        "--port",
        "5191",
        "--host",
        "127.0.0.1",
        "--strictPort",
        "--base",
        "/site/",
    ]


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static builds use Bun's browser bundler")
def test_static_manifest_exposes_hashed_wasm_and_copies_public_worker(tmp_path: Path) -> None:
    """Build an actual Bun graph with a URL import and a public worker."""
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "main.ts").write_text(
        'import wasm from "./sample.wasm"; globalThis.wasm = wasm;',
    )
    (tmp_path / "src" / "sample.wasm").write_bytes(_WASM)
    (tmp_path / "public").mkdir()
    worker = b"self.onmessage = (event) => self.postMessage(event.data);"
    (tmp_path / "public" / "worker.js").write_bytes(worker)
    output = export_static_spa(tmp_path, BuildConfig(entry="src/main.ts"), asset_base_url="/site/")
    manifest = AssetManifest.from_file(output)
    entry, root = next((name, item) for name, item in manifest.entries.items() if item.is_entry)
    wasm = next(output.glob("sample-*.wasm"))
    assert root.assets == (wasm.name,)
    assert manifest.resolve_entry(entry, asset_url="/site/").asset_files == (f"/site/{wasm.name}",)
    assert (output / "worker.js").read_bytes() == worker
    assert wasm.read_bytes() == _WASM
    assert f"/site/{wasm.name}" in (output / root.file).read_text()


@pytest.mark.anyio
async def test_python_dev_route_serves_packaged_wasm_as_a_binary_asset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Serve WASM byte-for-byte through the Python developer middleware."""
    monkeypatch.setattr(pkgutil, "get_data", lambda *args: _WASM)
    sent: list[dict[str, Any]] = []

    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        pytest.fail("Developer assets must be served by the middleware")

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    middleware = DevMiddleware(app, TypeBridge(tmp_path))
    await middleware({"type": "http", "path": "/__vertebra/client/fixture.wasm"}, None, send)
    assert dict(sent[0]["headers"])[b"content-type"] == b"application/wasm"
    assert sent[1]["body"] == _WASM
