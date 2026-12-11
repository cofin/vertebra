"""Dev launch and browser artifact graph coverage for WebAssembly assets."""

import importlib
import pkgutil
import shutil
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra.build._assets import (
    PROTECTED_METADATA_FILENAMES,
    AssetManifest,
    ManifestEntry,
    is_protected_build_metadata_path,
)
from vertebra.build._config import BuildConfig
from vertebra.build._vite import DevServerProcess
from vertebra.build.spa import export_static_spa
from vertebra.framework._config import AppConfig, CrossOriginIsolationPolicy
from vertebra.framework.dev import DevMiddleware, TypeBridge
from vertebra.server._offload import OffloadPlan, StaticMountOffloadSpec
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


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("tauri.conf.json", True),
        ("TAURI.CONF.JSON", True),
        ("sub/tauri.conf.json.br", True),
        ("tauri.conf.json.zst.gz", True),
        (".vertebra/importmap.json", True),
        (".VERTEBRA/importmap.json", True),
        (".vertebra/ownership.json", True),
        ("nested/.vertebra/cache.bin", True),
        ("../secret.txt", True),
        ("./index.html", True),
        ("a//b", True),
        ("a\\b", True),
        ("index.html\x00", True),
        ("C:/secret", True),
        ("manifest.json.zst", True),
        ("manifest.json.br", True),
        ("", False),
        ("/", False),
        ("/dashboard/", False),
        ("assets/main-abc12345.js", False),
        ("worker.wasm", False),
        ("index.html", False),
    ],
)
def test_is_protected_build_metadata_path_parity(path: str, expected: bool) -> None:
    """Block protected metadata, traversal, and compressed metadata paths in parity with Rust."""
    assert "tauri.conf.json" in PROTECTED_METADATA_FILENAMES
    assert is_protected_build_metadata_path(path) is expected


@pytest.mark.parametrize(
    ("kwargs", "expected_fields"),
    [
        (
            {},
            {
                "exclude_prefixes": [],
                "precompressed": True,
                "immutable_max_age_secs": 31_536_000,
                "default_max_age_secs": 0,
            },
        ),
        (
            {
                "exclude_prefixes": ("/api", "/internal"),
                "precompressed": False,
                "immutable_max_age": 604_800,
                "default_max_age": 120,
            },
            {
                "exclude_prefixes": ["/api", "/internal"],
                "precompressed": False,
                "immutable_max_age_secs": 604_800,
                "default_max_age_secs": 120,
            },
        ),
    ],
)
def test_static_mount_offload_spec_defaults_and_serialization(
    kwargs: dict[str, Any],
    expected_fields: dict[str, Any],
) -> None:
    """Serialize StaticMountOffloadSpec defaults and explicit cache/exclude settings."""
    spec = StaticMountOffloadSpec(
        path_prefix="/",
        directories=("/srv/static",),
        html_mode=True,
        send_as_attachment=False,
        headers={"x-asset": "1"},
        **kwargs,
    )
    if not kwargs:
        assert spec.exclude_prefixes == ()
        assert spec.precompressed is True
        assert spec.immutable_max_age == 31_536_000
        assert spec.default_max_age == 0

    serialized = OffloadPlan(static_mounts=(spec,)).to_server_config()["static_mounts"]
    assert len(serialized) == 1
    entry = serialized[0]
    for key, value in expected_fields.items():
        assert entry[key] == value


def test_app_config_static_mounts_initializes_independently() -> None:
    """Initialize AppConfig.static_mounts as an independent empty list per instance."""
    first = AppConfig()
    second = AppConfig()
    assert first.static_mounts == []
    assert second.static_mounts == []

    mount = StaticMountOffloadSpec(
        path_prefix="/static",
        directories=("/srv/static",),
        html_mode=False,
        send_as_attachment=False,
        headers={},
    )
    first.static_mounts.append(mount)
    assert first.static_mounts == [mount]
    assert second.static_mounts == []


def test_manifest_entry_target_decodes_and_defaults_to_none() -> None:
    """Manifest entries decode an optional target and default to None when the key is absent."""
    manifest = AssetManifest.from_bytes(
        b'{"calc.js": {"file": "calc.js", "target": "worker"},'
        b' "sw.js": {"file": "sw.js", "target": "service-worker"},'
        b' "main.js": {"file": "main.js", "isEntry": true}}'
    )

    assert manifest.entries["calc.js"].target == "worker"
    assert manifest.entries["sw.js"].target == "service-worker"
    assert manifest.entries["main.js"].target is None


@pytest.mark.parametrize("prefix", ["/lab/", "/lab"])
def test_asset_manifest_worker_paths_filters_workers_and_normalizes_prefix(prefix: str) -> None:
    """worker_paths returns sorted served paths of dedicated workers for the isolation policy."""
    manifest = AssetManifest(
        entries={
            "main-abcdefgh.js": ManifestEntry(file="main-abcdefgh.js", is_entry=True),
            "zeta.worker-11111111.js": ManifestEntry(file="zeta.worker-11111111.js", target="worker"),
            "workers/alpha.js": ManifestEntry(file="workers/alpha.js", target="worker"),
            "sw.js": ManifestEntry(file="sw.js", target="service-worker"),
        }
    )

    paths = manifest.worker_paths(prefix)

    assert paths == ("/lab/workers/alpha.js", "/lab/zeta.worker-11111111.js")
    policy = CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/lab", worker_paths=paths)
    assert policy.worker_paths == paths
    assert AssetManifest.from_bytes(b'{"main.js": {"file": "main.js"}}').worker_paths("/") == ()


@pytest.mark.parametrize("prefix", ["", "lab/", "/lab?x", "/lab#a", "\\lab"])
def test_asset_manifest_worker_paths_rejects_invalid_prefix(prefix: str) -> None:
    """worker_paths rejects relative prefixes and prefixes with query, fragment, or backslash characters."""
    with pytest.raises(ValueError, match="prefix"):
        AssetManifest().worker_paths(prefix)
