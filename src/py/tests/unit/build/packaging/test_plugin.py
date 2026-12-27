"""Unit tests for vertebra.build.packaging.plugin.PackagingPlugin."""

import hashlib
import subprocess
import sys
import warnings
from pathlib import Path

import pytest
from vacpack.config import PackConfig, PythonConfig, RuntimeConfig
from vacpack.plugins import PackContext, PluginRegistry, VacpackPlugin
from vacpack.targets import TargetSpec

from vertebra.build.packaging import BuildTarget, PackagingPlugin
from vertebra.build.packaging import plugin as plugin_mod
from vertebra.utils.serializers import decode_json

_REPO_ROOT = Path(__file__).resolve().parents[6]


def test_packaging_plugin_avoids_eager_vacpack_import_and_satisfies_protocol() -> None:
    """Importing PackagingPlugin in a fresh interpreter does not import vacpack and satisfies VacpackPlugin."""
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; from vertebra.build.packaging.plugin import PackagingPlugin; "
                "assert 'vacpack' not in sys.modules; assert PackagingPlugin().name == 'vertebra'"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr

    plugin = PackagingPlugin()
    assert isinstance(plugin, VacpackPlugin)
    assert plugin.name == "vertebra"


def test_packaging_plugin_resolves_via_vacpack_plugin_registry() -> None:
    """PluginRegistry._instantiate accepts the exported PackagingPlugin class with zero arguments."""
    instantiated = PluginRegistry._instantiate("vertebra", PackagingPlugin)
    assert isinstance(instantiated, PackagingPlugin)
    assert isinstance(instantiated, VacpackPlugin)


def test_packaging_plugin_refuses_vertebra_repo_root_agent_skills() -> None:
    """PackagingPlugin.configure refuses --include-agent-skills against Vertebra's own repository root."""
    plugin = PackagingPlugin(project_dir=_REPO_ROOT, include_agent_skills=True)
    cfg = PackConfig(name="demo", script="__main__.py")
    with pytest.raises(ValueError, match="Refusing to bundle Vertebra repository"):
        plugin.configure(cfg)


def test_packaging_plugin_stages_app_skills_server_and_bootstrap(tmp_path: Path) -> None:
    """PackagingPlugin stages loose app sources, skills, server binary, env vars, and bootstrap."""
    project = tmp_path / "demo_app"
    (project / "app").mkdir(parents=True)
    (project / "app" / "__init__.py").write_text("", encoding="utf-8")
    (project / "app" / "main.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
    skill_dir = project / ".agents" / "skills" / "ops"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("# Ops\n", encoding="utf-8")

    server_bin = tmp_path / "vertebra-server"
    server_bytes = b"#!/bin/sh\nexit 0\n"
    server_bin.write_bytes(server_bytes)
    server_sha = hashlib.sha256(server_bytes).hexdigest()

    staging = tmp_path / "staging"
    (staging / "python" / "bin").mkdir(parents=True)
    (staging / "python" / "bin" / "python3").symlink_to(sys.executable)
    target = TargetSpec.resolve("linux-x64")
    cfg = PackConfig(
        name="demo",
        script="__main__.py",
        target=target,
        python=PythonConfig(version="3.12"),
    )
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)

    plugin = PackagingPlugin(
        project_dir=project,
        entrypoint="app.main:run",
        entry_kind="command",
        server_binary=server_bin,
        server_sha256=server_sha,
        include_agent_skills=True,
    )
    assert plugin.configure(cfg) is cfg
    plugin.before_stage(ctx)
    plugin.after_stage(ctx)

    assert (staging / "app" / "app" / "main.py").is_file()
    assert (staging / "app" / ".agents" / "skills" / "ops" / "SKILL.md").is_file()
    assert (staging / "bin" / "vertebra-server").is_file()
    assert "bin" in ctx.path_prepend
    assert ctx.extra_env["VERTEBRA_APP"] == "app.main:run"
    assert ctx.extra_env["VERTEBRA_APP_ROOT"] == "${BUNDLE_ROOT}/app"
    assert ctx.extra_env["VERTEBRA_SERVER_BINARY"] == "${BUNDLE_ROOT}/bin/vertebra-server"
    assert (staging / "__main__.py").is_file()
    manifest = decode_json((staging / "manifest.json").read_bytes())
    assert manifest["entry_kind"] == "command"
    assert manifest["server_binary"] == "bin/vertebra-server"
    assert manifest["agent_skills_staged"] is True
    assert (staging / "build-manifest.json").read_bytes() == (staging / "manifest.json").read_bytes()

    bad_plugin = PackagingPlugin(
        project_dir=project,
        server_binary=server_bin,
        server_sha256="0" * 64,
    )
    with pytest.raises(ValueError, match="SHA-256 digest mismatch"):
        bad_plugin.after_stage(
            PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=tmp_path / "bad_stage")
        )


def test_packaging_plugin_relocates_macos_server_libpython(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On macOS targets, _relocate_server_binary rewrites libpython to @loader_path/../python/lib/<lib>."""
    target = BuildTarget.resolve("darwin-arm64", python_version="3.12")
    lib_dir = tmp_path / "python" / "lib"
    lib_dir.mkdir(parents=True)
    (lib_dir / "libpython3.12.dylib").write_bytes(b"dylib")
    server = tmp_path / "bin" / "vertebra-server"
    server.parent.mkdir(parents=True)
    server.write_bytes(b"\xcf\xfa\xed\xfe" + b"\x00" * 32)

    recorded: list[list[str]] = []

    def _fake_run(cmd: list[str], label: str, **_kw: object) -> str:
        _ = label
        recorded.append(cmd)
        if cmd[0] == "otool":
            return f"{server}:\n\t/opt/homebrew/lib/libpython3.12.dylib (compatibility version 3.12.0)\n"
        return ""

    monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(plugin_mod, "_run_checked", _fake_run)

    relocated = plugin_mod._relocate_server_binary(server, lib_dir, target)
    assert relocated == "libpython3.12.dylib"
    assert any(
        cmd[0] == "install_name_tool" and "@loader_path/../python/lib/libpython3.12.dylib" in cmd for cmd in recorded
    )
    assert any(cmd[0] == "codesign" for cmd in recorded)


def test_packaging_plugin_ignores_non_vertebra_python_versions(tmp_path: Path) -> None:
    """Zero-arg entry-point PackagingPlugin skips unrelated vacpack builds targeting unsupported Python versions."""
    staging = tmp_path / "staging"
    staging.mkdir()
    target = TargetSpec.resolve("linux-x64")
    cfg = PackConfig(
        name="plain-cli",
        script="main.py",
        target=target,
        python=PythonConfig(version="3.11"),
    )
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)

    PackagingPlugin().after_stage(ctx)

    assert not (staging / "__main__.py").exists()
    assert ctx.extra_env == {}


def test_packaging_plugin_excludes_src_tauri_and_in_project_outputs(tmp_path: Path) -> None:
    """PackagingPlugin excludes src-tauri/ and configured in-project outputs, lockfile, and cache dirs."""
    project = tmp_path / "tauri_app"
    project.mkdir()
    (project / "app.py").write_text("def main() -> int:\n    return 0\n", encoding="utf-8")
    tauri_bin = project / "src-tauri" / "binaries" / "tauri-app-aarch64-apple-darwin"
    tauri_bin.parent.mkdir(parents=True)
    tauri_bin.write_bytes(b"sidecar-binary")
    in_project_output = project / "custom-bin"
    in_project_output.write_bytes(b"prior-output")
    in_project_archive = project / "bundle.tar.gz"
    in_project_archive.write_bytes(b"prior-archive")
    in_project_dir = project / "staged-out"
    in_project_dir.mkdir()
    (in_project_dir / "old.txt").write_text("stale", encoding="utf-8")
    in_project_lockfile = project / "uv.lock"
    in_project_lockfile.write_text("version = 1\n", encoding="utf-8")
    in_project_cache = project / ".vacpack-cache"
    in_project_cache.mkdir()
    (in_project_cache / "entry.bin").write_bytes(b"cached")
    in_project_py_cache = project / ".python-cache"
    in_project_py_cache.mkdir()
    (in_project_py_cache / "python.tar.gz").write_bytes(b"py-cached")
    in_project_runtime_file = project / "bun-local.zip"
    in_project_runtime_file.write_bytes(b"bun-zip")
    in_project_runtime_dir = project / "node-local"
    in_project_runtime_dir.mkdir()
    (in_project_runtime_dir / "node").write_bytes(b"node-bin")

    staging = tmp_path / "staging"
    target = TargetSpec.resolve("linux-x64")
    cfg = PackConfig(
        name="tauri-app",
        script="__main__.py",
        target=target,
        python=PythonConfig(version="3.12", cache_dir=in_project_py_cache),
        runtimes=(
            RuntimeConfig(name="bun", path=in_project_runtime_file),
            RuntimeConfig(name="node", path=in_project_runtime_dir),
        ),
        output=in_project_output,
        archive=in_project_archive,
        directory=in_project_dir,
        lockfile=in_project_lockfile,
        cache_dir=in_project_cache,
    )
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)

    PackagingPlugin(project_dir=project, entrypoint="app:main", entry_kind="command").after_stage(ctx)

    assert (staging / "app" / "app.py").is_file()
    assert not (staging / "app" / "src-tauri").exists()
    assert not (staging / "app" / "custom-bin").exists()
    assert not (staging / "app" / "bundle.tar.gz").exists()
    assert not (staging / "app" / "staged-out").exists()
    assert not (staging / "app" / "uv.lock").exists()
    assert not (staging / "app" / ".vacpack-cache").exists()
    assert not (staging / "app" / ".python-cache").exists()
    assert not (staging / "app" / "bun-local.zip").exists()
    assert not (staging / "app" / "node-local").exists()


@pytest.mark.parametrize(
    ("target_alias", "server_bytes", "tool_name", "tool_output", "lib_name"),
    [
        (
            "darwin-arm64",
            b"\xcf\xfa\xed\xfe" + b"\x00" * 32,
            "otool",
            "server:\n\t/opt/homebrew/lib/libpython3.12.dylib (compatibility version 3.12.0)\n",
            "libpython3.12.dylib",
        ),
        (
            "linux-x86_64",
            b"\x7fELF" + b"\x00" * 32,
            "readelf",
            " 0x0000000000000001 (NEEDED)             Shared library: [libpython3.12.so.1.0]\n",
            "libpython3.12.so.1.0",
        ),
    ],
)
@pytest.mark.parametrize("lib_state", ["present", "missing_file", "missing_lib_dir"])
def test_packaging_plugin_minimal_libpython_verification(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    target_alias: str,
    server_bytes: bytes,
    tool_name: str,
    tool_output: str,
    lib_name: str,
    lib_state: str,
) -> None:
    """With python_size='minimal', staging retains linked libpython or raises ValueError when absent."""
    server_bin = tmp_path / "vertebra-server"
    server_bin.write_bytes(server_bytes)
    staging = tmp_path / "staging"
    python_dir = staging / "python"
    python_dir.mkdir(parents=True)
    if lib_state in {"present", "missing_file"}:
        lib_dir = python_dir / "lib"
        lib_dir.mkdir(parents=True)
        if lib_state == "present":
            (lib_dir / lib_name).write_bytes(b"libpython")

    def _fake_run(cmd: list[str], label: str) -> str:
        _ = label
        if cmd[0] == tool_name:
            return tool_output
        return ""

    monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(plugin_mod, "_run_checked", _fake_run)

    target = TargetSpec.resolve("darwin-arm64" if target_alias == "darwin-arm64" else "linux-x64")
    cfg = PackConfig(
        name="demo",
        script="__main__.py",
        target=target,
        python=PythonConfig(version="3.12", size="minimal"),
    )
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)
    plugin = PackagingPlugin(server_binary=server_bin)

    if lib_state == "present":
        plugin.after_stage(ctx)
        assert (staging / "bin" / "vertebra-server").is_file()
    else:
        with pytest.raises(ValueError, match=f"links {lib_name}, which is missing from"):
            plugin.after_stage(ctx)


def test_packaging_plugin_ignores_non_native_server_stub_on_linux(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shell-script server stubs on Linux skip ELF readelf inspection without raising."""
    server_bin = tmp_path / "vertebra-server"
    server_bin.write_bytes(b"#!/bin/sh\nexit 0\n")
    staging = tmp_path / "staging"
    (staging / "python").mkdir(parents=True)

    def _unexpected_run(cmd: list[str], label: str) -> str:
        raise AssertionError(f"Unexpected command {cmd} ({label})")

    monkeypatch.setattr(plugin_mod, "_run_checked", _unexpected_run)

    target = TargetSpec.resolve("linux-x64")
    cfg = PackConfig(
        name="demo",
        script="__main__.py",
        target=target,
        python=PythonConfig(version="3.12", size="minimal"),
    )
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)
    PackagingPlugin(server_binary=server_bin).after_stage(ctx)
    assert (staging / "bin" / "vertebra-server").is_file()


@pytest.mark.parametrize(
    ("python_version", "dll_name"),
    [
        ("3.12", "python312.dll"),
        ("3.14t", "python314t.dll"),
    ],
)
@pytest.mark.parametrize("dll_present", [True, False])
def test_packaging_plugin_windows_python_dll_retention(
    tmp_path: Path,
    python_version: str,
    dll_name: str,
    dll_present: bool,
) -> None:
    """On Windows, staging a PE vertebra-server.exe checks python3XX[t].dll presence."""
    server_bin = tmp_path / "vertebra-server.exe"
    server_bin.write_bytes(b"MZ" + b"\x00" * 32)
    staging = tmp_path / "staging"
    python_dir = staging / "python"
    python_dir.mkdir(parents=True)
    if dll_present:
        (python_dir / dll_name).write_bytes(b"dll")

    target = TargetSpec.resolve("windows-x64")
    cfg = PackConfig(
        name="demo",
        script="__main__.py",
        target=target,
        python=PythonConfig(version=python_version, size="minimal"),
    )
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)
    plugin = PackagingPlugin(server_binary=server_bin)

    if dll_present:
        plugin.after_stage(ctx)
        assert (staging / "bin" / "vertebra-server.exe").is_file()
    else:
        with pytest.raises(ValueError, match=rf"requires {dll_name}, which is missing from"):
            plugin.after_stage(ctx)


def test_packaging_plugin_skips_non_pe_windows_stub(tmp_path: Path) -> None:
    """Non-PE Windows server stubs skip python3XX.dll validation."""
    server_bin = tmp_path / "vertebra-server.exe"
    server_bin.write_bytes(b"stub")
    staging = tmp_path / "staging"
    (staging / "python").mkdir(parents=True)
    target = TargetSpec.resolve("windows-x64")
    cfg = PackConfig(name="demo", script="__main__.py", target=target, python=PythonConfig(version="3.12"))
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)
    PackagingPlugin(server_binary=server_bin).after_stage(ctx)
    assert (staging / "bin" / "vertebra-server.exe").is_file()


@pytest.mark.parametrize("has_ctx_warnings", [True, False])
def test_packaging_plugin_warns_on_macos_cross_build_without_apple_tools(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    has_ctx_warnings: bool,
) -> None:
    """Cross-building darwin without otool/install_name_tool warns via ctx.warnings or warnings.warn."""
    target = BuildTarget.resolve("darwin-arm64", python_version="3.12")
    lib_dir = tmp_path / "python" / "lib"
    lib_dir.mkdir(parents=True)
    server = tmp_path / "bin" / "vertebra-server"
    server.parent.mkdir(parents=True)
    server.write_bytes(b"\xcf\xfa\xed\xfe" + b"\x00" * 32)
    monkeypatch.setattr("shutil.which", lambda _name: None)

    if has_ctx_warnings:

        class _CtxWithWarnings:
            def __init__(self) -> None:
                self.warnings: list[str] = []

        ctx = _CtxWithWarnings()
        assert plugin_mod._relocate_server_binary(server, lib_dir, target, ctx=ctx) is None
        assert any("LC_RPATH" in msg and "Hardened Runtime" in msg for msg in ctx.warnings)
    else:
        with pytest.warns(UserWarning, match="LC_RPATH"):
            assert plugin_mod._relocate_server_binary(server, lib_dir, target) is None

    stub = tmp_path / "bin" / "stub-server"
    stub.write_bytes(b"#!/bin/sh\nexit 0\n")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert plugin_mod._relocate_server_binary(stub, lib_dir, target) is None
    assert caught == []


@pytest.mark.parametrize("triple", ["aarch64-apple-darwin", "x86_64-apple-darwin"])
def test_packaging_plugin_before_stage_pins_per_target_python(tmp_path: Path, triple: str) -> None:
    """When stage_target_python is enabled, before_stage fills the per-architecture PBS pin."""
    target = TargetSpec.resolve(triple)
    cfg = PackConfig(name="demo", script="__main__.py", target=target, python=PythonConfig(version="3.12"))
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=tmp_path / "staging")
    PackagingPlugin(stage_target_python=True).before_stage(ctx)
    assert ctx.config.python.url is not None
    assert triple in ctx.config.python.url
    assert ctx.config.python.sha256 is not None
