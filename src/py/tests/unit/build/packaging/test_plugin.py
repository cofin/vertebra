"""Unit tests for vertebra.build.packaging.plugin.PackagingPlugin."""

import hashlib
import subprocess
import sys
from pathlib import Path

import pytest
from vacpack.config import PackConfig, PythonConfig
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
    """PackagingPlugin excludes src-tauri/ and any configured in-project output/archive/directory paths."""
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

    staging = tmp_path / "staging"
    target = TargetSpec.resolve("linux-x64")
    cfg = PackConfig(
        name="tauri-app",
        script="__main__.py",
        target=target,
        python=PythonConfig(version="3.12"),
        output=in_project_output,
        archive=in_project_archive,
        directory=in_project_dir,
    )
    ctx = PackContext(config=cfg, target=target, work_dir=tmp_path, staging_dir=staging)

    PackagingPlugin(project_dir=project, entrypoint="app:main", entry_kind="command").after_stage(ctx)

    assert (staging / "app" / "app.py").is_file()
    assert not (staging / "app" / "src-tauri").exists()
    assert not (staging / "app" / "custom-bin").exists()
    assert not (staging / "app" / "bundle.tar.gz").exists()
    assert not (staging / "app" / "staged-out").exists()
