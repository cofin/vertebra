"""Unit tests for vertebra.build.packaging targets, StandaloneBuilder, and vtb build CLI flags."""

import hashlib
import io
import os
import shutil
import subprocess
import sys
import tarfile
import warnings
from pathlib import Path
from typing import Any, cast

import pytest
from click.testing import CliRunner

from vertebra.agent.mcp.skills import FilesystemSkillSource, MCPSkillsConfig, SkillCatalog
from vertebra.build.packaging import (
    ONEFILE_MAGIC,
    ONEFILE_TRAILER_SIZE,
    SUPPORTED_PYTHON_VERSIONS,
    BuildTarget,
    OnefileBuilder,
    StandaloneBuilder,
)
from vertebra.build.packaging import standalone as standalone_mod
from vertebra.build.packaging.standalone import detect_freethreaded_sdist_packages
from vertebra.cli import cli
from vertebra.cli.build import build as build_command
from vertebra.utils.serializers import decode_json, encode_json

_REPO_ROOT = Path(__file__).resolve().parents[6]


def test_build_target_resolution_and_pbs_urls() -> None:
    """Verify host detection, cross-target lookup, and 3.12 / 3.14t python-build-standalone URLs."""
    host = BuildTarget.detect_host()
    assert host.os_name in {"linux", "darwin", "windows"}
    assert host.rust_triple

    linux_ft = BuildTarget.resolve("linux-x86_64", python_version="3.14t")
    assert linux_ft.rust_triple == "x86_64-unknown-linux-gnu"
    assert linux_ft.is_freethreaded is True
    assert "freethreaded" in linux_ft.pbs_archive_name

    mac_arm = BuildTarget.resolve("darwin-aarch64", python_version="3.12")
    assert mac_arm.rust_triple == "aarch64-apple-darwin"
    assert mac_arm.is_freethreaded is False
    assert mac_arm.pbs_url.startswith("https://github.com/astral-sh/python-build-standalone/releases/download/")


def test_standalone_and_onefile_builder_roundtrip(tmp_path: Path) -> None:
    """Verify StandaloneBuilder stages bytecode and OnefileBuilder appends and verifies the VTB1FILE trailer."""
    project_dir = tmp_path / "sample_app"
    pkg_dir = project_dir / "app"
    pkg_dir.mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "sample-app"\nversion = "0.1.0"\n')
    (pkg_dir / "__init__.py").write_text('"""Sample package."""\nVALUE = 42\n')
    (pkg_dir / "main.py").write_text('"""Entrypoint."""\ndef run() -> int:\n    return 42\n')

    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    dist_dir = tmp_path / "dist" / "standalone"
    standalone = StandaloneBuilder(project_dir=project_dir, target=target, entrypoint="app.main:run")
    staged = standalone.build(dist_dir)

    assert (staged / "manifest.json").exists()
    assert (staged / "__main__.py").exists()
    pyc_files = list((staged / "app").rglob("*.pyc"))
    assert len(pyc_files) >= 2
    assert all(path.parent.name == "__pycache__" for path in pyc_files)

    onefile_out = tmp_path / "dist" / "sample-app-bin"
    onefile = OnefileBuilder(dist_dir=staged, target=target)
    binary_path = onefile.build(onefile_out)

    assert binary_path.exists()
    raw_bytes = binary_path.read_bytes()
    assert len(raw_bytes) > ONEFILE_TRAILER_SIZE
    assert raw_bytes[-ONEFILE_TRAILER_SIZE : -ONEFILE_TRAILER_SIZE + 8] == ONEFILE_MAGIC

    meta = OnefileBuilder.inspect_trailer(binary_path)
    assert meta["payload_size"] > 0
    assert len(str(meta["sha256"])) == 64

    extract_dir = tmp_path / "extracted"
    onefile.extract_to(binary_path, extract_dir)
    assert (extract_dir / "manifest.json").exists()
    assert (extract_dir / "__main__.py").exists()

    cache_home = tmp_path / "xdg_cache"
    env = dict(os.environ)
    env["XDG_CACHE_HOME"] = str(cache_home)
    proc = subprocess.run([str(binary_path)], env=env, capture_output=True, text=True, check=False)
    assert proc.returncode == 42, proc.stderr

    sample_pyc = staged / "app" / "app" / "__pycache__" / f"main.{sys.implementation.cache_tag}.pyc"
    pyc_flags = int.from_bytes(sample_pyc.read_bytes()[4:8], "little")
    assert pyc_flags == 0b11

    os.utime(pkg_dir / "main.py", (1_000_000_000, 1_000_000_000))
    rebuilt = StandaloneBuilder(project_dir=project_dir, target=target, entrypoint="app.main:run").build(
        tmp_path / "dist" / "standalone-rebuild"
    )
    rebuilt_binary = OnefileBuilder(dist_dir=rebuilt, target=target).build(tmp_path / "dist" / "sample-app-bin-2")
    assert (rebuilt / sample_pyc.relative_to(staged)).read_bytes() == sample_pyc.read_bytes()
    assert rebuilt_binary.read_bytes() == raw_bytes


def test_cli_build_standalone_onefile_and_target_flags(tmp_path: Path) -> None:
    """Verify vtb build CLI supports --standalone, --onefile, and --target options and rejects --pgo."""
    project_dir = tmp_path / "cli_project"
    app_dir = project_dir / "service"
    app_dir.mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "cli-service"\nversion = "0.1.0"\n')
    (app_dir / "__init__.py").write_text('"""Service package."""\n')

    runner = CliRunner()
    output_bin = tmp_path / "out" / "cli-service"
    result = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--onefile",
            "--target",
            "linux-x86_64",
            "--output",
            str(output_bin),
        ],
    )
    assert result.exit_code == 0, result.output
    assert output_bin.exists()

    pgo_rejected = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--pgo",
        ],
    )
    assert pgo_rejected.exit_code != 0
    assert "No such option" in pgo_rejected.output and "--pgo" in pgo_rejected.output

    root_out = tmp_path / "out_root" / "cli-service"
    root_result = runner.invoke(
        cli,
        [
            "build",
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--onefile",
            "--target",
            "linux-x86_64",
            "--output",
            str(root_out),
        ],
    )
    assert root_result.exit_code == 0, root_result.output
    assert root_out.exists()


def test_build_target_python_315_musl_and_version_validation() -> None:
    """Verify BuildTarget supports Python 3.15/3.15t, musl triples, and rejects unsupported versions."""
    assert SUPPORTED_PYTHON_VERSIONS == ("3.12", "3.13", "3.14", "3.14t", "3.15", "3.15t")

    py315 = BuildTarget.resolve("linux-x86_64-musl", python_version="3.15")
    assert py315.rust_triple == "x86_64-unknown-linux-musl"
    assert py315.libc == "musl"
    assert py315.is_freethreaded is False
    assert "cpython-3.15." in py315.pbs_archive_name
    assert py315.to_vacpack_target().target_triple == "x86_64-unknown-linux-musl"

    py315t = BuildTarget.resolve("linux-aarch64-musl", python_version="3.15t")
    assert py315t.rust_triple == "aarch64-unknown-linux-musl"
    assert py315t.libc == "musl"
    assert py315t.is_freethreaded is True
    assert "cpython-3.15." in py315t.pbs_archive_name
    assert "freethreaded" in py315t.pbs_archive_name

    win_arm = BuildTarget.resolve("windows-arm64", python_version="3.13")
    assert win_arm.rust_triple == "aarch64-pc-windows-msvc"
    assert win_arm.to_vacpack_target().target_triple == "aarch64-pc-windows-msvc"

    with pytest.raises(ValueError, match="Unsupported Python runtime version"):
        BuildTarget.resolve("linux-x86_64", python_version="3.11")

    with pytest.raises(ValueError, match="Unsupported Python runtime version"):
        BuildTarget.detect_host(python_version="2.7")


def test_standalone_and_cli_server_binary_staging(tmp_path: Path) -> None:
    """Verify StandaloneBuilder, OnefileBuilder, and vtb build stage server binaries."""
    project_dir = tmp_path / "staged_app"
    pkg_dir = project_dir / "app"
    pkg_dir.mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "staged-app"\nversion = "0.2.0"\n')
    (pkg_dir / "__init__.py").write_text('"""Staged app package."""\n')
    (pkg_dir / "main.py").write_text(
        '"""Entrypoint verifying bundled server binary path."""\n'
        "import os\n"
        "from pathlib import Path\n\n"
        "def run() -> int:\n"
        '    srv = os.environ.get("VERTEBRA_SERVER_BINARY", "")\n'
        "    return 0 if srv and Path(srv).is_file() else 7\n"
    )

    fake_server = tmp_path / "vertebra-server"
    fake_server.write_bytes(b"#!/bin/sh\nexit 0\n")

    runner = CliRunner()
    onefile_bin = tmp_path / "dist_out" / "staged-app-onefile"
    result = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--onefile",
            "--entrypoint",
            "app.main:run",
            "--target",
            "linux-x86_64-musl",
            "--python-version",
            "3.15t",
            "--server-binary",
            str(fake_server),
            "--output",
            str(onefile_bin),
        ],
    )
    assert result.exit_code == 0, result.output
    assert onefile_bin.is_file()

    extracted = tmp_path / "extracted_onefile"
    OnefileBuilder.extract_to(onefile_bin, extracted)
    staged_server = extracted / "bin" / "vertebra-server"
    assert staged_server.is_file()
    assert os.access(staged_server, os.X_OK)

    manifest = decode_json((extracted / "manifest.json").read_bytes())
    assert "pgo_enabled" not in manifest
    assert manifest["server_binary"] == "bin/vertebra-server"
    assert manifest["target"]["python_version"] == "3.15t"
    assert manifest["target"]["rust_triple"] == "x86_64-unknown-linux-musl"

    cache_home = tmp_path / "onefile_cache"
    env = dict(os.environ)
    env["XDG_CACHE_HOME"] = str(cache_home)
    env.pop("VERTEBRA_SERVER_BINARY", None)
    proc = subprocess.run([str(onefile_bin)], env=env, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr

    bad_ver = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--target",
            "backend",
            "--python-version",
            "3.11",
        ],
    )
    assert bad_ver.exit_code != 0
    assert "Unsupported Python runtime version" in bad_ver.output


@pytest.mark.parametrize(
    ("ep_spec", "expected_type"),
    [
        ("app:app", "Vertebra"),
        ("app:asgi_app", "function"),
        ("app:wsgi_app", "function"),
    ],
)
def test_standalone_and_onefile_launch_bundled_server_for_app_asgi_and_wsgi(
    tmp_path: Path,
    ep_spec: str,
    expected_type: str,
) -> None:
    """Verify packaged standalone and onefile bundles launch bin/vertebra-server for Vertebra, ASGI, and WSGI targets."""
    project_dir = tmp_path / "web_project"
    project_dir.mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "web-project"\nversion = "0.1.0"\n')
    (project_dir / "app.py").write_text(
        '"""Sample Vertebra, ASGI, and WSGI entrypoints."""\n'
        "from typing import Any\n"
        "from vertebra import Vertebra\n\n"
        "app = Vertebra()\n\n"
        '@app.get("/health")\n'
        "def health() -> str:\n"
        '    return "healthy"\n\n'
        "async def asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:\n"
        "    _ = (scope, receive, send)\n\n"
        "def wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:\n"
        "    _ = (environ, start_response)\n"
        '    return [b"ok"]\n',
        encoding="utf-8",
    )

    marker_file = tmp_path / "launched_server.json"
    shebang = chr(35) + f"!{sys.executable}\n"
    fake_server = tmp_path / "vertebra-server"
    fake_server.write_text(
        f"{shebang}"
        '"""Fake vertebra-server recording VERTEBRA_APP and verifying PYTHONPATH import."""\n'
        "import importlib\n"
        "import os\n"
        "from pathlib import Path\n"
        "import sys\n"
        "from vertebra.utils.serializers import format_json\n\n"
        'spec = os.environ.get("VERTEBRA_APP", "")\n'
        'mod_name, _, attr_name = spec.partition(":")\n'
        "mod = importlib.import_module(mod_name)\n"
        "loaded = getattr(mod, attr_name)\n"
        "payload = {\n"
        '    "vertebra_app": spec,\n'
        '    "type_name": type(loaded).__name__,\n'
        '    "argv": sys.argv[1:],\n'
        "}\n"
        f"Path({str(marker_file)!r}).write_text(format_json(payload), encoding='utf-8')\n"
        "sys.exit(0)\n",
        encoding="utf-8",
    )
    fake_server.chmod(0o755)

    repo_py = str(_REPO_ROOT / "src" / "py")
    runner = CliRunner()
    onefile_bin = tmp_path / "web-onefile"
    res = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--onefile",
            "--entrypoint",
            ep_spec,
            "--target",
            "linux-x86_64",
            "--python-version",
            "3.15",
            "--server-binary",
            str(fake_server),
            "--output",
            str(onefile_bin),
        ],
    )
    assert res.exit_code == 0, res.output

    env = dict(os.environ)
    env["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    env["PYTHONPATH"] = repo_py
    env.pop("VERTEBRA_SERVER_BINARY", None)
    env.pop("VERTEBRA_APP", None)
    proc = subprocess.run([str(onefile_bin)], env=env, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr
    assert marker_file.is_file()
    recorded = decode_json(marker_file.read_bytes())
    assert recorded["vertebra_app"] == ep_spec
    assert recorded["type_name"] == expected_type


def test_standalone_missing_server_binary_reports_error(tmp_path: Path) -> None:
    """Verify StandaloneBuilder __main__.py exits non-zero when vertebra-server binary is missing."""
    project_dir = tmp_path / "web_project"
    project_dir.mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "web-project"\nversion = "0.1.0"\n')
    (project_dir / "app.py").write_text(
        '"""Sample Vertebra app."""\nfrom vertebra import Vertebra\napp = Vertebra()\n',
        encoding="utf-8",
    )
    repo_py = str(_REPO_ROOT / "src" / "py")
    no_bin_dist = tmp_path / "dist_no_bin"
    target = BuildTarget.resolve("linux-x86_64", python_version="3.15")
    StandaloneBuilder(project_dir=project_dir, target=target, entrypoint="app:app").build(no_bin_dist)
    missing_env = dict(os.environ)
    missing_env["PYTHONPATH"] = repo_py
    missing_env["VERTEBRA_SERVER_BINARY"] = str(tmp_path / "does-not-exist-vertebra-server")
    missing_proc = subprocess.run(
        [sys.executable, str(no_bin_dist / "__main__.py")],
        env=missing_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert missing_proc.returncode == 1
    assert "vertebra-server binary not found" in missing_proc.stderr


def test_standalone_builder_include_agent_skills_staging_and_refusal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify --include-agent-skills stages app skills cleanly, refuses Vertebra repo root, and sets VERTEBRA_APP_ROOT."""
    repo_root = _REPO_ROOT
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    with pytest.raises(ValueError, match="Refusing to bundle Vertebra repository"):
        StandaloneBuilder(
            project_dir=repo_root,
            target=target,
            include_agent_skills=True,
        ).build(tmp_path / "blocked_dist")

    runner = CliRunner()
    cli_refused = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(repo_root),
            "--standalone",
            "--include-agent-skills",
            "--target",
            "linux-x86_64",
            "--output",
            str(tmp_path / "blocked_cli_dist"),
        ],
    )
    assert cli_refused.exit_code != 0
    assert "Refusing to bundle Vertebra repository" in cli_refused.output

    app_project = tmp_path / "app_repo"
    (app_project / "pyproject.toml").parent.mkdir(parents=True)
    (app_project / "pyproject.toml").write_text('[project]\nname = "skills-app"\nversion = "0.1.0"\n')
    (app_project / "app").mkdir()
    (app_project / "app" / "__init__.py").write_text('"""App."""\n')
    (app_project / "app" / "main.py").write_text(
        '"""App entrypoint checking VERTEBRA_APP_ROOT and skills."""\n'
        "from vertebra.agent.mcp.skills import FilesystemSkillSource, MCPSkillsConfig, SkillCatalog\n\n"
        "def run() -> int:\n"
        "    catalog = SkillCatalog.from_config(MCPSkillsConfig())\n"
        "    direct = FilesystemSkillSource(['.agents/skills']).load_skills()\n"
        "    ok = catalog.get_skill('billing-helper') is not None and len(direct) == 1\n"
        "    return 0 if ok else 9\n"
    )
    skill_dir = app_project / ".agents" / "skills" / "billing-helper"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: billing-helper\ndescription: Billing workflow\n---\nBody text.\n")
    (skill_dir / "__pycache__").mkdir()
    (skill_dir / "__pycache__" / "cached.pyc").write_bytes(b"pyc")
    (skill_dir / ".DS_Store").write_bytes(b"ds")
    (app_project / ".agents" / "bundles").mkdir()
    (app_project / ".agents" / "bundles" / "internal.md").write_text("do not copy")

    default_dist = StandaloneBuilder(
        project_dir=app_project,
        target=target,
        entrypoint="app.main:run",
    ).build(tmp_path / "dist_default")
    assert not (default_dist / "app" / ".agents" / "skills").exists()
    default_manifest = decode_json((default_dist / "manifest.json").read_bytes())
    assert "agent_skills_staged" not in default_manifest

    staged_dist = tmp_path / "dist_with_skills"
    cli_ok = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(app_project),
            "--standalone",
            "--include-agent-skills",
            "--entrypoint",
            "app.main:run",
            "--target",
            "linux-x86_64",
            "--output",
            str(staged_dist),
        ],
    )
    assert cli_ok.exit_code == 0, cli_ok.output
    assert (staged_dist / "app" / ".agents" / "skills" / "billing-helper" / "SKILL.md").is_file()
    assert not (staged_dist / "app" / ".agents" / "skills" / "billing-helper" / "__pycache__").exists()
    assert not (staged_dist / "app" / ".agents" / "skills" / "billing-helper" / ".DS_Store").exists()
    assert not (staged_dist / "app" / ".agents" / "bundles").exists()
    skills_manifest = decode_json((staged_dist / "manifest.json").read_bytes())
    assert skills_manifest["agent_skills_staged"] is True

    unrelated_cwd = tmp_path / "unrelated_cwd"
    unrelated_cwd.mkdir()
    monkeypatch.setenv("VERTEBRA_APP_ROOT", str(staged_dist / "app"))
    monkeypatch.chdir(unrelated_cwd)
    catalog = SkillCatalog.from_config(MCPSkillsConfig())
    assert catalog.get_skill("billing-helper") is not None
    assert len(FilesystemSkillSource([".agents/skills"]).load_skills()) == 1

    onefile_bin = tmp_path / "skills-app-onefile"
    OnefileBuilder(dist_dir=staged_dist, target=target).build(onefile_bin)
    env = dict(os.environ)
    env.pop("VERTEBRA_APP_ROOT", None)
    env["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{env.get('PATH', '')}"
    env["XDG_CACHE_HOME"] = str(tmp_path / "onefile_cache")
    proc = subprocess.run([str(onefile_bin)], cwd=unrelated_cwd, env=env, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    "target_spec",
    ["linux-x86_64", "linux-x86_64-musl", "darwin-aarch64", "darwin-x86_64", "windows-x86_64"],
)
def test_detect_freethreaded_sdist_packages_compatible_wheels(tmp_path: Path, target_spec: str) -> None:
    """Verify pure-Python, matching cp315t, abi3t, none-platform, universal2, musl, and editable entries pass."""
    project_dir = tmp_path / "ft_compatible"
    project_dir.mkdir()
    (project_dir / "uv.lock").write_text(
        "version = 1\n\n"
        "[[package]]\n"
        'name = "local-app"\n'
        'version = "0.1.0"\n'
        'source = { editable = "." }\n\n'
        "[[package]]\n"
        'name = "pure-lib"\n'
        'version = "1.2.3"\n'
        'sdist = { url = "https://files.pythonhosted.org/pure_lib-1.2.3.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/pure_lib-1.2.3-py3-none-any.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "native-cli-tool"\n'
        'version = "0.8.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/native_cli_tool-0.8.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/native_cli_tool-0.8.0-py3-none-manylinux_2_17_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_cli_tool-0.8.0-py3-none-musllinux_1_2_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_cli_tool-0.8.0-py3-none-macosx_11_0_arm64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_cli_tool-0.8.0-py3-none-macosx_10_13_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_cli_tool-0.8.0-py3-none-win_amd64.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "native-ft"\n'
        'version = "2.0.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/native_ft-2.0.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/native_ft-2.0.0-1-cp315-cp315t-manylinux2014_x86_64.manylinux_2_28_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_ft-2.0.0-cp315-cp315t-musllinux_1_2_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_ft-2.0.0-cp315-cp315t-macosx_11_0_arm64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_ft-2.0.0-cp315-cp315t-macosx_10_13_universal2.whl" },\n'
        '    { url = "https://files.pythonhosted.org/native_ft-2.0.0-cp315-cp315t-win_amd64.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "stable-ft"\n'
        'version = "3.1.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/stable_ft-3.1.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/stable_ft-3.1.0-cp314-abi3t-manylinux_2_28_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/stable_ft-3.1.0-cp314-abi3t-musllinux_1_2_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/stable_ft-3.1.0-cp314-abi3t-macosx_11_0_arm64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/stable_ft-3.1.0-cp314-abi3t-macosx_10_13_x86_64.whl" },\n'
        '    { url = "https://files.pythonhosted.org/stable_ft-3.1.0-cp314-abi3t-win_amd64.whl" },\n'
        "]\n",
        encoding="utf-8",
    )

    target = BuildTarget.resolve(target_spec, python_version="3.15t")
    assert detect_freethreaded_sdist_packages(project_dir, target) == ()


def test_detect_freethreaded_sdist_packages_flags_incompatible_wheels(tmp_path: Path) -> None:
    """Verify sdist-only, GIL-only, abi3, future abi3t, and wrong-platform wheels are flagged on 3.14t/3.15t."""
    project_dir = tmp_path / "ft_incompatible"
    project_dir.mkdir()
    (project_dir / "uv.lock").write_text(
        "version = 1\n\n"
        "[[package]]\n"
        'name = "pure-ok"\n'
        'version = "1.0.0"\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/pure_ok-1.0.0-py3-none-any.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "sdist-only"\n'
        'version = "0.4.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/sdist_only-0.4.0.tar.gz" }\n\n'
        "[[package]]\n"
        'name = "gil-cp315"\n'
        'version = "1.1.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/gil_cp315-1.1.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/gil_cp315-1.1.0-cp315-cp315-manylinux_2_28_x86_64.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "gil-abi3"\n'
        'version = "2.2.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/gil_abi3-2.2.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/gil_abi3-2.2.0-cp312-abi3-manylinux_2_28_x86_64.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "future-abi3t"\n'
        'version = "2.5.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/future_abi3t-2.5.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/future_abi3t-2.5.0-cp315-abi3t-manylinux_2_28_x86_64.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "mac-cli-bin"\n'
        'version = "1.0.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/mac_cli_bin-1.0.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/mac_cli_bin-1.0.0-py3-none-macosx_11_0_arm64.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "mac-only-ft"\n'
        'version = "3.3.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/mac_only_ft-3.3.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/mac_only_ft-3.3.0-cp315-cp315t-macosx_11_0_arm64.whl" },\n'
        "]\n\n"
        "[[package]]\n"
        'name = "linux-gnu-ft"\n'
        'version = "4.4.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/linux_gnu_ft-4.4.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/linux_gnu_ft-4.4.0-cp315-cp315t-manylinux_2_28_x86_64.whl" },\n'
        "]\n",
        encoding="utf-8",
    )

    linux_315t = BuildTarget.resolve("linux-x86_64", python_version="3.15t")
    assert detect_freethreaded_sdist_packages(project_dir, linux_315t) == (
        "gil-abi3==2.2.0",
        "gil-cp315==1.1.0",
        "mac-cli-bin==1.0.0",
        "mac-only-ft==3.3.0",
        "sdist-only==0.4.0",
    )

    linux_314t = BuildTarget.resolve("linux-x86_64", python_version="3.14t")
    assert detect_freethreaded_sdist_packages(project_dir, linux_314t) == (
        "future-abi3t==2.5.0",
        "gil-abi3==2.2.0",
        "gil-cp315==1.1.0",
        "linux-gnu-ft==4.4.0",
        "mac-cli-bin==1.0.0",
        "mac-only-ft==3.3.0",
        "sdist-only==0.4.0",
    )

    linux_musl_315t = BuildTarget.resolve("linux-x86_64-musl", python_version="3.15t")
    assert "linux-gnu-ft==4.4.0" in detect_freethreaded_sdist_packages(project_dir, linux_musl_315t)

    mac_arm_315t = BuildTarget.resolve("darwin-aarch64", python_version="3.15t")
    assert "mac-cli-bin==1.0.0" not in detect_freethreaded_sdist_packages(project_dir, mac_arm_315t)


@pytest.mark.parametrize("gil_version", ["3.12", "3.15"])
def test_detect_freethreaded_sdist_packages_skips_gil_targets(tmp_path: Path, gil_version: str) -> None:
    """Verify GIL-enabled Python targets skip free-threaded sdist warnings."""
    project_dir = tmp_path / "gil_skip"
    project_dir.mkdir()
    (project_dir / "uv.lock").write_text(
        "version = 1\n\n"
        "[[package]]\n"
        'name = "sdist-only"\n'
        'version = "0.4.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/sdist_only-0.4.0.tar.gz" }\n',
        encoding="utf-8",
    )
    gil_target = BuildTarget.resolve("linux-x86_64", python_version=gil_version)
    assert detect_freethreaded_sdist_packages(project_dir, gil_target) == ()


def test_detect_freethreaded_sdist_packages_warns_on_corrupt_lockfile(tmp_path: Path) -> None:
    """Verify corrupt TOML lockfiles emit a UserWarning instead of failing silently."""
    project_dir = tmp_path / "corrupt_lock"
    project_dir.mkdir()
    (project_dir / "uv.lock").write_text("[[package\nbroken = [", encoding="utf-8")

    ft_target = BuildTarget.resolve("linux-x86_64", python_version="3.15t")
    with pytest.warns(UserWarning, match="Skipping unreadable lockfile"):
        assert detect_freethreaded_sdist_packages(project_dir, ft_target) == ()


def test_detect_freethreaded_sdist_packages_pylock_toml(tmp_path: Path) -> None:
    """Verify PEP 751 pylock.toml detection matches uv.lock behavior."""
    project_dir = tmp_path / "pylock_project"
    project_dir.mkdir()
    (project_dir / "pylock.toml").write_text(
        'lock-version = "1.0"\n\n'
        "[[packages]]\n"
        'name = "pure-pkg"\n'
        'version = "1.0.0"\n'
        "wheels = [\n"
        '    { name = "pure_pkg-1.0.0-py3-none-any.whl" },\n'
        "]\n\n"
        "[[packages]]\n"
        'name = "ft-ready"\n'
        'version = "2.0.0"\n'
        "wheels = [\n"
        '    { filename = "ft_ready-2.0.0-cp315-cp315t-manylinux_2_28_aarch64.whl" },\n'
        "]\n\n"
        "[[packages]]\n"
        'name = "legacy-c-ext"\n'
        'version = "0.9.1"\n'
        'sdist = { name = "legacy_c_ext-0.9.1.tar.gz" }\n'
        "wheels = [\n"
        '    { name = "legacy_c_ext-0.9.1-cp312-abi3-manylinux_2_28_aarch64.whl" },\n'
        "]\n\n"
        "[[packages]]\n"
        'name = "unversioned-sdist"\n'
        'sdist = { name = "unversioned_sdist.tar.gz" }\n',
        encoding="utf-8",
    )

    target = BuildTarget.resolve("linux-aarch64", python_version="3.15t")
    assert detect_freethreaded_sdist_packages(project_dir, target) == (
        "legacy-c-ext==0.9.1",
        "unversioned-sdist",
    )
    assert (
        detect_freethreaded_sdist_packages(project_dir, BuildTarget.resolve("linux-aarch64", python_version="3.15"))
        == ()
    )


def test_standalone_builder_and_cli_freethreaded_sdist_warning(tmp_path: Path) -> None:
    """Verify StandaloneBuilder warns and records manifest warnings, and CLI prints warning with exit code 0."""
    project_dir = tmp_path / "ft_cli_app"
    (project_dir / "app").mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "ft-cli-app"\nversion = "0.1.0"\n')
    (project_dir / "app" / "__init__.py").write_text('"""FT test app."""\n')
    (project_dir / "app" / "main.py").write_text('"""Entrypoint."""\ndef run() -> int:\n    return 0\n')
    (project_dir / "uv.lock").write_text(
        "version = 1\n\n"
        "[[package]]\n"
        'name = "c-ext-sdist"\n'
        'version = "1.5.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/c_ext_sdist-1.5.0.tar.gz" }\n\n'
        "[[package]]\n"
        'name = "gil-only-ext"\n'
        'version = "2.1.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/gil_only_ext-2.1.0.tar.gz" }\n'
        "wheels = [\n"
        '    { url = "https://files.pythonhosted.org/gil_only_ext-2.1.0-cp315-cp315-manylinux_2_28_x86_64.whl" },\n'
        "]\n",
        encoding="utf-8",
    )

    ft_target = BuildTarget.resolve("linux-x86_64", python_version="3.15t")
    ft_dist = tmp_path / "dist_ft"
    with pytest.warns(UserWarning, match="c-ext-sdist==1.5.0.*gil-only-ext==2.1.0") as recorded:
        StandaloneBuilder(project_dir=project_dir, target=ft_target, entrypoint="app.main:run").build(ft_dist)
    assert any("Py_MOD_GIL_NOT_USED" in str(item.message) and "3.15t" in str(item.message) for item in recorded)
    assert recorded[0].filename == __file__

    for manifest_name in ("manifest.json", "build-manifest.json"):
        manifest = decode_json((ft_dist / manifest_name).read_bytes())
        assert manifest["freethreaded_sdist_warnings"] == ["c-ext-sdist==1.5.0", "gil-only-ext==2.1.0"]

    gil_target = BuildTarget.resolve("linux-x86_64", python_version="3.15")
    gil_dist = tmp_path / "dist_gil"
    with warnings.catch_warnings(record=True) as gil_warnings:
        warnings.simplefilter("always")
        StandaloneBuilder(project_dir=project_dir, target=gil_target, entrypoint="app.main:run").build(gil_dist)
    assert not any(issubclass(item.category, UserWarning) for item in gil_warnings)
    gil_manifest = decode_json((gil_dist / "manifest.json").read_bytes())
    assert "freethreaded_sdist_warnings" not in gil_manifest

    runner = CliRunner()
    cli_ft_dist = tmp_path / "cli_dist_ft"
    with warnings.catch_warnings(record=True) as cli_warnings:
        warnings.simplefilter("always")
        cli_result = runner.invoke(
            build_command,
            [
                "--project-dir",
                str(project_dir),
                "--standalone",
                "--target",
                "linux-x86_64",
                "--python-version",
                "3.15t",
                "--entrypoint",
                "app.main:run",
                "--output",
                str(cli_ft_dist),
            ],
        )
    assert cli_result.exit_code == 0, cli_result.output
    assert not any(issubclass(item.category, UserWarning) for item in cli_warnings)
    assert "c-ext-sdist==1.5.0" in cli_result.output
    assert "gil-only-ext==2.1.0" in cli_result.output
    assert "3.15t" in cli_result.output
    assert "Py_MOD_GIL_NOT_USED" in cli_result.output
    cli_manifest = decode_json((cli_ft_dist / "manifest.json").read_bytes())
    assert cli_manifest["freethreaded_sdist_warnings"] == ["c-ext-sdist==1.5.0", "gil-only-ext==2.1.0"]

    cli_gil_dist = tmp_path / "cli_dist_gil"
    cli_gil_result = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--target",
            "linux-x86_64",
            "--python-version",
            "3.15",
            "--entrypoint",
            "app.main:run",
            "--output",
            str(cli_gil_dist),
        ],
    )
    assert cli_gil_result.exit_code == 0, cli_gil_result.output
    assert "c-ext-sdist==1.5.0" not in cli_gil_result.output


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
