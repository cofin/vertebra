"""Unit tests for OnefileBuilder, StandaloneBuilder, BuildTarget, vacpack packaging, and vtb build flags."""

import io
import os
import subprocess
import sys
import tarfile
import warnings
from pathlib import Path
from typing import Any, Literal

import pytest
import vacpack
from click.testing import CliRunner

import vertebra.build.packaging.onefile as onefile_mod
from vertebra.agent.mcp.skills import FilesystemSkillSource, MCPSkillsConfig, SkillCatalog
from vertebra.build.packaging import (
    ONEFILE_MAGIC,
    ONEFILE_TRAILER_SIZE,
    SUPPORTED_PYTHON_VERSIONS,
    BuildTarget,
    OnefileBuilder,
    OnefileConfig,
    OnefileResult,
    StandaloneBuilder,
)
from vertebra.build.packaging import plugin as plugin_mod
from vertebra.build.packaging import standalone as standalone_mod
from vertebra.build.packaging.standalone import detect_freethreaded_sdist_packages
from vertebra.build.typecheck import sha256_file
from vertebra.cli import cli
from vertebra.cli.build import build as build_command
from vertebra.typing import MissingDependencyError
from vertebra.utils.serializers import decode_json

_REPO_ROOT = Path(__file__).resolve().parents[6]


def _payload_tree(root: Path, files: dict[str, bytes]) -> Path:
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return root


def _stub_runtime_archive(archive_path: Path, *, target: BuildTarget) -> Path:
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    wrapper = b"MZfake" if target.os_name == "windows" else f'#!/bin/sh\nexec {sys.executable!r} "$@"\n'.encode()
    with tarfile.open(archive_path, "w:gz") as tar:
        info = tarfile.TarInfo(name=py_rel)
        info.size = len(wrapper)
        info.mode = 0o755
        tar.addfile(info, io.BytesIO(wrapper))
        sp_rel = (
            "python/Lib/site-packages/.keep"
            if target.os_name == "windows"
            else f"python/lib/python{target.python_version}/site-packages/.keep"
        )
        sp_info = tarfile.TarInfo(name=sp_rel)
        sp_info.size = 0
        tar.addfile(sp_info, io.BytesIO(b""))
    return archive_path


def _add_host_python_shim(staged: Path, target: BuildTarget) -> None:
    if target.os_name == "windows":
        return
    py_bin = staged / "python" / "bin" / "python3"
    py_bin.parent.mkdir(parents=True, exist_ok=True)
    py_bin.write_text(f'#!/bin/sh\nexec {sys.executable!r} "$@"\n', encoding="utf-8")
    py_bin.chmod(0o755)


def _stub_dist_dir(tmp_path: Path, target: BuildTarget, extra_files: dict[str, bytes] | None = None) -> Path:
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    files: dict[str, bytes] = {
        "__main__.py": b"raise SystemExit(0)\n",
        py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
    }
    if extra_files:
        files.update(extra_files)
    return _payload_tree(tmp_path / "dist", files)


def _exe_suffix(target: BuildTarget) -> str:
    return ".exe" if target.os_name == "windows" else ""


def _onefile_result(builder: OnefileBuilder, output_path: Path | None, *, name: str = "proj") -> OnefileResult:
    return OnefileResult(
        name=name,
        target=builder.target,
        output_path=output_path,
        output_sha256="test-token-placeholder",
        archive_path=builder._config.archive,
        archive_sha256=None,
        directory_path=builder._config.directory,
        signature_path=None,
        signed=False,
        warnings=(),
    )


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


def _raise_missing_vacpack(
    module_name: str,
    *,
    package: str | None = None,
    extra: str | None = None,
    install_package: str | None = None,
) -> object:
    _ = module_name
    raise MissingDependencyError(package or "vertebra-server[pack]", install_package=install_package, extra=extra)


def _make_simple_project(root: Path, *, name: str | None = None, version: str = "0.1.0") -> Path:
    root.mkdir(parents=True, exist_ok=True)
    if name is not None:
        (root / "pyproject.toml").write_text(
            f'[project]\nname = "{name}"\nversion = "{version}"\n',
            encoding="utf-8",
        )
    (root / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
    return root


def _cache_env(cache_home: Path) -> dict[str, str]:
    env = dict(os.environ)
    env["XDG_CACHE_HOME"] = str(cache_home)
    env["VACPACK_CACHE_DIR"] = str(cache_home)
    return env


def test_onefile_magic_and_constructor_validation(tmp_path: Path) -> None:
    """Verify VACPCK01 constants and constructor validation for dist_dir vs project_dir."""
    assert ONEFILE_MAGIC == b"VACPCK01"
    assert ONEFILE_TRAILER_SIZE == 48

    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n"})
    project = tmp_path / "project"
    project.mkdir()
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")

    with pytest.raises(ValueError, match="either dist_dir or project_dir, not both"):
        OnefileBuilder(dist_dir=dist, project_dir=project, target=target)
    with pytest.raises(ValueError, match="requires either dist_dir or project_dir"):
        OnefileBuilder(target=target)
    with pytest.raises(ValueError, match="Standalone distribution folder not found"):
        OnefileBuilder(dist_dir=tmp_path / "missing", target=target)
    with pytest.raises(ValueError, match="Project directory not found"):
        OnefileBuilder(project_dir=tmp_path / "missing-proj", target=target)


def test_onefile_missing_pack_extra_raises_and_cli_prints_hint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing vacpack raises MissingDependencyError(extra='pack') and vtb build prints install hint."""
    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n"})
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    monkeypatch.setattr(onefile_mod, "ensure_module", _raise_missing_vacpack)

    with pytest.raises(MissingDependencyError, match=r"vertebra-server\[pack\]"):
        OnefileBuilder(dist, target).build(tmp_path / "out-bin")

    project = _make_simple_project(tmp_path / "proj")
    res = CliRunner().invoke(
        build_command,
        ["--project-dir", str(project), "--onefile", "--output", str(tmp_path / "cli-bin")],
    )
    assert res.exit_code != 0
    assert "vertebra-server[pack]" in res.output


def test_onefile_cli_accepts_vacpack_02_flags_and_validates_conflicts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb build forwards all vacpack 0.2.0 options into OnefileConfig and preserves defaults."""
    captured: list[OnefileConfig] = []
    project = _make_simple_project(tmp_path / "proj")
    lockfile = project / "uv.lock"
    lockfile.write_text("version = 1\n", encoding="utf-8")
    cache_dir = tmp_path / "vacpack-cache"

    def _capture_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        captured.append(self._config)
        return _onefile_result(self, output_path)

    monkeypatch.setattr(OnefileBuilder, "pack", _capture_pack)
    runner = CliRunner()

    first = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project),
            "--onefile",
            "--compression",
            "zstd",
            "--compression-level",
            "3",
            "--python-size",
            "minimal",
            "--min-macos",
            "13.0",
            "--no-lock",
            "--extra",
            "a",
            "--extra",
            "b",
            "--group",
            "dev",
            "--cache-dir",
            str(cache_dir),
            "--output",
            str(tmp_path / "out-first"),
        ],
    )
    assert first.exit_code == 0, first.output

    second = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project),
            "--onefile",
            "--lockfile",
            str(lockfile),
            "--all-extras",
            "--output",
            str(tmp_path / "out-second"),
        ],
    )
    assert second.exit_code == 0, second.output

    assert len(captured) == 2
    assert captured[0].compression == "zstd"
    assert captured[0].compression_level == 3
    assert captured[0].python_size == "minimal"
    assert captured[0].min_macos_version == "13.0"
    assert captured[0].no_lock is True
    assert captured[0].lockfile is None
    assert captured[0].extras == ("a", "b")
    assert captured[0].all_extras is False
    assert captured[0].groups == ("dev",)
    assert captured[0].cache_dir == cache_dir

    assert captured[1].lockfile == lockfile
    assert captured[1].no_lock is False
    assert captured[1].all_extras is True
    assert captured[1].extras == ()
    assert captured[1].compression is None
    assert captured[1].compression_level is None
    assert captured[1].python_size is None
    assert captured[1].min_macos_version is None
    assert captured[1].groups == ()
    assert captured[1].cache_dir is None


@pytest.mark.parametrize(
    ("extra_args", "expected_message"),
    [
        (["--onefile", "--lockfile", "{lockfile}", "--no-lock"], "Cannot combine lockfile and no_lock"),
        (["--onefile", "--extra", "a", "--all-extras"], "Cannot combine extras and all_extras"),
        (["--onefile", "--compression", "gzip", "--compression-level", "10"], "1 and 9"),
        (["--onefile", "--compression", "zstd", "--compression-level", "0"], "1 and 19"),
        (["--onefile", "--compression", "zstd", "--compression-level", "20"], "1 and 19"),
        (["--onefile", "--min-macos", "13"], "Invalid min_macos_version"),
        (["--compression", "zstd"], "require --onefile, --tauri-sidecar, or --archive"),
        (["--target", "static", "--compression", "zstd"], "require --onefile, --tauri-sidecar, or --archive"),
    ],
)
def test_onefile_cli_rejects_invalid_vacpack_02_flags(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    extra_args: list[str],
    expected_message: str,
) -> None:
    """Conflicting, out-of-range, or mis-scoped vacpack 0.2.0 flags fail before packing."""
    project = _make_simple_project(tmp_path / "proj")
    lockfile = project / "uv.lock"
    lockfile.write_text("version = 1\n", encoding="utf-8")

    def _fail_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        raise AssertionError("OnefileBuilder.pack must not be invoked on invalid CLI options")

    monkeypatch.setattr(OnefileBuilder, "pack", _fail_pack)
    formatted_args = [arg.format(lockfile=lockfile) for arg in extra_args]
    res = CliRunner().invoke(build_command, ["--project-dir", str(project), *formatted_args])
    assert res.exit_code != 0
    assert expected_message in res.output


def test_onefile_payload_is_deterministic_and_supports_archive_output(tmp_path: Path) -> None:
    """Two vacpack onefile builds of one tree produce byte-identical executables and archives."""
    target = BuildTarget.detect_host(python_version="3.12")
    dist = _stub_dist_dir(tmp_path, target, {"pkg/data.txt": b"x" * 5000})
    suffix = _exe_suffix(target)
    first_res = OnefileBuilder.from_config(
        OnefileConfig(dist_dir=dist, target=target, archive=tmp_path / "first.tar.gz", sign_mode="none")
    ).pack(tmp_path / f"first{suffix}")
    second_res = OnefileBuilder.from_config(
        OnefileConfig(dist_dir=dist, target=target, archive=tmp_path / "second.tar.gz", sign_mode="none")
    ).pack(tmp_path / f"second{suffix}")

    assert first_res.output_path is not None and second_res.output_path is not None
    assert first_res.archive_path is not None and second_res.archive_path is not None
    assert first_res.output_path.read_bytes() == second_res.output_path.read_bytes()
    assert first_res.archive_path.read_bytes() == second_res.archive_path.read_bytes()
    assert first_res.output_sha256 == second_res.output_sha256


def test_onefile_inspect_trailer_and_extract_avoid_read_bytes_and_reject_corruption(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """inspect_trailer and extract_to stream-hash VACPCK01 trailers without calling Path.read_bytes."""
    target = BuildTarget.detect_host(python_version="3.12")
    dist = _stub_dist_dir(tmp_path, target, {"__main__.py": b"print('ok')\n", "data.bin": b"a" * 150_000})
    binary = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode="none")).build(
        tmp_path / f"app-bin{_exe_suffix(target)}"
    )
    meta_before = OnefileBuilder.inspect_trailer(binary)
    original_bytes = binary.read_bytes()

    truncated = tmp_path / "truncated-bin"
    truncated.write_bytes(b"short")
    magic_offset = original_bytes.rfind(ONEFILE_MAGIC)
    assert magic_offset >= 0
    bad_magic = tmp_path / "bad-magic-bin"
    bad_magic.write_bytes(
        original_bytes[:magic_offset] + b"BADMAGIC" + original_bytes[magic_offset + len(ONEFILE_MAGIC) :]
    )
    tampered = tmp_path / "tampered-bin"
    tampered_buf = bytearray(original_bytes)
    tampered_buf[int(meta_before["payload_offset"]) + 16] ^= 0xFF
    tampered.write_bytes(bytes(tampered_buf))

    def _forbid_read_bytes(self: Path) -> bytes:
        raise AssertionError(f"Path.read_bytes() must not be called on {self}")

    monkeypatch.setattr(Path, "read_bytes", _forbid_read_bytes)

    meta = OnefileBuilder.inspect_trailer(binary)
    assert meta["payload_size"] > 0
    assert meta["launcher_size"] > 0
    assert len(str(meta["sha256"])) == 64

    extracted = tmp_path / "extracted"
    OnefileBuilder.extract_to(binary, extracted)
    assert (extracted / "__main__.py").is_file()
    assert (extracted / "data.bin").is_file()

    with pytest.raises(ValueError, match="too small"):
        OnefileBuilder.inspect_trailer(truncated)
    with pytest.raises(ValueError, match="VACPCK01"):
        OnefileBuilder.inspect_trailer(bad_magic)
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        OnefileBuilder.inspect_trailer(tampered)


def test_onefile_atomic_replace_preserves_existing_output_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Failed atomic replace preserves pre-existing binary and leaves no temporary files behind."""
    target = BuildTarget.detect_host(python_version="3.12")
    dist = _stub_dist_dir(tmp_path, target)
    builder = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode="none"))
    out = tmp_path / f"atomic-bin{_exe_suffix(target)}"
    builder.build(out)
    previous_bytes = out.read_bytes()

    def _failing_replace(self: Path, target_path: str | os.PathLike[str]) -> Path:
        _ = (self, target_path)
        raise OSError("simulated replace failure")

    monkeypatch.setattr(Path, "replace", _failing_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        builder.build(out)
    assert out.read_bytes() == previous_bytes
    assert not list(tmp_path.glob(f".{out.name}.*.tmp"))


def test_onefile_merges_pyproject_tool_vacpack_settings(tmp_path: Path) -> None:
    """OnefileBuilder merges [tool.vacpack] 0.2.0 settings with explicit OnefileConfig overrides."""
    target = BuildTarget.detect_host(python_version="3.12")
    runtime_tar = _stub_runtime_archive(tmp_path / "runtime.tar.gz", target=target)
    project = _make_simple_project(tmp_path / "vacpack_proj")
    lock_file = project / "uv.lock"
    lock_file.write_text("version = 1\n", encoding="utf-8")
    (project / "pyproject.toml").write_text(
        '[project]\nname = "demo-merged"\nversion = "0.1.0"\n'
        'dependencies = ["ignored-when-lockfile-set"]\n\n'
        "[tool.vacpack]\n"
        'env_prefix = "CUSTOM_APP"\n'
        'extra_env = { FEATURE_FLAG = "1" }\n'
        "verify_compat = false\n"
        'compression = "zstd"\n'
        "compression_level = 15\n"
        'lockfile = "uv.lock"\n'
        'extras = ["fast"]\n'
        'groups = ["prod"]\n'
        'cache_dir = ".vp-cache"\n'
        'installer = "uv"\n'
        'builder = "hatch"\n'
        'min_macos_version = "14.0"\n\n'
        "[tool.vacpack.python]\n"
        'size = "minimal"\n\n'
        "[tool.vacpack.sign]\n"
        'command = ["echo", "{file}"]\n'
        "sign_inner_pe = true\n"
        'notary_keychain = "test-keychain"\n',
        encoding="utf-8",
    )

    vac_target = vacpack.resolve_target(target.rust_triple)
    preserved_cfg, _ = OnefileBuilder.from_config(
        OnefileConfig(
            project_dir=project,
            target=target,
            entrypoint="app:run",
            entry_kind="command",
            runtime_archive=runtime_tar,
            offline=True,
        )
    )._build_project_pack_config(vacpack, vac_target, None)
    assert preserved_cfg.compression == "zstd"
    assert preserved_cfg.compression_level == 15
    assert preserved_cfg.python.size == "minimal"
    assert preserved_cfg.python.cache_dir is None
    assert preserved_cfg.lockfile == lock_file.resolve()
    assert preserved_cfg.no_lock is False
    assert preserved_cfg.packages == ()
    assert preserved_cfg.extras == ("fast",)
    assert preserved_cfg.all_extras is False
    assert preserved_cfg.groups == ("prod",)
    assert preserved_cfg.cache_dir == (project / ".vp-cache").resolve()
    assert preserved_cfg.installer == "uv"
    assert preserved_cfg.builder == "hatch"
    assert preserved_cfg.min_macos_version == (14, 0)
    assert preserved_cfg.sign.command == ("echo", "{file}")
    assert preserved_cfg.sign.sign_inner_pe is True
    assert preserved_cfg.sign.notary_keychain == (project / "test-keychain").resolve()

    override_cache = tmp_path / "override-cache"
    override_cfg, _ = OnefileBuilder.from_config(
        OnefileConfig(
            project_dir=project,
            target=target,
            entrypoint="app:run",
            entry_kind="command",
            runtime_archive=runtime_tar,
            offline=True,
            sign_mode="none",
            compression="gzip",
            python_size="standard",
            no_lock=True,
            all_extras=True,
            groups=("ops",),
            cache_dir=override_cache,
            min_macos_version="15.1",
        )
    )._build_project_pack_config(vacpack, vac_target, None)
    assert override_cfg.compression == "gzip"
    assert override_cfg.compression_level is None
    assert override_cfg.python.size == "standard"
    assert override_cfg.python.cache_dir is None
    assert override_cfg.lockfile is None
    assert override_cfg.no_lock is True
    assert override_cfg.extras == ()
    assert override_cfg.all_extras is True
    assert override_cfg.groups == ("ops",)
    assert override_cfg.cache_dir == override_cache.resolve()
    assert override_cfg.min_macos_version == (15, 1)
    assert override_cfg.sign.mode == "none"
    assert override_cfg.sign.command == ("echo", "{file}")
    assert override_cfg.sign.sign_inner_pe is True
    assert override_cfg.sign.notary_keychain == (project / "test-keychain").resolve()

    (project / "pyproject.toml").write_text(
        '[project]\nname = "demo-merged"\nversion = "0.1.0"\n\n'
        "[tool.vacpack]\n"
        'env_prefix = "CUSTOM_APP"\n'
        'extra_env = { FEATURE_FLAG = "1" }\n'
        "verify_compat = false\n"
        'compression = "zstd"\n'
        "compression_level = 3\n",
        encoding="utf-8",
    )
    out = tmp_path / f"demo-merged-bin{_exe_suffix(target)}"
    result = OnefileBuilder.from_config(
        OnefileConfig(
            project_dir=project,
            target=target,
            entrypoint="app:run",
            entry_kind="command",
            runtime_archive=runtime_tar,
            offline=True,
            sign_mode="none",
        )
    ).pack(out)
    assert result.output_path is not None and result.output_path.is_file()
    meta = OnefileBuilder.inspect_trailer(result.output_path)
    assert meta["config"].app_name == "demo-merged"
    assert meta["config"].env_prefix == "CUSTOM_APP"
    env_map = dict(meta["config"].extra_env)
    assert env_map["FEATURE_FLAG"] == "1"
    assert env_map["VERTEBRA_APP"] == "app:run"
    assert any("Compatibility checks were skipped" in w for w in result.warnings)


def test_onefile_verify_signature_reports_status(tmp_path: Path) -> None:
    """OnefileBuilder.verify_signature delegates to vacpack.ArtifactSigner.verify."""
    target = BuildTarget.detect_host(python_version="3.12")
    dist = _stub_dist_dir(tmp_path, target)
    sign_mode: Literal["auto", "none"] = "auto" if target.os_name == "darwin" else "none"
    out = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode=sign_mode)).build(
        tmp_path / f"host-bin{_exe_suffix(target)}"
    )
    report = OnefileBuilder.verify_signature(out, target)
    assert report.target_os == target.os_name
    if target.os_name == "darwin":
        assert report.signed is True
        assert report.verified is True
    else:
        assert report.signed is False


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"lockfile": Path("uv.lock"), "no_lock": True}, "Cannot combine lockfile and no_lock"),
        ({"extras": ("fast",), "all_extras": True}, "Cannot combine extras and all_extras"),
        ({"compression": "gzip", "compression_level": 0}, "gzip compression_level must be between 1 and 9"),
        ({"compression": "gzip", "compression_level": 10}, "gzip compression_level must be between 1 and 9"),
        ({"compression": "zstd", "compression_level": 0}, "compression_level must be between 1 and 19"),
        ({"compression": "zstd", "compression_level": 20}, "compression_level must be between 1 and 19"),
        ({"compression": None, "compression_level": 0}, "compression_level must be between 1 and 19"),
        ({"compression": None, "compression_level": 20}, "compression_level must be between 1 and 19"),
        ({"compression": "zstd", "compression_level": True}, "compression_level must be an integer, not bool"),
        ({"min_macos_version": "13"}, "Invalid min_macos_version"),
        ({"min_macos_version": "abc"}, "Invalid min_macos_version"),
        ({"min_macos_version": "13.0.1"}, "Invalid min_macos_version"),
        ({"min_macos_version": "-1.0"}, "Invalid min_macos_version"),
        ({"min_macos_version": "13."}, "Invalid min_macos_version"),
    ],
)
def test_onefile_config_boundary_validation(tmp_path: Path, overrides: dict[str, Any], match: str) -> None:
    """OnefileBuilder rejects invalid vacpack 0.2.0 config combinations and bounds."""
    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n"})
    target = BuildTarget.detect_host(python_version="3.12")
    with pytest.raises(ValueError, match=match):
        OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, **overrides))


def test_onefile_extract_to_handles_zstd_without_read_bytes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OnefileBuilder.extract_to sniffs zstd magic with open() and extracts payload.tar.zst."""
    target = BuildTarget.detect_host(python_version="3.12")
    dist = _stub_dist_dir(tmp_path, target, {"__main__.py": b"print('zstd-ok')\n", "payload.txt": b"z" * 4096})
    binary = OnefileBuilder.from_config(
        OnefileConfig(dist_dir=dist, target=target, compression="zstd", compression_level=3, sign_mode="none")
    ).build(tmp_path / f"zstd-bin{_exe_suffix(target)}")

    seen_archives: list[tuple[str, bytes]] = []
    real_extract = vacpack.ArchiveExtractor.extract

    def _spy_extract(archive_path: Path, dest_dir: Path) -> None:
        with archive_path.open("rb") as stream:
            seen_archives.append((archive_path.name, stream.read(4)))
        real_extract(archive_path, dest_dir)

    def _forbid_read_bytes(self: Path) -> bytes:
        raise AssertionError(f"Path.read_bytes() must not be called on {self}")

    monkeypatch.setattr(vacpack.ArchiveExtractor, "extract", _spy_extract)
    monkeypatch.setattr(Path, "read_bytes", _forbid_read_bytes)

    extracted = tmp_path / "zstd-extracted"
    OnefileBuilder.extract_to(binary, extracted)
    assert seen_archives == [("payload.tar.zst", b"\x28\xb5\x2f\xfd")]
    assert (extracted / "__main__.py").is_file()
    assert (extracted / "payload.txt").is_file()


def test_onefile_download_resolves_aliases_rejects_empty_and_wraps_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OnefileBuilder.download resolves target aliases, rejects empty targets, and wraps VacpackError."""
    with pytest.raises(ValueError, match="At least one target is required"):
        OnefileBuilder.download([])

    recorded: list[tuple[Any, bool]] = []

    def _fake_download(self: vacpack.Packer, *, include_python: bool = False) -> dict[str, Any]:
        cfg = self._config
        assert isinstance(cfg.target, vacpack.TargetSpec)
        recorded.append((cfg, include_python))
        return {"target": cfg.target.target_triple, "include_python": include_python}

    monkeypatch.setattr(vacpack.Packer, "download", _fake_download)

    cache_dir = tmp_path / "cache"
    results = OnefileBuilder.download(
        ["linux-x86_64", BuildTarget.resolve("darwin-arm64", python_version="3.13")],
        python_version="3.12",
        python_size="minimal",
        cache_dir=cache_dir,
        include_launchers=False,
        include_python=True,
        refresh=True,
    )
    assert len(results) == 2
    first_cfg, first_py = recorded[0]
    second_cfg, second_py = recorded[1]
    assert first_cfg.target.target_triple == "x86_64-unknown-linux-gnu"
    assert first_cfg.python.version == "3.12"
    assert first_cfg.python.size == "minimal"
    assert first_cfg.python.refresh is True
    assert first_cfg.cache_dir == cache_dir.resolve()
    assert first_cfg.output is None
    assert vacpack.Packer._resolve_output_target(first_cfg, first_cfg.target) is None
    assert first_py is True
    assert second_cfg.target.target_triple == "aarch64-apple-darwin"
    assert second_cfg.python.version == "3.13"
    assert second_py is True

    def _failing_download(self: vacpack.Packer, *, include_python: bool = False) -> None:
        _ = (self, include_python)
        raise vacpack.VacpackError("simulated download failure")

    monkeypatch.setattr(vacpack.Packer, "download", _failing_download)
    with pytest.raises(ValueError, match="simulated download failure"):
        OnefileBuilder.download("linux-x86_64")


def test_onefile_infers_zstd_compression_for_tar_zst_archive(tmp_path: Path) -> None:
    """Passing a .tar.zst archive without explicit compression infers zstd in both dist_dir and project modes."""
    target = BuildTarget.detect_host(python_version="3.12")
    dist = _stub_dist_dir(tmp_path, target)
    archive_out = tmp_path / "dist-app.tar.zst"
    result = OnefileBuilder.from_config(
        OnefileConfig(dist_dir=dist, target=target, archive=archive_out, sign_mode="none")
    ).pack()
    assert result.archive_path == archive_out
    with archive_out.open("rb") as stream:
        assert stream.read(4) == b"\x28\xb5\x2f\xfd"

    project = _make_simple_project(tmp_path / "proj", name="zst-proj", version="1.0.0")
    proj_archive = tmp_path / "proj-app.tar.zst"
    builder = OnefileBuilder.from_config(
        OnefileConfig(project_dir=project, target=target, archive=proj_archive, sign_mode="none")
    )
    pack_cfg, _ = builder._build_project_pack_config(vacpack, vacpack.resolve_target(target.rust_triple), None)
    assert pack_cfg.compression == "zstd"
    assert pack_cfg.archive == proj_archive


@pytest.mark.parametrize(
    "alias",
    ["darwin-universal", "macos-universal", "universal-apple-darwin", "universal2-apple-darwin"],
)
def test_build_target_resolves_universal_macos(alias: str) -> None:
    """Universal macOS aliases resolve to universal-apple-darwin, expand to both arches, and map to vacpack."""
    resolved = BuildTarget.resolve(alias, python_version="3.13")
    assert resolved.os_name == "darwin"
    assert resolved.arch == "universal"
    assert resolved.rust_triple == "universal-apple-darwin"
    assert resolved.is_universal is True
    assert [t.rust_triple for t in resolved.expand()] == ["aarch64-apple-darwin", "x86_64-apple-darwin"]
    assert resolved.to_vacpack_target() == vacpack.TargetSpec.universal_darwin()
    assert OnefileBuilder.tauri_sidecar_filename("demo", resolved) == "demo-universal-apple-darwin"
    with pytest.raises(ValueError, match="multiple architectures"):
        _ = resolved.pbs_archive_name
    with pytest.raises(ValueError, match="multiple architectures"):
        _ = resolved.pbs_url


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"entry_kind": "auto"}, "explicit entry_kind"),
        ({"entry_kind": "server", "runtime_archive": Path("py.tar.gz")}, "runtime_archive"),
        ({"entry_kind": "server", "server_binary": Path("srv")}, "server_binary"),
        ({"entry_kind": "server", "archive": Path("out.tar.gz")}, "archive"),
        ({"entry_kind": "server", "directory": Path("staged")}, "directory"),
        ({"entry_kind": "server", "custom_launcher": Path("launcher")}, "custom_launcher"),
    ],
)
def test_universal_macos_rejects_single_arch_options(
    tmp_path: Path,
    overrides: dict[str, Any],
    match: str,
) -> None:
    """Universal macOS onefile config rejects auto entry_kind and single-architecture options."""
    project = tmp_path / "proj"
    project.mkdir()
    target = BuildTarget.resolve("darwin-universal")
    with pytest.raises(ValueError, match=match):
        OnefileBuilder.from_config(OnefileConfig(project_dir=project, target=target, **overrides))

    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n"})
    with pytest.raises(ValueError, match="dist_dir"):
        OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, entry_kind="server"))


def test_universal_macos_pack_and_download_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Universal target builds configure TargetSpec.universal_darwin, defer per-arch pins, and expand downloads."""
    project = _make_simple_project(tmp_path / "proj", name="demo-uni", version="1.0.0")
    target = BuildTarget.resolve("darwin-universal")
    builder = OnefileBuilder.from_config(OnefileConfig(project_dir=project, target=target, entry_kind="command"))
    pack_cfg, plugin = builder._build_project_pack_config(
        vacpack,
        vacpack.TargetSpec.universal_darwin(),
        tmp_path / "demo-uni",
    )
    assert pack_cfg.target == vacpack.TargetSpec.universal_darwin()
    assert pack_cfg.python.url is None
    assert plugin.stage_target_python is True

    downloaded: list[str] = []

    def _fake_download(self: vacpack.Packer, *, include_python: bool = False) -> dict[str, Any]:
        _ = include_python
        assert isinstance(self._config.target, vacpack.TargetSpec)
        downloaded.append(self._config.target.target_triple)
        return {"target": self._config.target.target_triple}

    monkeypatch.setattr(vacpack.Packer, "download", _fake_download)
    results = OnefileBuilder.download(["darwin-universal", "darwin-arm64", "linux-x64"])
    assert len(results) == 3
    assert downloaded == ["aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu"]


def test_universal_macos_inspect_and_extract_forward_arch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """inspect_trailer and extract_to forward the optional arch selector to vacpack.TrailerCodec."""
    fake_bin = tmp_path / "demo-universal"
    fake_bin.write_bytes(b"bin")
    seen_verify: list[str | None] = []
    seen_extract: list[str | None] = []
    fake_info = vacpack.TrailerInfo(
        payload_offset=0,
        payload_size=4,
        sha256="0" * 64,
        launcher_size=0,
        config=vacpack.LaunchConfig(app_name="demo", python_script="__main__.py"),
    )

    def _fake_verify(path: Path, *, arch: str | None = None) -> vacpack.TrailerInfo:
        _ = path
        seen_verify.append(arch)
        return fake_info

    def _fake_extract(path: Path, destination: Path, *, arch: str | None = None) -> vacpack.TrailerInfo:
        _ = path
        seen_extract.append(arch)
        with tarfile.open(destination, "w:gz") as tar:
            info = tarfile.TarInfo(name="demo/hello.txt")
            data = b"hi"
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
        return fake_info

    monkeypatch.setattr(vacpack.TrailerCodec, "verify", staticmethod(_fake_verify))
    monkeypatch.setattr(vacpack.TrailerCodec, "extract_archive", staticmethod(_fake_extract))

    meta = OnefileBuilder.inspect_trailer(fake_bin, arch="arm64")
    assert meta["payload_size"] == 4
    out = OnefileBuilder.extract_to(fake_bin, tmp_path / "unpacked", arch="x86_64")
    assert (out / "hello.txt").read_bytes() == b"hi"
    assert seen_verify == ["arm64"]
    assert seen_extract == ["x86_64"]


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"runtimes": ("",)}, "Runtime name must not be empty"),
        ({"runtimes": ("   ",)}, "Runtime name must not be empty"),
        ({"runtimes": ("bun", "Bun")}, "Duplicate runtime specification"),
        ({"runtime_paths": (("", Path("bun")),)}, "Runtime name must not be empty"),
        ({"runtimes": ("bun",), "runtime_paths": (("bun", Path("bun")),)}, "Duplicate runtime specification"),
        ({"assets_cmd": ("",)}, "Asset build command must not be empty"),
        ({"assets_cmd": ("   ",)}, "Asset build command must not be empty"),
        ({"assets_cmd": ('""',)}, "Asset build command must not be empty"),
        ({"assets_cmd": ("''",)}, "Asset build command must not be empty"),
        ({"assets_cmd": ('echo "unterminated',)}, "No closing quotation"),
        ({"assets_mount": ((Path("dist"), ""),)}, "Invalid asset mount destination"),
        ({"assets_mount": ((Path("dist"), "/abs"),)}, "Invalid asset mount destination"),
        ({"assets_mount": ((Path("dist"), "bad\x00dest"),)}, "Invalid asset mount destination"),
        ({"assets_mount": ((Path("dist"), "../escape"),)}, "escapes bundle directory"),
        ({"assets_mount": ((Path("dist"), "a/../../escape"),)}, "escapes bundle directory"),
        ({"assets_mount": ((Path("dist"), "."),)}, "escapes bundle directory"),
        ({"assets_mount": ((Path("dist"), "bad:name"),)}, "escapes bundle directory"),
    ],
)
def test_onefile_config_validates_runtimes_and_assets(
    tmp_path: Path,
    overrides: dict[str, Any],
    match: str,
) -> None:
    """OnefileConfig rejects malformed runtime names, duplicates, empty commands, and unsafe mounts."""
    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n"})
    local_bun = tmp_path / "bun"
    local_bun.write_bytes(b"bun")
    if "runtime_paths" in overrides:
        overrides = {
            **overrides,
            "runtime_paths": tuple((name, local_bun) for name, _ in overrides["runtime_paths"]),
        }
    target = BuildTarget.detect_host(python_version="3.12")
    with pytest.raises(ValueError, match=match):
        OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, **overrides))


def test_onefile_config_rejects_missing_wheels_dir_and_runtime_path(tmp_path: Path) -> None:
    """OnefileConfig rejects nonexistent wheels_dir entries and runtime_paths."""
    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n"})
    target = BuildTarget.detect_host(python_version="3.12")
    with pytest.raises(ValueError, match="Wheels directory not found"):
        OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, wheels_dir=(tmp_path / "missing",)))
    with pytest.raises(ValueError, match="Runtime path not found for 'bun'"):
        OnefileBuilder.from_config(
            OnefileConfig(dist_dir=dist, target=target, runtime_paths=(("bun", tmp_path / "missing-bun"),))
        )


def test_onefile_merges_wheels_dir_runtimes_and_assets_with_cwd_default(tmp_path: Path) -> None:
    """Project mode merges repeatable wheels_dir, runtimes, and assets and defaults AssetConfig.cwd to project_root."""
    target = BuildTarget.detect_host(python_version="3.12")
    vac_target = vacpack.resolve_target(target.rust_triple)
    project = _make_simple_project(tmp_path / "proj")
    wheels_a = tmp_path / "wheels-a"
    wheels_b = tmp_path / "wheels-b"
    wheels_a.mkdir()
    wheels_b.mkdir()
    local_node = tmp_path / "node-bin"
    local_node.write_bytes(b"node")
    (project / "pyproject.toml").write_text(
        '[project]\nname = "demo-assets"\nversion = "0.1.0"\n\n'
        "[[tool.vacpack.runtimes]]\n"
        'name = "node"\n'
        'version = "22.14.0"\n\n'
        "[tool.vacpack.assets]\n"
        'build_commands = ["echo base"]\n'
        'mounts = { "public" = "static/public" }\n',
        encoding="utf-8",
    )

    builder = OnefileBuilder.from_config(
        OnefileConfig(
            project_dir=project,
            target=target,
            wheels_dir=(wheels_a, wheels_b),
            runtimes=("bun",),
            runtime_paths=(("node", local_node),),
            assets_cmd=("bun run build",),
            assets_mount=((Path("dist/app.wasm"), "plugins/app.wasm"),),
        )
    )
    pack_cfg, _ = builder._build_project_pack_config(vacpack, vac_target, None)
    assert pack_cfg.wheels_dir == (wheels_a.resolve(), wheels_b.resolve())
    assert [(rt.name, rt.path) for rt in pack_cfg.runtimes] == [("node", local_node.resolve()), ("bun", None)]
    assert pack_cfg.assets is not None
    assert pack_cfg.assets.cwd == project.resolve()
    assert pack_cfg.assets.build_commands == (("echo", "base"), ("bun", "run", "build"))
    assert pack_cfg.assets.mounts == (
        (project / "public", "static/public"),
        (project.resolve() / "dist/app.wasm", "plugins/app.wasm"),
    )


def test_onefile_dist_dir_mounts_assets_from_different_cwd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """dist_dir mode forwards runtimes/assets and mounts relative to dist_dir regardless of process cwd."""
    target = BuildTarget.detect_host(python_version="3.12")
    dist = _stub_dist_dir(tmp_path, target, {"raw/plugin.wasm": b"\x00asm\x01\x00\x00\x00"})
    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    monkeypatch.chdir(other_cwd)

    staged = tmp_path / "staged"
    result = OnefileBuilder.from_config(
        OnefileConfig(
            dist_dir=dist,
            target=target,
            directory=staged,
            assets_mount=((Path("raw/plugin.wasm"), "plugins/plugin.wasm"),),
            sign_mode="none",
            verify_compat=False,
        )
    ).pack()
    assert result.directory_path is not None
    assert (staged / "plugins" / "plugin.wasm").read_bytes() == b"\x00asm\x01\x00\x00\x00"


def test_onefile_pack_targets_deduplicates_shares_cache_and_names_outputs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """pack_targets deduplicates targets in order, shares cache_dir, and emits per-target filenames."""
    project = _make_simple_project(tmp_path / "proj", name="demo", version="1.0.0")
    cache_dir = tmp_path / "shared-cache"
    out_dir = tmp_path / "out"
    calls: list[tuple[BuildTarget, Path | None, Path | None]] = []

    def _fake_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        calls.append((self.target, output_path, self._config.cache_dir))
        return _onefile_result(self, output_path, name="demo")

    monkeypatch.setattr(OnefileBuilder, "pack", _fake_pack)
    results = OnefileBuilder.pack_targets(
        ["linux-x64", "windows-x64", "linux-x86_64"],
        OnefileConfig(project_dir=project, cache_dir=cache_dir),
        output_dir=out_dir,
    )
    assert len(results) == 2
    assert calls == [
        (BuildTarget.resolve("linux-x64"), out_dir.resolve() / "demo-x86_64-unknown-linux-gnu", cache_dir),
        (BuildTarget.resolve("windows-x64"), out_dir.resolve() / "demo-x86_64-pc-windows-msvc.exe", cache_dir),
    ]

    calls.clear()
    OnefileBuilder.pack_targets(
        ["darwin-arm64", "windows-arm64"], OnefileConfig(project_dir=project, tauri_sidecar=True)
    )
    assert [path for _, path, _ in calls] == [
        project.resolve() / "src-tauri" / "binaries" / "demo-aarch64-apple-darwin",
        project.resolve() / "src-tauri" / "binaries" / "demo-aarch64-pc-windows-msvc.exe",
    ]


@pytest.mark.parametrize(
    ("targets", "extra_cfg", "use_file_output", "match"),
    [
        ([], {}, False, "At least one target is required"),
        (["linux-x64", "darwin-arm64"], {"runtime_archive": Path("py.tar.gz")}, False, "runtime_archive"),
        (["linux-x64", "darwin-arm64"], {"server_binary": Path("srv")}, False, "server_binary"),
        (["linux-x64", "darwin-arm64"], {"archive": Path("out.tar.gz")}, False, "archive"),
        (["linux-x64", "darwin-arm64"], {"directory": Path("staged")}, False, "directory"),
        (["linux-x64", "darwin-arm64"], {"custom_launcher": Path("launcher")}, False, "custom_launcher"),
        (["linux-x64", "darwin-arm64"], {}, True, "must be a directory"),
    ],
)
def test_onefile_pack_targets_rejects_conflicts(
    tmp_path: Path,
    targets: list[str],
    extra_cfg: dict[str, Any],
    use_file_output: bool,
    match: str,
) -> None:
    """pack_targets rejects empty targets, single-target config conflicts, and file output paths."""
    project = tmp_path / "proj"
    project.mkdir()
    output_file = tmp_path / "existing-file"
    if use_file_output:
        output_file.write_bytes(b"data")
    cfg = OnefileConfig(project_dir=project, **extra_cfg)
    with pytest.raises(ValueError, match=match):
        OnefileBuilder.pack_targets(targets, cfg, output_dir=output_file if use_file_output else None)


def test_onefile_download_forwards_and_validates_runtimes(monkeypatch: pytest.MonkeyPatch) -> None:
    """OnefileBuilder.download forwards companion runtimes to PackConfig and rejects invalid names."""
    recorded: list[tuple[str, ...]] = []

    def _fake_download(self: vacpack.Packer, *, include_python: bool = False) -> dict[str, Any]:
        _ = include_python
        recorded.append(tuple(rt.name for rt in self._config.runtimes))
        return {"ok": True}

    monkeypatch.setattr(vacpack.Packer, "download", _fake_download)
    OnefileBuilder.download(["linux-x64"], runtimes=("bun", "node"))
    assert recorded == [("bun", "node")]

    with pytest.raises(ValueError, match="Runtime name must not be empty"):
        OnefileBuilder.download(["linux-x64"], runtimes=("",))
    with pytest.raises(ValueError, match="Duplicate runtime specification"):
        OnefileBuilder.download(["linux-x64"], runtimes=("bun", "BUN"))


def test_cli_build_forwards_multi_target_wheels_dir_runtimes_assets_and_prefetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb build routes repeatable flags to pack, pack_targets, and download."""
    project = _make_simple_project(tmp_path / "proj")
    wheels_a = tmp_path / "wheels-a"
    wheels_b = tmp_path / "wheels-b"
    wheels_a.mkdir()
    wheels_b.mkdir()
    local_bun = tmp_path / "bun"
    local_bun.write_bytes(b"bun")
    cache_dir = tmp_path / "cache"

    single_calls: list[OnefileConfig] = []
    multi_calls: list[tuple[tuple[BuildTarget | str, ...], OnefileConfig, Path | None]] = []
    download_calls: list[dict[str, Any]] = []

    def _fake_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        single_calls.append(self._config)
        return _onefile_result(self, output_path)

    def _fake_pack_targets(
        targets: list[BuildTarget] | tuple[BuildTarget, ...],
        config: OnefileConfig,
        *,
        output_dir: Path | None = None,
    ) -> tuple[OnefileResult, ...]:
        multi_calls.append((tuple(targets), config, output_dir))
        return tuple(
            OnefileResult(
                name="proj",
                target=t,
                output_path=(output_dir or project / "dist") / f"proj-{t.rust_triple}",
                output_sha256="sha",
                archive_path=None,
                archive_sha256=None,
                directory_path=None,
                signature_path=None,
                signed=False,
                warnings=(),
            )
            for t in targets
        )

    def _fake_download(
        targets: tuple[BuildTarget, ...],
        *,
        python_version: str = "3.12",
        python_size: str | None = None,
        cache_dir: Path | None = None,
        runtimes: tuple[str, ...] = (),
    ) -> tuple[dict[str, Any], ...]:
        download_calls.append(
            {
                "targets": targets,
                "python_version": python_version,
                "python_size": python_size,
                "cache_dir": cache_dir,
                "runtimes": runtimes,
            }
        )
        return tuple({"target": t.rust_triple} for t in targets)

    monkeypatch.setattr(OnefileBuilder, "pack", _fake_pack)
    monkeypatch.setattr(OnefileBuilder, "pack_targets", staticmethod(_fake_pack_targets))
    monkeypatch.setattr(OnefileBuilder, "download", staticmethod(_fake_download))
    runner = CliRunner()

    res_single = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project),
            "--onefile",
            "--wheels-dir",
            str(wheels_a),
            "--wheels-dir",
            str(wheels_b),
            "--runtime",
            "node",
            "--runtime-path",
            f"bun={local_bun}",
            "--assets-cmd",
            "bun run build",
            "--assets-mount",
            r"C:\dist\app.wasm:plugins/app.wasm",
        ],
    )
    assert res_single.exit_code == 0, res_single.output
    assert len(single_calls) == 1
    assert single_calls[0].wheels_dir == (wheels_a, wheels_b)
    assert single_calls[0].runtimes == ("node",)
    assert single_calls[0].runtime_paths == (("bun", local_bun),)
    assert single_calls[0].assets_cmd == ("bun run build",)
    assert single_calls[0].assets_mount == ((Path(r"C:\dist\app.wasm"), "plugins/app.wasm"),)

    out_dir = tmp_path / "multi-out"
    res_multi = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project),
            "--onefile",
            "--target",
            "linux-x64",
            "--target",
            "darwin-arm64",
            "--output",
            str(out_dir),
        ],
    )
    assert res_multi.exit_code == 0, res_multi.output
    assert [getattr(t, "rust_triple", str(t)) for t in multi_calls[0][0]] == [
        "x86_64-unknown-linux-gnu",
        "aarch64-apple-darwin",
    ]
    assert multi_calls[0][2] == out_dir

    res_prefetch = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project),
            "--prefetch",
            "--target",
            "linux-x64",
            "--target",
            "darwin-arm64",
            "--python-size",
            "minimal",
            "--runtime",
            "bun",
            "--cache-dir",
            str(cache_dir),
        ],
    )
    assert res_prefetch.exit_code == 0, res_prefetch.output
    assert [t.rust_triple for t in download_calls[0]["targets"]] == [
        "x86_64-unknown-linux-gnu",
        "aarch64-apple-darwin",
    ]
    assert download_calls[0]["python_size"] == "minimal"
    assert download_calls[0]["runtimes"] == ("bun",)
    assert download_calls[0]["cache_dir"] == cache_dir


@pytest.mark.parametrize(
    ("extra_args", "expected_message"),
    [
        (["--onefile", "--wheelhouse", "."], "No such option '--wheelhouse'"),
        (["--onefile", "--target", "frontend", "--target", "linux-x64"], "Cannot mix scope targets"),
        (["--target", "linux-x64", "--target", "darwin-arm64"], "Multiple --target values require"),
        (
            ["--archive", "out.tar.gz", "--target", "linux-x64", "--target", "darwin-arm64"],
            "Multiple --target values require",
        ),
        (["--onefile", "--target", "frontend", "--target", "backend"], "must be platform targets"),
        (["--onefile", "--standalone", "--target", "linux-x64", "--target", "darwin-arm64"], "--standalone"),
        (["--prefetch", "--onefile"], "--prefetch cannot be combined"),
        (["--prefetch", "--standalone"], "--prefetch cannot be combined"),
        (["--prefetch", "--compression", "zstd"], "require --onefile, --tauri-sidecar, or --archive"),
        (["--prefetch", "--runtime-path", "bun=/tmp/bun"], "require --onefile, --tauri-sidecar, or --archive"),
        (["--runtime", "bun"], "require --onefile, --tauri-sidecar, --archive, or --prefetch"),
        (["--runtime-path", "bun=/tmp/bun"], "require --onefile, --tauri-sidecar, or --archive"),
        (["--assets-cmd", "echo hi"], "require --onefile, --tauri-sidecar, or --archive"),
        (["--assets-mount", "dist:static"], "require --onefile, --tauri-sidecar, or --archive"),
        (["--onefile", "--runtime-path", "missing-equals"], "expected NAME=PATH"),
        (["--onefile", "--runtime-path", "=only-path"], "expected NAME=PATH"),
        (["--onefile", "--assets-mount", "missing-colon"], "expected SRC:DEST"),
        (["--onefile", "--assets-mount", "src:"], "expected SRC:DEST"),
        (["--onefile", "--standalone", "--target", "darwin-universal"], "Cannot combine universal macOS target"),
        (["--standalone", "--target", "darwin-universal"], "one architecture"),
    ],
)
def test_cli_build_rejects_invalid_packaging_flags(
    tmp_path: Path,
    extra_args: list[str],
    expected_message: str,
) -> None:
    """Verify vtb build rejects removed --wheelhouse, invalid multi-target mixes, and malformed runtime/asset flags."""
    project = tmp_path / "proj"
    project.mkdir()
    res = CliRunner().invoke(build_command, ["--project-dir", str(project), *extra_args])
    assert res.exit_code != 0
    assert expected_message in res.output


def test_onefile_project_resolves_relative_server_binary_before_chdir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Relative server_binary paths resolve against caller CWD even when assets trigger chdir(project_root)."""
    caller_dir = tmp_path / "caller"
    caller_dir.mkdir()
    rel_server = Path("bin") / "vertebra-server"
    (caller_dir / rel_server).parent.mkdir(parents=True)
    (caller_dir / rel_server).write_bytes(b"#!/bin/sh\nexit 0\n")

    project = _make_simple_project(tmp_path / "proj")
    (project / "raw").mkdir()
    (project / "raw" / "plugin.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00")
    target = BuildTarget.detect_host(python_version="3.12")
    runtime_tar = _stub_runtime_archive(tmp_path / "runtime.tar.gz", target=target)

    monkeypatch.chdir(caller_dir)
    staged = tmp_path / "staged"
    result = OnefileBuilder.from_config(
        OnefileConfig(
            project_dir=project,
            target=target,
            entrypoint="app:run",
            entry_kind="command",
            runtime_archive=runtime_tar,
            server_binary=rel_server,
            assets_mount=((Path("raw/plugin.wasm"), "plugins/plugin.wasm"),),
            directory=staged,
            offline=True,
            sign_mode="none",
            verify_compat=False,
        )
    ).pack()
    assert result.directory_path is not None
    assert (staged / "bin" / "vertebra-server").is_file()
    assert (staged / "plugins" / "plugin.wasm").read_bytes() == b"\x00asm\x01\x00\x00\x00"


def test_pack_targets_fails_fast_before_building_earlier_targets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """pack_targets validates every target before calling pack on the first target."""
    project = tmp_path / "proj"
    project.mkdir()
    packed: list[BuildTarget] = []

    def _record_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        _ = output_path
        packed.append(self.target)
        raise AssertionError("pack must not run when a later target fails validation")

    monkeypatch.setattr(OnefileBuilder, "pack", _record_pack)
    with pytest.raises(ValueError, match="explicit entry_kind"):
        OnefileBuilder.pack_targets(["linux-x64", "darwin-universal"], OnefileConfig(project_dir=project))
    assert packed == []


def test_cli_deduplicates_alias_targets_into_single_target_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Duplicate aliases like linux-x64 and linux-x86_64 route to single-target pack and treat --output as a file."""
    project = _make_simple_project(tmp_path / "proj")
    seen_outputs: list[Path | None] = []

    def _fake_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        seen_outputs.append(output_path)
        return _onefile_result(self, output_path)

    def _fail_pack_targets(*_args: Any, **_kwargs: Any) -> tuple[OnefileResult, ...]:
        raise AssertionError("pack_targets must not run for deduplicated single target")

    monkeypatch.setattr(OnefileBuilder, "pack", _fake_pack)
    monkeypatch.setattr(OnefileBuilder, "pack_targets", staticmethod(_fail_pack_targets))
    out_file = tmp_path / "mybin"
    res = CliRunner().invoke(
        build_command,
        [
            "--project-dir",
            str(project),
            "--onefile",
            "--target",
            "linux-x64",
            "--target",
            "linux-x86_64",
            "--output",
            str(out_file),
        ],
    )
    assert res.exit_code == 0, res.output
    assert seen_outputs == [out_file]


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
    """Verify StandaloneBuilder stages bytecode and OnefileBuilder seals and verifies VACPCK01 binaries."""
    project_dir = tmp_path / "sample_app"
    pkg_dir = project_dir / "app"
    pkg_dir.mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "sample-app"\nversion = "0.1.0"\n')
    (pkg_dir / "__init__.py").write_text('"""Sample package."""\nVALUE = 42\n')
    (pkg_dir / "main.py").write_text('"""Entrypoint."""\ndef run() -> int:\n    return 42\n')

    target = BuildTarget.detect_host(python_version="3.12")
    staged = StandaloneBuilder(project_dir=project_dir, target=target, entrypoint="app.main:run").build(
        tmp_path / "dist" / "standalone"
    )
    _add_host_python_shim(staged, target)

    assert (staged / "manifest.json").exists()
    assert (staged / "__main__.py").exists()
    pyc_files = list((staged / "app").rglob("*.pyc"))
    assert len(pyc_files) >= 2
    assert all(path.parent.name == "__pycache__" for path in pyc_files)

    onefile = OnefileBuilder(dist_dir=staged, target=target)
    binary_path = onefile.build(tmp_path / "dist" / "sample-app-bin")
    assert binary_path.exists()
    assert len(binary_path.read_bytes()) > ONEFILE_TRAILER_SIZE

    meta = OnefileBuilder.inspect_trailer(binary_path)
    assert meta["payload_size"] > 0
    assert len(str(meta["sha256"])) == 64

    extract_dir = tmp_path / "extracted"
    onefile.extract_to(binary_path, extract_dir)
    assert (extract_dir / "manifest.json").exists()
    assert (extract_dir / "__main__.py").exists()

    proc = subprocess.run(
        [str(binary_path)],
        env=_cache_env(tmp_path / "xdg_cache"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 42, proc.stderr

    sample_pyc = staged / "app" / "app" / "__pycache__" / f"main.{sys.implementation.cache_tag}.pyc"
    assert int.from_bytes(sample_pyc.read_bytes()[4:8], "little") == 0b11

    os.utime(pkg_dir / "main.py", (1_000_000_000, 1_000_000_000))
    rebuilt = StandaloneBuilder(project_dir=project_dir, target=target, entrypoint="app.main:run").build(
        tmp_path / "dist_rebuild" / "standalone"
    )
    _add_host_python_shim(rebuilt, target)
    rebuilt_binary = OnefileBuilder(dist_dir=rebuilt, target=target).build(tmp_path / "dist" / "sample-app-bin-2")
    assert (rebuilt / sample_pyc.relative_to(staged)).read_bytes() == sample_pyc.read_bytes()
    assert OnefileBuilder.inspect_trailer(rebuilt_binary)["sha256"] == meta["sha256"]


def test_cli_build_standalone_onefile_and_target_flags(tmp_path: Path) -> None:
    """Verify vtb build CLI supports --standalone, --onefile, and --target options and rejects --pgo."""
    project_dir = tmp_path / "cli_project"
    app_dir = project_dir / "service"
    app_dir.mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "cli-service"\nversion = "0.1.0"\n')
    (app_dir / "__init__.py").write_text('"""Service package."""\n')
    (project_dir / "app.py").write_text('"""Default application entrypoint."""\napp = object()\n')

    host_target = BuildTarget.detect_host(python_version="3.12")
    runtime_tar = _stub_runtime_archive(tmp_path / "runtime.tar.gz", target=host_target)
    suffix = _exe_suffix(host_target)

    runner = CliRunner()
    output_bin = tmp_path / "out" / f"cli-service{suffix}"
    common_args = [
        "--project-dir",
        str(project_dir),
        "--standalone",
        "--onefile",
        "--offline",
        "--runtime-archive",
        str(runtime_tar),
        "--target",
        host_target.rust_triple,
        "--sign-mode",
        "none",
    ]
    result = runner.invoke(build_command, [*common_args, "--output", str(output_bin)])
    assert result.exit_code == 0, result.output
    assert output_bin.exists()

    pgo_rejected = runner.invoke(build_command, ["--project-dir", str(project_dir), "--standalone", "--pgo"])
    assert pgo_rejected.exit_code != 0
    assert "No such option" in pgo_rejected.output and "--pgo" in pgo_rejected.output

    root_out = tmp_path / "out_root" / f"cli-service{suffix}"
    root_result = runner.invoke(cli, ["build", *common_args, "--output", str(root_out)])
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


@pytest.mark.parametrize(
    ("alias", "expected_os", "expected_arch", "expected_libc", "expected_triple"),
    [
        ("linux-amd64-musl", "linux", "x86_64", "musl", "x86_64-unknown-linux-musl"),
        ("  Linux-AMD64-Musl  ", "linux", "x86_64", "musl", "x86_64-unknown-linux-musl"),
        ("macos-amd64", "darwin", "x86_64", "apple", "x86_64-apple-darwin"),
        ("  MacOS-AMD64  ", "darwin", "x86_64", "apple", "x86_64-apple-darwin"),
        ("darwin-amd64", "darwin", "x86_64", "apple", "x86_64-apple-darwin"),
        ("  DARWIN-AMD64  ", "darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    ],
)
def test_build_target_vacpack_020_aliases(
    alias: str,
    expected_os: str,
    expected_arch: str,
    expected_libc: str,
    expected_triple: str,
) -> None:
    """Verify vacpack 0.2.0 target aliases normalize whitespace and case and resolve coordinates."""
    target = BuildTarget.resolve(alias, python_version="3.12")
    assert target.os_name == expected_os
    assert target.arch == expected_arch
    assert target.libc == expected_libc
    assert target.rust_triple == expected_triple
    assert target.to_vacpack_target().target_triple == expected_triple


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

    host_target = BuildTarget.detect_host(python_version="3.15t")
    runtime_tar = _stub_runtime_archive(tmp_path / "runtime-315t.tar.gz", target=host_target)
    runner = CliRunner()
    onefile_bin = tmp_path / "dist_out" / "staged-app-onefile"
    result = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--onefile",
            "--offline",
            "--runtime-archive",
            str(runtime_tar),
            "--entrypoint",
            "app.main:run",
            "--entry-kind",
            "command",
            "--target",
            host_target.rust_triple,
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
    assert manifest["target"]["rust_triple"] == host_target.rust_triple

    env = _cache_env(tmp_path / "onefile_cache")
    env.pop("VERTEBRA_SERVER_BINARY", None)
    proc = subprocess.run([str(onefile_bin)], env=env, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr

    bad_ver = runner.invoke(
        build_command,
        ["--project-dir", str(project_dir), "--target", "backend", "--python-version", "3.11"],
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

    repo_py = str(_REPO_ROOT / "src" / "py")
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
        f"sys.path.insert(0, {repo_py!r})\n"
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

    host_target = BuildTarget.detect_host(python_version="3.15")
    runtime_tar = _stub_runtime_archive(tmp_path / "runtime-web.tar.gz", target=host_target)
    onefile_bin = tmp_path / "web-onefile"
    res = CliRunner().invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--onefile",
            "--offline",
            "--runtime-archive",
            str(runtime_tar),
            "--entrypoint",
            ep_spec,
            "--entry-kind",
            "server",
            "--target",
            host_target.rust_triple,
            "--python-version",
            "3.15",
            "--server-binary",
            str(fake_server),
            "--output",
            str(onefile_bin),
        ],
    )
    assert res.exit_code == 0, res.output

    env = _cache_env(tmp_path / "cache")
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
    no_bin_dist = tmp_path / "dist_no_bin"
    target = BuildTarget.resolve("linux-x86_64", python_version="3.15")
    StandaloneBuilder(project_dir=project_dir, target=target, entrypoint="app:app").build(no_bin_dist)
    missing_env = dict(os.environ)
    missing_env["PYTHONPATH"] = str(_REPO_ROOT / "src" / "py")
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
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    with pytest.raises(ValueError, match="Refusing to bundle Vertebra repository"):
        StandaloneBuilder(project_dir=_REPO_ROOT, target=target, include_agent_skills=True).build(
            tmp_path / "blocked_dist"
        )

    runner = CliRunner()
    cli_refused = runner.invoke(
        build_command,
        [
            "--project-dir",
            str(_REPO_ROOT),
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
    app_project.mkdir(parents=True)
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

    default_dist = StandaloneBuilder(project_dir=app_project, target=target, entrypoint="app.main:run").build(
        tmp_path / "dist_default"
    )
    assert not (default_dist / "app" / ".agents" / "skills").exists()
    assert "agent_skills_staged" not in decode_json((default_dist / "manifest.json").read_bytes())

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
    assert decode_json((staged_dist / "manifest.json").read_bytes())["agent_skills_staged"] is True

    unrelated_cwd = tmp_path / "unrelated_cwd"
    unrelated_cwd.mkdir()
    monkeypatch.setenv("VERTEBRA_APP_ROOT", str(staged_dist / "app"))
    monkeypatch.chdir(unrelated_cwd)
    assert SkillCatalog.from_config(MCPSkillsConfig()).get_skill("billing-helper") is not None
    assert len(FilesystemSkillSource([".agents/skills"]).load_skills()) == 1

    host_target = BuildTarget.detect_host(python_version="3.12")
    _add_host_python_shim(staged_dist, host_target)
    onefile_bin = tmp_path / "skills-app-onefile"
    OnefileBuilder(dist_dir=staged_dist, target=host_target).build(onefile_bin)
    env = _cache_env(tmp_path / "onefile_cache")
    env.pop("VERTEBRA_APP_ROOT", None)
    env["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{env.get('PATH', '')}"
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
    assert (
        detect_freethreaded_sdist_packages(project_dir, BuildTarget.resolve(target_spec, python_version="3.15t")) == ()
    )


def test_detect_freethreaded_sdist_packages_flags_incompatible_wheels(tmp_path: Path) -> None:
    """Verify sdist-only, GIL-only, abi3, future abi3t, and wrong-platform wheels are flagged on 3.14t/3.15t."""
    project_dir = tmp_path / "ft_incompatible"
    project_dir.mkdir()
    (project_dir / "uv.lock").write_text(
        "version = 1\n\n"
        "[[package]]\n"
        'name = "pure-ok"\n'
        'version = "1.0.0"\n'
        'wheels = [{ url = "https://files.pythonhosted.org/pure_ok-1.0.0-py3-none-any.whl" }]\n\n'
        "[[package]]\n"
        'name = "sdist-only"\n'
        'version = "0.4.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/sdist_only-0.4.0.tar.gz" }\n\n'
        "[[package]]\n"
        'name = "gil-cp315"\n'
        'version = "1.1.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/gil_cp315-1.1.0.tar.gz" }\n'
        'wheels = [{ url = "https://files.pythonhosted.org/gil_cp315-1.1.0-cp315-cp315-manylinux_2_28_x86_64.whl" }]\n\n'
        "[[package]]\n"
        'name = "gil-abi3"\n'
        'version = "2.2.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/gil_abi3-2.2.0.tar.gz" }\n'
        'wheels = [{ url = "https://files.pythonhosted.org/gil_abi3-2.2.0-cp312-abi3-manylinux_2_28_x86_64.whl" }]\n\n'
        "[[package]]\n"
        'name = "future-abi3t"\n'
        'version = "2.5.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/future_abi3t-2.5.0.tar.gz" }\n'
        'wheels = [{ url = "https://files.pythonhosted.org/future_abi3t-2.5.0-cp315-abi3t-manylinux_2_28_x86_64.whl" }]\n\n'
        "[[package]]\n"
        'name = "mac-cli-bin"\n'
        'version = "1.0.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/mac_cli_bin-1.0.0.tar.gz" }\n'
        'wheels = [{ url = "https://files.pythonhosted.org/mac_cli_bin-1.0.0-py3-none-macosx_11_0_arm64.whl" }]\n\n'
        "[[package]]\n"
        'name = "mac-only-ft"\n'
        'version = "3.3.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/mac_only_ft-3.3.0.tar.gz" }\n'
        'wheels = [{ url = "https://files.pythonhosted.org/mac_only_ft-3.3.0-cp315-cp315t-macosx_11_0_arm64.whl" }]\n\n'
        "[[package]]\n"
        'name = "linux-gnu-ft"\n'
        'version = "4.4.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/linux_gnu_ft-4.4.0.tar.gz" }\n'
        'wheels = [{ url = "https://files.pythonhosted.org/linux_gnu_ft-4.4.0-cp315-cp315t-manylinux_2_28_x86_64.whl" }]\n',
        encoding="utf-8",
    )

    assert detect_freethreaded_sdist_packages(
        project_dir, BuildTarget.resolve("linux-x86_64", python_version="3.15t")
    ) == (
        "gil-abi3==2.2.0",
        "gil-cp315==1.1.0",
        "mac-cli-bin==1.0.0",
        "mac-only-ft==3.3.0",
        "sdist-only==0.4.0",
    )
    assert detect_freethreaded_sdist_packages(
        project_dir, BuildTarget.resolve("linux-x86_64", python_version="3.14t")
    ) == (
        "future-abi3t==2.5.0",
        "gil-abi3==2.2.0",
        "gil-cp315==1.1.0",
        "linux-gnu-ft==4.4.0",
        "mac-cli-bin==1.0.0",
        "mac-only-ft==3.3.0",
        "sdist-only==0.4.0",
    )
    assert "linux-gnu-ft==4.4.0" in detect_freethreaded_sdist_packages(
        project_dir, BuildTarget.resolve("linux-x86_64-musl", python_version="3.15t")
    )
    assert "mac-cli-bin==1.0.0" not in detect_freethreaded_sdist_packages(
        project_dir, BuildTarget.resolve("darwin-aarch64", python_version="3.15t")
    )


@pytest.mark.parametrize("gil_version", ["3.12", "3.15"])
def test_detect_freethreaded_sdist_packages_skips_gil_targets(tmp_path: Path, gil_version: str) -> None:
    """Verify GIL-enabled Python targets skip free-threaded sdist warnings."""
    project_dir = tmp_path / "gil_skip"
    project_dir.mkdir()
    (project_dir / "uv.lock").write_text(
        'version = 1\n\n[[package]]\nname = "sdist-only"\nversion = "0.4.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/sdist_only-0.4.0.tar.gz" }\n',
        encoding="utf-8",
    )
    assert (
        detect_freethreaded_sdist_packages(project_dir, BuildTarget.resolve("linux-x86_64", python_version=gil_version))
        == ()
    )


def test_detect_freethreaded_sdist_packages_warns_on_corrupt_lockfile(tmp_path: Path) -> None:
    """Verify corrupt TOML lockfiles emit a UserWarning instead of failing silently."""
    project_dir = tmp_path / "corrupt_lock"
    project_dir.mkdir()
    (project_dir / "uv.lock").write_text("[[package\nbroken = [", encoding="utf-8")
    with pytest.warns(UserWarning, match="Skipping unreadable lockfile"):
        assert (
            detect_freethreaded_sdist_packages(project_dir, BuildTarget.resolve("linux-x86_64", python_version="3.15t"))
            == ()
        )


def test_detect_freethreaded_sdist_packages_pylock_toml(tmp_path: Path) -> None:
    """Verify PEP 751 pylock.toml detection matches uv.lock behavior."""
    project_dir = tmp_path / "pylock_project"
    project_dir.mkdir()
    (project_dir / "pylock.toml").write_text(
        'lock-version = "1.0"\n\n'
        "[[packages]]\n"
        'name = "pure-pkg"\nversion = "1.0.0"\n'
        'wheels = [{ name = "pure_pkg-1.0.0-py3-none-any.whl" }]\n\n'
        "[[packages]]\n"
        'name = "ft-ready"\nversion = "2.0.0"\n'
        'wheels = [{ filename = "ft_ready-2.0.0-cp315-cp315t-manylinux_2_28_aarch64.whl" }]\n\n'
        "[[packages]]\n"
        'name = "legacy-c-ext"\nversion = "0.9.1"\n'
        'sdist = { name = "legacy_c_ext-0.9.1.tar.gz" }\n'
        'wheels = [{ name = "legacy_c_ext-0.9.1-cp312-abi3-manylinux_2_28_aarch64.whl" }]\n\n'
        "[[packages]]\n"
        'name = "unversioned-sdist"\n'
        'sdist = { name = "unversioned_sdist.tar.gz" }\n',
        encoding="utf-8",
    )
    assert detect_freethreaded_sdist_packages(
        project_dir, BuildTarget.resolve("linux-aarch64", python_version="3.15t")
    ) == ("legacy-c-ext==0.9.1", "unversioned-sdist")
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
        'name = "c-ext-sdist"\nversion = "1.5.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/c_ext_sdist-1.5.0.tar.gz" }\n\n'
        "[[package]]\n"
        'name = "gil-only-ext"\nversion = "2.1.0"\n'
        'sdist = { url = "https://files.pythonhosted.org/gil_only_ext-2.1.0.tar.gz" }\n'
        'wheels = [{ url = "https://files.pythonhosted.org/gil_only_ext-2.1.0-cp315-cp315-manylinux_2_28_x86_64.whl" }]\n',
        encoding="utf-8",
    )

    ft_dist = tmp_path / "dist_ft"
    with pytest.warns(UserWarning, match="c-ext-sdist==1.5.0.*gil-only-ext==2.1.0") as recorded:
        StandaloneBuilder(
            project_dir=project_dir,
            target=BuildTarget.resolve("linux-x86_64", python_version="3.15t"),
            entrypoint="app.main:run",
        ).build(ft_dist)
    assert any("Py_MOD_GIL_NOT_USED" in str(item.message) and "3.15t" in str(item.message) for item in recorded)
    assert recorded[0].filename == __file__

    for manifest_name in ("manifest.json", "build-manifest.json"):
        assert decode_json((ft_dist / manifest_name).read_bytes())["freethreaded_sdist_warnings"] == [
            "c-ext-sdist==1.5.0",
            "gil-only-ext==2.1.0",
        ]

    gil_dist = tmp_path / "dist_gil"
    with warnings.catch_warnings(record=True) as gil_warnings:
        warnings.simplefilter("always")
        StandaloneBuilder(
            project_dir=project_dir,
            target=BuildTarget.resolve("linux-x86_64", python_version="3.15"),
            entrypoint="app.main:run",
        ).build(gil_dist)
    assert not any(issubclass(item.category, UserWarning) for item in gil_warnings)
    assert "freethreaded_sdist_warnings" not in decode_json((gil_dist / "manifest.json").read_bytes())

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
    assert decode_json((cli_ft_dist / "manifest.json").read_bytes())["freethreaded_sdist_warnings"] == [
        "c-ext-sdist==1.5.0",
        "gil-only-ext==2.1.0",
    ]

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
            str(tmp_path / "cli_dist_gil"),
        ],
    )
    assert cli_gil_result.exit_code == 0, cli_gil_result.output
    assert "c-ext-sdist==1.5.0" not in cli_gil_result.output


def test_standalone_freethreaded_wheel_and_lockfile_detection(tmp_path: Path) -> None:
    """Exercise free-threaded wheel compatibility tags and lockfile inspection."""
    assert detect_freethreaded_sdist_packages(tmp_path, _make_target(python_version="3.14")) == ()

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
        '[[package]]\nname = "workspace-pkg"\nversion = "0.1.0"\n\n'
        '[[package]]\nname = "pure-pkg"\nversion = "1.0.0"\n'
        'wheels = [{ filename = "pure_pkg-1.0.0-py3-none-any.whl" }]\n\n'
        '[[package]]\nname = "sdist-only"\nversion = "2.0.0"\n'
        'sdist = { url = "https://example.com/sdist_only-2.0.0.tar.gz" }\n',
        encoding="utf-8",
    )
    (tmp_path / "pylock.toml").write_text("not valid [ toml", encoding="utf-8")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        flagged = detect_freethreaded_sdist_packages(tmp_path, ft_darwin)
    assert flagged == ("sdist-only==2.0.0",)
    assert any("Skipping unreadable lockfile" in str(item.message) for item in caught)


def test_standalone_hash_and_relocation_helpers(tmp_path: Path) -> None:
    """Exercise SHA-256 verification helpers used by packaging."""
    with pytest.raises(ValueError, match="pinned SHA-256 digest"):
        plugin_mod._expected_hash("short", "Archive")

    sample = tmp_path / "artifact.bin"
    sample.write_bytes(b"payload")
    good_digest = sha256_file(sample)
    plugin_mod._require_digest(sample, f"sha256:{good_digest}", "Artifact")
    with pytest.raises(ValueError, match="SHA-256 digest mismatch"):
        plugin_mod._require_digest(sample, "0" * 64, "Artifact")


def test_standalone_builder_build_and_sidecar_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise StandaloneBuilder.build(), sidecar validation errors, and sidecar bootstrap rendering."""
    target = _make_target(os_name="darwin", arch="aarch64", python_version="3.14t")
    with pytest.raises(FileNotFoundError, match="Project directory does not exist"):
        StandaloneBuilder(tmp_path / "missing", target).build(tmp_path / "out")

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

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = StandaloneBuilder(
            project,
            target,
            entrypoint="app:app",
            server_binary=server_bin,
            include_agent_skills=True,
        ).build(tmp_path / "dist_app", freethreaded_sdist_packages=("legacy-ext==1.0.0",))
    assert (out / "__main__.py").is_file()
    assert (out / "bin/vertebra-server").is_file()
    assert (out / "app/.agents/skills/demo/SKILL.md").is_file()
    manifest = decode_json((out / "manifest.json").read_bytes())
    assert manifest["agent_skills_staged"] is True
    assert manifest["freethreaded_sdist_warnings"] == ["legacy-ext==1.0.0"]
    assert any("legacy-ext==1.0.0" in str(item.message) for item in caught)

    with pytest.raises(FileNotFoundError, match="Server binary does not exist"):
        StandaloneBuilder(project, target, server_binary=tmp_path / "no-server").build(
            tmp_path / "dist_bad", emit_warnings=False
        )

    assert "os.execve" in plugin_mod._render_onefile_bootstrap("app:app", entry_kind="server", target=target)
    assert "_accepts_zero_positional_args" in plugin_mod._render_onefile_bootstrap(
        "app:app", entry_kind="command", target=target
    )

    stage_dir = tmp_path / "probe_stage"
    (stage_dir / "python/bin").mkdir(parents=True)
    (stage_dir / "python/bin/python3").write_bytes(b"py")
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 0, stdout="server\n", stderr=""),
    )
    assert plugin_mod._probe_entry_kind(stage_dir, "app", "app") == "server"

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 1, stdout="", stderr="ImportError: nope\n"),
    )
    with pytest.raises(ValueError, match="Unable to classify"):
        plugin_mod._probe_entry_kind(stage_dir, "app", "app")
