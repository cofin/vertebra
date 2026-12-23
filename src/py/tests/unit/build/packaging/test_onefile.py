"""Unit tests for programmatic vacpack-backed vertebra.build.packaging.onefile."""

import io
import os
import sys
import tarfile
from pathlib import Path
from typing import Any, Literal

import pytest
import vacpack
from click.testing import CliRunner

import vertebra.build.packaging.onefile as onefile_mod
from vertebra.build.packaging import (
    ONEFILE_MAGIC,
    ONEFILE_TRAILER_SIZE,
    BuildTarget,
    OnefileBuilder,
    OnefileConfig,
    OnefileResult,
)
from vertebra.cli.build import build as build_command
from vertebra.typing import MissingDependencyError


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


def _raise_missing_vacpack(
    module_name: str,
    *,
    package: str | None = None,
    extra: str | None = None,
    install_package: str | None = None,
) -> object:
    _ = module_name
    raise MissingDependencyError(package or "vertebra-server[pack]", install_package=install_package, extra=extra)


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

    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def app() -> int:\n    return 0\n", encoding="utf-8")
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
    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def app() -> int:\n    return 0\n", encoding="utf-8")
    lockfile = project / "uv.lock"
    lockfile.write_text("version = 1\n", encoding="utf-8")
    cache_dir = tmp_path / "vacpack-cache"

    def _capture_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        captured.append(self._config)
        return OnefileResult(
            name="proj",
            target=self.target,
            output_path=output_path,
            output_sha256="test-token-placeholder",
            archive_path=self._config.archive,
            archive_sha256=None,
            directory_path=self._config.directory,
            signature_path=None,
            signed=False,
            warnings=(),
        )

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
    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def app() -> int:\n    return 0\n", encoding="utf-8")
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
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    exe_suffix = ".exe" if target.os_name == "windows" else ""
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"raise SystemExit(0)\n",
            py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
            "pkg/data.txt": b"x" * 5000,
        },
    )
    first_res = OnefileBuilder.from_config(
        OnefileConfig(
            dist_dir=dist,
            target=target,
            archive=tmp_path / "first.tar.gz",
            sign_mode="none",
        )
    ).pack(tmp_path / f"first{exe_suffix}")
    second_res = OnefileBuilder.from_config(
        OnefileConfig(
            dist_dir=dist,
            target=target,
            archive=tmp_path / "second.tar.gz",
            sign_mode="none",
        )
    ).pack(tmp_path / f"second{exe_suffix}")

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
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    exe_suffix = ".exe" if target.os_name == "windows" else ""
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"print('ok')\n",
            py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
            "data.bin": b"a" * 150_000,
        },
    )
    binary = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode="none")).build(
        tmp_path / f"app-bin{exe_suffix}"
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
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    exe_suffix = ".exe" if target.os_name == "windows" else ""
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"raise SystemExit(0)\n",
            py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
        },
    )
    builder = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode="none"))
    out = tmp_path / f"atomic-bin{exe_suffix}"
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
    exe_suffix = ".exe" if target.os_name == "windows" else ""
    runtime_tar = _stub_runtime_archive(tmp_path / "runtime.tar.gz", target=target)
    project = tmp_path / "vacpack_proj"
    project.mkdir()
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
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")

    vac_target = vacpack.resolve_target(target.rust_triple)
    preserved_builder = OnefileBuilder.from_config(
        OnefileConfig(
            project_dir=project,
            target=target,
            entrypoint="app:run",
            entry_kind="command",
            runtime_archive=runtime_tar,
            offline=True,
        )
    )
    preserved_cfg, _ = preserved_builder._build_project_pack_config(vacpack, vac_target, None)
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
    override_builder = OnefileBuilder.from_config(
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
    )
    override_cfg, _ = override_builder._build_project_pack_config(vacpack, vac_target, None)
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
    out = tmp_path / f"demo-merged-bin{exe_suffix}"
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
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    exe_suffix = ".exe" if target.os_name == "windows" else ""
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"raise SystemExit(0)\n",
            py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
        },
    )
    sign_mode: Literal["auto", "none"] = "auto" if target.os_name == "darwin" else "none"
    out = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode=sign_mode)).build(
        tmp_path / f"host-bin{exe_suffix}"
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
def test_onefile_config_boundary_validation(
    tmp_path: Path,
    overrides: dict[str, Any],
    match: str,
) -> None:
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
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    exe_suffix = ".exe" if target.os_name == "windows" else ""
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"print('zstd-ok')\n",
            py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
            "payload.txt": b"z" * 4096,
        },
    )
    binary = OnefileBuilder.from_config(
        OnefileConfig(
            dist_dir=dist,
            target=target,
            compression="zstd",
            compression_level=3,
            sign_mode="none",
        )
    ).build(tmp_path / f"zstd-bin{exe_suffix}")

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
    assert len(recorded) == 2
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
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"raise SystemExit(0)\n",
            py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
        },
    )
    archive_out = tmp_path / "dist-app.tar.zst"
    result = OnefileBuilder.from_config(
        OnefileConfig(dist_dir=dist, target=target, archive=archive_out, sign_mode="none")
    ).pack()
    assert result.archive_path == archive_out
    with archive_out.open("rb") as stream:
        assert stream.read(4) == b"\x28\xb5\x2f\xfd"

    project = tmp_path / "proj"
    project.mkdir()
    (project / "pyproject.toml").write_text('[project]\nname = "zst-proj"\nversion = "1.0.0"\n', encoding="utf-8")
    (project / "app.py").write_text("def main() -> int:\n    return 0\n", encoding="utf-8")
    proj_archive = tmp_path / "proj-app.tar.zst"
    builder = OnefileBuilder.from_config(
        OnefileConfig(project_dir=project, target=target, archive=proj_archive, sign_mode="none")
    )
    pack_cfg, _ = builder._build_project_pack_config(vacpack, vacpack.resolve_target(target.rust_triple), None)
    assert pack_cfg.compression == "zstd"
    assert pack_cfg.archive == proj_archive
