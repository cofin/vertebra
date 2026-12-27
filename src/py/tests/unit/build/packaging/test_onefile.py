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
    vac_target = resolved.to_vacpack_target()
    assert vac_target == vacpack.TargetSpec.universal_darwin()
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
    project = tmp_path / "proj"
    project.mkdir()
    (project / "pyproject.toml").write_text('[project]\nname = "demo-uni"\nversion = "1.0.0"\n', encoding="utf-8")
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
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
    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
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
    assert [(rt.name, rt.path) for rt in pack_cfg.runtimes] == [
        ("node", local_node.resolve()),
        ("bun", None),
    ]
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
    py_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"raise SystemExit(0)\n",
            py_rel: b"MZfake" if target.os_name == "windows" else b"#!/bin/sh\nexit 0\n",
            "raw/plugin.wasm": b"\x00asm\x01\x00\x00\x00",
        },
    )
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
    project = tmp_path / "proj"
    project.mkdir()
    (project / "pyproject.toml").write_text('[project]\nname = "demo"\nversion = "1.0.0"\n', encoding="utf-8")
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
    cache_dir = tmp_path / "shared-cache"
    out_dir = tmp_path / "out"
    calls: list[tuple[BuildTarget, Path | None, Path | None]] = []

    def _fake_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        calls.append((self.target, output_path, self._config.cache_dir))
        return OnefileResult(
            name="demo",
            target=self.target,
            output_path=output_path,
            output_sha256="sha",
            archive_path=None,
            archive_sha256=None,
            directory_path=None,
            signature_path=None,
            signed=False,
            warnings=(),
        )

    monkeypatch.setattr(OnefileBuilder, "pack", _fake_pack)
    cfg = OnefileConfig(project_dir=project, cache_dir=cache_dir)
    results = OnefileBuilder.pack_targets(
        ["linux-x64", "windows-x64", "linux-x86_64"],
        cfg,
        output_dir=out_dir,
    )
    assert len(results) == 2
    assert calls == [
        (BuildTarget.resolve("linux-x64"), out_dir.resolve() / "demo-x86_64-unknown-linux-gnu", cache_dir),
        (BuildTarget.resolve("windows-x64"), out_dir.resolve() / "demo-x86_64-pc-windows-msvc.exe", cache_dir),
    ]

    calls.clear()
    sidecar_cfg = OnefileConfig(project_dir=project, tauri_sidecar=True)
    OnefileBuilder.pack_targets(["darwin-arm64", "windows-arm64"], sidecar_cfg)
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
    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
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
        return OnefileResult(
            name="proj",
            target=self.target,
            output_path=output_path,
            output_sha256="sha",
            archive_path=None,
            archive_sha256=None,
            directory_path=None,
            signature_path=None,
            signed=False,
            warnings=(),
        )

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
    assert len(multi_calls) == 1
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
    assert len(download_calls) == 1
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

    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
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
    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")
    seen_outputs: list[Path | None] = []

    def _fake_pack(self: OnefileBuilder, output_path: Path | None = None) -> OnefileResult:
        seen_outputs.append(output_path)
        return OnefileResult(
            name="proj",
            target=self.target,
            output_path=output_path,
            output_sha256="sha",
            archive_path=self._config.archive,
            archive_sha256=None,
            directory_path=None,
            signature_path=None,
            signed=False,
            warnings=(),
        )

    def _fail_pack_targets(*_args: Any, **_kwargs: Any) -> tuple[OnefileResult, ...]:
        raise AssertionError("pack_targets must not run for deduplicated single target")

    monkeypatch.setattr(OnefileBuilder, "pack", _fake_pack)
    monkeypatch.setattr(OnefileBuilder, "pack_targets", staticmethod(_fail_pack_targets))
    runner = CliRunner()
    out_file = tmp_path / "mybin"
    res = runner.invoke(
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
