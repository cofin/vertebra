"""Unit tests for programmatic vacpack-backed vertebra.build.packaging.onefile."""

import io
import os
import sys
import tarfile
from pathlib import Path

import pytest
from click.testing import CliRunner

import vertebra.build.packaging.onefile as onefile_mod
from vertebra.build.packaging import (
    ONEFILE_MAGIC,
    ONEFILE_TRAILER_SIZE,
    BuildTarget,
    OnefileBuilder,
    OnefileConfig,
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


def test_onefile_cli_rejects_removed_compression_flag(tmp_path: Path) -> None:
    """Verify removed --compression flag is rejected by vtb build."""
    res = CliRunner().invoke(
        build_command,
        ["--project-dir", str(tmp_path), "--onefile", "--compression", "zstd"],
    )
    assert res.exit_code != 0
    assert "No such option" in res.output and "--compression" in res.output


def test_onefile_payload_is_deterministic_and_supports_archive_output(tmp_path: Path) -> None:
    """Two vacpack onefile builds of one tree produce byte-identical executables and archives."""
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"raise SystemExit(0)\n",
            "python/bin/python3": b"#!/bin/sh\nexit 0\n",
            "pkg/data.txt": b"x" * 5000,
        },
    )
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    first_res = OnefileBuilder.from_config(
        OnefileConfig(
            dist_dir=dist,
            target=target,
            archive=tmp_path / "first.tar.gz",
            sign_mode="none",
        )
    ).pack(tmp_path / "first")
    second_res = OnefileBuilder.from_config(
        OnefileConfig(
            dist_dir=dist,
            target=target,
            archive=tmp_path / "second.tar.gz",
            sign_mode="none",
        )
    ).pack(tmp_path / "second")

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
    dist = _payload_tree(
        tmp_path / "dist",
        {
            "__main__.py": b"print('ok')\n",
            "python/bin/python3": b"#!/bin/sh\nexit 0\n",
            "data.bin": b"a" * 150_000,
        },
    )
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    binary = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode="none")).build(
        tmp_path / "app-bin"
    )
    meta_before = OnefileBuilder.inspect_trailer(binary)
    original_bytes = binary.read_bytes()

    truncated = tmp_path / "truncated-bin"
    truncated.write_bytes(b"short")

    bad_magic = tmp_path / "bad-magic-bin"
    bad_magic.write_bytes(original_bytes[:-48] + b"BADMAGIC" + original_bytes[-40:])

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
    dist = _payload_tree(
        tmp_path / "dist",
        {"__main__.py": b"raise SystemExit(0)\n", "python/bin/python3": b"#!/bin/sh\nexit 0\n"},
    )
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    builder = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode="none"))
    out = tmp_path / "atomic-bin"
    builder.build(out)
    previous_bytes = out.read_bytes()

    def _failing_replace(self: Path, target_path: str | os.PathLike[str]) -> Path:
        _ = (self, target_path)
        raise OSError("simulated replace failure")

    monkeypatch.setattr(Path, "replace", _failing_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        builder.build(out)
    assert out.read_bytes() == previous_bytes
    assert not list(tmp_path.glob(".atomic-bin.*.tmp"))


def test_onefile_merges_pyproject_tool_vacpack_settings(tmp_path: Path) -> None:
    """OnefileBuilder merges [tool.vacpack] from pyproject.toml with OnefileConfig overrides."""
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    runtime_tar = _stub_runtime_archive(tmp_path / "runtime.tar.gz", target=target)
    project = tmp_path / "vacpack_proj"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        '[project]\nname = "demo-merged"\nversion = "0.1.0"\n\n'
        "[tool.vacpack]\n"
        'env_prefix = "CUSTOM_APP"\n'
        'extra_env = { FEATURE_FLAG = "1" }\n'
        "verify_compat = false\n",
        encoding="utf-8",
    )
    (project / "app.py").write_text("def run() -> int:\n    return 0\n", encoding="utf-8")

    out = tmp_path / "demo-merged-bin"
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
    dist = _payload_tree(
        tmp_path / "dist",
        {"__main__.py": b"raise SystemExit(0)\n", "python/bin/python3": b"#!/bin/sh\nexit 0\n"},
    )
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    out = OnefileBuilder.from_config(OnefileConfig(dist_dir=dist, target=target, sign_mode="none")).build(
        tmp_path / "linux-bin"
    )
    report = OnefileBuilder.verify_signature(out, target)
    assert report.target_os == "linux"
    assert report.signed is False
