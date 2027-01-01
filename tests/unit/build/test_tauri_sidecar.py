"""Exercise unified vacpack-backed Tauri sidecar naming, CLI validation, and native execution."""

import os
import subprocess
from pathlib import Path
from typing import Literal

import pytest
from click.testing import CliRunner

from vertebra.build.packaging import ONEFILE_MAGIC, BuildTarget, OnefileBuilder
from vertebra.cli.build import build
from vertebra.utils.serializers import decode_json

from .test_sidecar_runtime import _sha256, _wheel
from .test_sidecar_runtime import native_runtime as native_runtime


def test_tauri_sidecar_filename_uses_canonical_target_triple_across_all_8_targets() -> None:
    """Verify Tauri sidecar naming across all 8 triples (including Windows arm64) and unsafe names."""
    alias = BuildTarget.resolve("darwin-arm64")
    triple = BuildTarget.resolve("aarch64-apple-darwin")
    windows_x64 = BuildTarget.resolve("windows-x64")
    windows_arm64 = BuildTarget.resolve("windows-arm64")
    linux = BuildTarget.resolve("linux-x64")

    assert OnefileBuilder.tauri_sidecar_filename("sample-app", alias) == "sample-app-aarch64-apple-darwin"
    assert OnefileBuilder.tauri_sidecar_filename("sample-app", alias) == OnefileBuilder.tauri_sidecar_filename(
        "sample-app", triple
    )
    assert OnefileBuilder.tauri_sidecar_filename("sample-app", windows_x64) == "sample-app-x86_64-pc-windows-msvc.exe"
    assert (
        OnefileBuilder.tauri_sidecar_filename("sample-app", windows_arm64) == "sample-app-aarch64-pc-windows-msvc.exe"
    )
    assert OnefileBuilder.tauri_sidecar_filename("sample-app", linux) == "sample-app-x86_64-unknown-linux-gnu"


@pytest.mark.parametrize("name", ["", ".", "..", "../unsafe", "unsafe/name", "C:\\unsafe", "--bad", "nul"])
def test_tauri_sidecar_filename_rejects_unsafe_project_names(name: str) -> None:
    """Reject unsafe, traversal, flag-like, and Windows-reserved sidecar project names."""
    windows_x64 = BuildTarget.resolve("windows-x64")
    with pytest.raises(ValueError, match=r"basename|project name|reserved"):
        OnefileBuilder.tauri_sidecar_filename(name, windows_x64)


def test_tauri_sidecar_cli_flag_validation(tmp_path: Path) -> None:
    """Verify --tauri-sidecar requires --onefile, rejects file --output, and --entry-kind requires onefile/sidecar."""
    runner = CliRunner()
    common = ["--project-dir", str(tmp_path)]

    missing_onefile = runner.invoke(build, [*common, "--tauri-sidecar"])
    assert missing_onefile.exit_code != 0
    assert "--tauri-sidecar requires --onefile" in missing_onefile.output

    bad_entry_kind = runner.invoke(build, [*common, "--entry-kind", "server"])
    assert bad_entry_kind.exit_code != 0
    assert "--entry-kind requires --onefile or --tauri-sidecar" in bad_entry_kind.output

    file_out = tmp_path / "existing-file"
    file_out.write_text("not a dir", encoding="utf-8")
    bad_output = runner.invoke(build, [*common, "--onefile", "--tauri-sidecar", "--output", str(file_out)])
    assert bad_output.exit_code != 0
    assert "--output for a Tauri sidecar must be a directory" in bad_output.output
    assert not (tmp_path / "src-tauri").exists()


@pytest.mark.parametrize("compression", ["gzip", "zstd"])
def test_native_tauri_sidecar_executes_without_host_python_and_is_deterministic(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
    compression: Literal["gzip", "zstd"],
) -> None:
    """Build a unified vacpack Tauri sidecar offline, verify VACPCK01, extract, signature, and run with PATH=''.

    On non-freethreaded targets this checks full executable byte determinism. On freethreaded 3.14t it
    verifies identical archive layout and SHA-256 digests across all non-``.pyc`` files to avoid CPython
    3.14t's non-deterministic marshal ``FLAG_REF`` bit in stdlib bytecode.
    """
    archive, server, target = native_runtime
    project = tmp_path / "app"
    project.mkdir()
    (project / "pyproject.toml").write_text('[project]\nname = "demo-desktop"\nversion = "1.0.0"\n', encoding="utf-8")
    (project / "app.py").write_text(
        "import json, sys\n"
        "from pathlib import Path\n"
        "def main() -> int:\n"
        "    from fixture import VALUE\n"
        "    print(json.dumps([VALUE, sys.argv[1:], str(Path.cwd())]))\n"
        "    return 17\n",
        encoding="utf-8",
    )
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    wheel = _wheel(wheels)
    lock = tmp_path / "requirements.lock"
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{_sha256(wheel)}\n", encoding="utf-8")

    args = [
        "--project-dir",
        str(project),
        "--target",
        target.rust_triple,
        "--python-version",
        target.python_version,
        "--onefile",
        "--tauri-sidecar",
        "--offline",
        "--entrypoint",
        "app:main",
        "--runtime-archive",
        str(archive),
        "--runtime-sha256",
        _sha256(archive),
        "--wheels-dir",
        str(wheels),
        "--requirements-lock",
        str(lock),
        "--server-binary",
        str(server),
        "--server-sha256",
        _sha256(server),
        "--compile-bytecode",
        "unchecked-hash",
        "--compression",
        compression,
    ]
    if target.os_name == "linux":
        args.append("--skip-compat-check")
    result = CliRunner().invoke(build, args)
    assert result.exit_code == 0, result.output

    executable = project / "src-tauri" / "binaries" / OnefileBuilder.tauri_sidecar_filename("demo-desktop", target)
    assert executable.is_file() and os.access(executable, os.X_OK)
    first_digest = _sha256(executable)

    meta = OnefileBuilder.inspect_trailer(executable)
    assert meta["payload_size"] > 0
    assert meta["config"].app_name == "demo-desktop"
    assert ONEFILE_MAGIC == b"VACPCK01"

    extracted = tmp_path / "extracted"
    OnefileBuilder.extract_to(executable, extracted)
    assert (extracted / "__main__.py").is_file()

    sig_report = OnefileBuilder.verify_signature(executable, target)
    if target.os_name == "darwin":
        assert sig_report.signed is True
        assert sig_report.verified is True

    cache = tmp_path / "vacpack-cache"
    env = {**os.environ, "XDG_CACHE_HOME": str(cache), "VACPACK_CACHE_DIR": str(cache), "PATH": ""}
    proc = subprocess.run(
        [str(executable), "two words", "42"],
        env=env,
        capture_output=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == 17, proc.stderr.decode(errors="replace")
    parsed = decode_json(proc.stdout)
    assert parsed[:2] == [23, ["two words", "42"]]

    second = CliRunner().invoke(build, args)
    assert second.exit_code == 0, second.output
    if not target.is_freethreaded:
        assert _sha256(executable) == first_digest
        return

    extracted_second = tmp_path / "extracted-second"
    OnefileBuilder.extract_to(executable, extracted_second)
    first_files = sorted(p.relative_to(extracted) for p in extracted.rglob("*") if p.is_file())
    second_files = sorted(p.relative_to(extracted_second) for p in extracted_second.rglob("*") if p.is_file())
    assert first_files == second_files
    for rel in first_files:
        if rel.suffix != ".pyc":
            assert _sha256(extracted / rel) == _sha256(extracted_second / rel), f"mismatch for {rel}"
