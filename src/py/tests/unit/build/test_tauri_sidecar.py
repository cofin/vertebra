"""Exercise the native Tauri launcher and scope-target build flag boundaries."""

import os
import shutil
import signal
import subprocess
from pathlib import Path
from select import select

import pytest
from click.testing import CliRunner

from vertebra.build.packaging import BuildTarget, OnefileBuilder
from vertebra.cli.build import build
from vertebra.utils.serializers import decode_json, encode_json_bytes

from .test_sidecar_runtime import _sha256, _test_target, _wheel
from .test_sidecar_runtime import native_runtime as native_runtime


def test_tauri_sidecar_filename_uses_canonical_target_triple() -> None:
    alias = BuildTarget.resolve("darwin-arm64")
    triple = BuildTarget.resolve("aarch64-apple-darwin")
    windows = BuildTarget.resolve("windows-x64")
    linux = BuildTarget.resolve("linux-x64")
    assert OnefileBuilder.tauri_sidecar_filename("sample-app", alias) == "sample-app-aarch64-apple-darwin"
    assert OnefileBuilder.tauri_sidecar_filename("sample-app", alias) == OnefileBuilder.tauri_sidecar_filename(
        "sample-app", triple
    )
    assert OnefileBuilder.tauri_sidecar_filename("sample-app", windows) == "sample-app-x86_64-pc-windows-msvc.exe"
    assert OnefileBuilder.tauri_sidecar_filename("sample-app", linux) == "sample-app-x86_64-unknown-linux-gnu"
    for name in ("", ".", "..", "../unsafe", "unsafe/name", "C:\\unsafe", "--bad", "nul"):
        with pytest.raises(ValueError, match="project name"):
            OnefileBuilder.tauri_sidecar_filename(name, windows)


def test_native_cli_requires_both_packaging_flags_and_explicit_inputs(tmp_path: Path) -> None:
    runner = CliRunner()
    common = ["--project-dir", str(tmp_path)]
    bad = runner.invoke(build, [*common, "--tauri-sidecar", "--onefile"])
    assert bad.exit_code != 0 and "--standalone --onefile" in bad.output
    missing = runner.invoke(build, [*common, "--tauri-sidecar", "--standalone", "--onefile"])
    assert missing.exit_code != 0 and "--runtime-archive" in missing.output
    ordinary = runner.invoke(build, [*common, "--runtime-sha256", "0" * 64])
    assert ordinary.exit_code != 0 and "--tauri-sidecar" in ordinary.output
    assert not (tmp_path / "src-tauri").exists()


def test_native_builder_preserves_prior_binary_when_staged_server_hash_changed(tmp_path: Path) -> None:
    target = _test_target()
    stage = tmp_path / "stage"
    for name in ("runtime/bin/python3", "bin/vertebra-server", "__main__.py"):
        artifact = stage / name
        artifact.parent.mkdir(parents=True, exist_ok=True)
        artifact.write_bytes(b"file bytes")
        artifact.chmod(0o700)
    (stage / "site-packages").mkdir()
    (stage / "manifest.json").write_bytes(
        encode_json_bytes(
            {
                "runtime": {"python": "runtime/bin/python3", "server_sha256": "0" * 64},
                "target": {"rust_triple": target.rust_triple, "python_version": target.python_version},
                "server_binary": "bin/vertebra-server",
            }
        )
    )
    current = tmp_path / "published-sidecar"
    current.write_bytes(b"original executable")
    with pytest.raises(ValueError, match="manifest checksum"):
        OnefileBuilder(stage, target).build_native_sidecar(current)
    assert current.read_bytes() == b"original executable"


def test_native_tauri_binary_executes_without_host_python_and_reuses_private_payload(
    tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget]
) -> None:
    if shutil.which("cargo") is None:
        pytest.skip("Native Tauri build requires the cached Rust toolchain")
    archive, server, target = native_runtime
    project = tmp_path / "app"
    project.mkdir()
    (project / "pyproject.toml").write_text('[project]\nname = "demo-desktop"\nversion = "1.0.0"\n')
    (project / "app.py").write_text(
        "import json, os, sys, time\n"
        "from pathlib import Path\n"
        "def main():\n"
        "    from fixture import VALUE\n"
        "    if sys.argv[1] == 'wait':\n"
        "        print(os.getpid(), flush=True)\n"
        "        time.sleep(60)\n"
        "    print(json.dumps([VALUE, sys.argv[1:], str(Path.cwd())]))\n"
        "    return 17\n"
    )
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    wheel = _wheel(wheels)
    lock = tmp_path / "requirements.lock"
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{_sha256(wheel)}\n")
    args = [
        "--project-dir",
        str(project),
        "--target",
        target.rust_triple,
        "--python-version",
        target.python_version,
        "--standalone",
        "--onefile",
        "--tauri-sidecar",
        "--entrypoint",
        "app:main",
        "--runtime-archive",
        str(archive),
        "--runtime-sha256",
        _sha256(archive),
        "--wheelhouse",
        str(wheels),
        "--requirements-lock",
        str(lock),
        "--server-binary",
        str(server),
        "--server-sha256",
        _sha256(server),
    ]
    result = CliRunner().invoke(build, args)
    assert result.exit_code == 0, result.output
    executable = project / "src-tauri" / "binaries" / f"demo-desktop-{target.rust_triple}"
    assert executable.is_file() and os.access(executable, os.X_OK)
    digest = _sha256(executable)
    if target.os_name == "darwin":
        with executable.open("rb") as binary:
            assert binary.read(4) == b"\xcf\xfa\xed\xfe"
        subprocess.run(["codesign", "--force", "--sign", "-", str(executable)], check=True, capture_output=True)
        subprocess.run(["codesign", "--verify", "--strict", str(executable)], check=True, capture_output=True)
    else:
        with executable.open("rb") as binary:
            assert binary.read(4) == b"\x7fELF"

    cache = tmp_path / "application" / "nested" / "cache"
    env = {**os.environ, "VERTEBRA_CACHE_DIR": str(cache), "PATH": ""}
    unsafe = tmp_path / "unsafe-cache"
    unsafe.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (unsafe / "sidecar").symlink_to(outside, target_is_directory=True)
    rejected = subprocess.run(
        [str(executable), "unsafe"], env={**env, "VERTEBRA_CACHE_DIR": str(unsafe)}, capture_output=True, check=False
    )
    assert rejected.returncode != 0 and b"cache" in rejected.stderr
    assert list(outside.iterdir()) == []
    processes = [
        subprocess.Popen(
            [str(executable), "two words", str(number)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        for number in range(2)
    ]
    try:
        for number, process in enumerate(processes):
            stdout, stderr = process.communicate(timeout=15)
            assert process.returncode == 17, stderr.decode()
            assert decode_json(stdout)[:2] == [23, ["two words", str(number)]]
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
    root = cache / "sidecar"
    (payload,) = root.iterdir()
    assert len(payload.name) == 64
    assert root.stat().st_mode & 0o077 == 0
    assert payload.stat().st_mode & 0o077 == 0
    inode = (payload / "__main__.py").stat().st_ino
    restarted = subprocess.run([str(executable), "restart"], env=env, capture_output=True, check=False, timeout=15)
    assert restarted.returncode == 17 and (payload / "__main__.py").stat().st_ino == inode
    assert decode_json(restarted.stdout)[2] == str(payload / "app")

    extra = payload / "runtime" / "lib" / "unexpected-cache-file"
    extra.touch(exist_ok=False)
    refused = subprocess.run([str(executable), "extra"], env=env, capture_output=True, check=False, timeout=15)
    assert refused.returncode == 1 and b"unexpected cache path" in refused.stderr
    assert refused.stdout == b""
    extra.unlink()

    extra.symlink_to(outside, target_is_directory=True)
    refused = subprocess.run([str(executable), "extra-link"], env=env, capture_output=True, check=False, timeout=15)
    assert refused.returncode == 1 and b"unexpected cache path" in refused.stderr
    assert list(outside.iterdir()) == []
    extra.unlink()

    linked = outside / "bootstrap"
    linked.hardlink_to(payload / "__main__.py")
    refused = subprocess.run([str(executable), "linked"], env=env, capture_output=True, check=False, timeout=15)
    assert refused.returncode == 1 and b"cache file is not private" in refused.stderr
    linked.unlink()

    with subprocess.Popen(
        [str(executable), "wait"], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    ) as running:
        assert running.stdout is not None
        try:
            assert select([running.stdout], [], [], 15)[0], "The native application did not start"
            assert running.stdout.readline().strip() == str(running.pid)
            running.terminate()
            assert running.wait(timeout=5) == -signal.SIGTERM
        finally:
            if running.poll() is None:
                running.kill()

    (payload / "app" / "app.py").write_text('raise RuntimeError("unverified replaced file")\n')
    refused = subprocess.run([str(executable), "tampered"], env=env, capture_output=True, check=False, timeout=15)
    assert refused.returncode != 0 and b"integrity" in refused.stderr

    second = CliRunner().invoke(build, args)
    assert second.exit_code == 0, second.output
    assert _sha256(executable) == digest
