"""Verify offline vacpack runtime staging, macOS libpython relocation, bytecode, and entry kinds."""

import hashlib
import io
import os
import shutil
import subprocess
import sys
import sysconfig
import tarfile
from pathlib import Path
from typing import Literal
from zipfile import ZipFile

import pytest
from tools.scripts.sidecar_startup_bench import run_bench

from vertebra.build.packaging import BuildTarget, OnefileBuilder, OnefileConfig
from vertebra.build.packaging.standalone import EntryKind
from vertebra.utils.serializers import decode_json


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _wheel(
    output: Path, name: str = "fixture", tag: str = "py3-none-any", files: dict[str, bytes] | None = None
) -> Path:
    version = "1.0.0"
    stem = f"{name}-{version}.dist-info"
    files = {
        f"{name}.py": b"VALUE = 23\n",
        **(files or {}),
        f"{stem}/METADATA": f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n\n".encode(),
        f"{stem}/WHEEL": f"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: {tag}\n".encode(),
    }
    files[f"{stem}/RECORD"] = ("\n".join(f"{file},," for file in files) + f"\n{stem}/RECORD,,\n").encode()
    archive = output / f"{name}-{version}-{tag}.whl"
    with ZipFile(archive, "w") as zip_file:
        for file, content in files.items():
            zip_file.writestr(file, content)
    return archive


def _test_target() -> BuildTarget:
    version = f"{sys.version_info.major}.{sys.version_info.minor}"
    if sysconfig.get_config_var("Py_GIL_DISABLED"):
        version += "t"
    target = BuildTarget.detect_host(python_version=version)
    if target.os_name == "windows":
        pytest.skip("Native POSIX sidecar runtime tests require macOS or Linux")
    return target


def _runtime_member(member: tarfile.TarInfo) -> tarfile.TarInfo | None:
    if any(part in {"site-packages", "__pycache__"} for part in member.name.split("/")):
        return None
    return member


@pytest.fixture(scope="module")
def native_runtime(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, BuildTarget]:
    target = _test_target()
    base = Path(sys.base_prefix).resolve()
    library_name = sysconfig.get_config_var("LDLIBRARY")
    lib_dir = base / "lib"
    library = lib_dir / library_name if library_name else None
    tools = (
        ("uv", "cc", "otool", "install_name_tool", "codesign") if sys.platform == "darwin" else ("uv", "cc", "readelf")
    )
    if library is None or not library.is_file() or not all(shutil.which(tool) for tool in tools):
        pytest.skip("The native gate requires a relocatable shared Python build, uv, and platform tools")
    out = tmp_path_factory.mktemp("sidecar-offline-inputs")
    compiler_input = out / "server.c"
    compiler_input.write_text(
        "#include <stdlib.h>\n#include <string.h>\n"
        "extern void Py_Initialize(void);\n"
        "int main(int argc, char **argv) {\n"
        "    Py_Initialize();\n"
        '    const char *python = getenv("VERTEBRA_PYTHON_BIN");\n'
        '    const char *names[] = {"VERTEBRA_APP", "VERTEBRA_APP_ROOT", "PYTHONHOME", "PYTHONPATH"};\n'
        "    for (int i = 0; i < 4; i++) if (!getenv(names[i])) return 3;\n"
        '    return argc == 2 && strcmp(argv[1], "server") == 0 && python\n'
        '        && strstr(python, "/python/bin/python3") ? 19 : 2;\n'
        "}\n",
        encoding="utf-8",
    )
    server = out / "vertebra-server"
    cc_cmd = ["cc", str(compiler_input), str(library), "-o", str(server)]
    if sys.platform == "darwin":
        cc_cmd.insert(1, "-mmacosx-version-min=11.0")
    subprocess.run(cc_cmd, check=True, capture_output=True)
    archive = out / "target-runtime.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for child in (base / "bin", lib_dir):
            tar.add(child, arcname=f"python/{child.name}", filter=_runtime_member)
    return archive, server, target


def _build_offline_stage(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
    app_source: str,
    wheels: list[tuple[str, dict[str, bytes] | None]],
    *,
    entrypoint: str = "app:main",
    entry_kind: EntryKind | Literal["auto"] = "auto",
    compile_bytecode: Literal["none", "checked-hash", "unchecked-hash"] = "unchecked-hash",
    compression: Literal["gzip", "zstd"] | None = None,
    python_size: Literal["full", "standard", "minimal"] | None = None,
    min_macos_version: str | None = None,
    sign_mode: Literal["auto", "adhoc", "sign", "none"] = "none",
) -> Path:
    archive, server, target = native_runtime
    project = tmp_path / "project"
    project.mkdir(parents=True)
    (project / "pyproject.toml").write_text('[project]\nname = "demo-app"\nversion = "1.0.0"\n', encoding="utf-8")
    (project / "app.py").write_text(app_source, encoding="utf-8")
    wheelhouse = tmp_path / "wheelhouse"
    wheelhouse.mkdir()
    lock = tmp_path / "requirements.lock"
    lock.write_text(
        "".join(
            f"{name}==1.0.0 --hash=sha256:{_sha256(_wheel(wheelhouse, name, files=files))}\n" for name, files in wheels
        ),
        encoding="utf-8",
    )
    out_dir = tmp_path / "dist"
    result = OnefileBuilder.from_config(
        OnefileConfig(
            project_dir=project,
            target=target,
            entrypoint=entrypoint,
            entry_kind=entry_kind,
            server_binary=server,
            server_sha256=_sha256(server),
            runtime_archive=archive,
            runtime_sha256=_sha256(archive),
            wheelhouse=wheelhouse,
            requirements_lock=lock,
            offline=True,
            require_hashes=True,
            directory=out_dir,
            compile_bytecode=compile_bytecode,
            compression=compression,
            python_size=python_size,
            min_macos_version=min_macos_version,
            verify_compat=target.os_name != "linux",
            sign_mode=sign_mode,
        )
    ).pack(tmp_path / "demo-bin")
    assert result.directory_path is not None
    return result.directory_path


def _launch_staged(staged: Path, *args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [str(staged / "python" / "bin" / "python3"), "-I", "-B", str(staged / "__main__.py"), *args],
        env={**os.environ, "PATH": "", **(env or {})},
        check=False,
        capture_output=True,
    )


def test_stages_verified_target_python_relocates_macos_server_and_runs_offline(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
) -> None:
    """Offline vacpack staging installs hashed wheels, relocates macOS libpython, and runs without host PATH."""
    archive, server, target = native_runtime
    staged = _build_offline_stage(
        tmp_path,
        native_runtime,
        (
            "def main() -> int:\n"
            "    import fixture, sys\n"
            "    assert fixture.VALUE == 23 and sys.argv[1:] == ['check']\n"
            "    return 17\n"
        ),
        [("fixture", {"fixture_template.py": b"def broken(:\n"})],
    )
    manifest = decode_json((staged / "manifest.json").read_bytes())
    assert manifest["entry_kind"] == "command"
    assert manifest["target"]["rust_triple"] == target.rust_triple
    assert manifest["server_binary"] == "bin/vertebra-server"

    tag = sys.implementation.cache_tag
    app_pyc = staged / "app" / "__pycache__" / f"app.{tag}.pyc"
    assert app_pyc.is_file()
    assert app_pyc.read_bytes()[4:8] == b"\x01\x00\x00\x00"
    assert str(tmp_path).encode("utf-8") not in app_pyc.read_bytes()

    if target.os_name == "darwin":
        linked = subprocess.check_output(["otool", "-L", str(staged / "bin" / "vertebra-server")], text=True)
        assert "@loader_path/../python/lib/libpython" in linked
        subprocess.run(
            ["codesign", "--verify", str(staged / "bin" / "vertebra-server")], check=True, capture_output=True
        )

    launched = _launch_staged(staged, "check")
    assert launched.returncode == 17, launched.stderr.decode(errors="replace")

    project = tmp_path / "project"
    bad_lock = tmp_path / "bad.lock"
    bad_lock.write_text(f"fixture==1.0.0 --hash=sha256:{'0' * 64}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="uv command failed"):
        OnefileBuilder.from_config(
            OnefileConfig(
                project_dir=project,
                target=target,
                entrypoint="app:main",
                server_binary=server,
                server_sha256=_sha256(server),
                runtime_archive=archive,
                runtime_sha256=_sha256(archive),
                wheelhouse=tmp_path / "wheelhouse",
                requirements_lock=bad_lock,
                offline=True,
                require_hashes=True,
                sign_mode="none",
            )
        ).pack(tmp_path / "bad-bin")


def test_sidecar_rejects_uncompilable_application(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
) -> None:
    """Syntax errors in user application sources fail bytecode compilation loudly."""
    with pytest.raises(ValueError, match="Bytecode compilation failed"):
        _build_offline_stage(tmp_path, native_runtime, "def main(:\n", [("fixture", None)], entry_kind="command")


def test_server_kind_bootstrap_starts_server_without_importing_app(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Server-kind bootstrap imports only os/sys and execs vertebra-server without importing app."""
    log = tmp_path / "imports.log"
    log.touch()
    monkeypatch.setenv("IMPORT_LOG", str(log))
    source = (
        "import os\n"
        "with open(os.environ['IMPORT_LOG'], 'a') as stream:\n"
        "    stream.write('imported\\n')\n"
        "app = object()\n"
    )
    staged = _build_offline_stage(
        tmp_path / "server",
        native_runtime,
        source,
        [("fixture", None)],
        entrypoint="app:app",
    )
    assert decode_json((staged / "manifest.json").read_bytes())["entry_kind"] == "server"
    assert log.read_text(encoding="utf-8").splitlines() == ["imported"]
    bootstrap = (staged / "__main__.py").read_text(encoding="utf-8")
    for forbidden in ("import importlib", "import inspect", "pathlib"):
        assert forbidden not in bootstrap

    log.write_text("", encoding="utf-8")
    launched = _launch_staged(staged, "server", env={"IMPORT_LOG": str(log)})
    assert launched.returncode == 19, launched.stderr.decode(errors="replace")
    assert log.read_text(encoding="utf-8") == ""


def test_explicit_entry_kind_skips_build_time_import(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
) -> None:
    """Passing entry_kind='server' skips the build-time probe import."""
    source = "raise RuntimeError('import only at run time')\n"
    with pytest.raises(ValueError, match="--entry-kind server"):
        _build_offline_stage(tmp_path / "auto", native_runtime, source, [("fixture", None)], entrypoint="app:app")
    staged = _build_offline_stage(
        tmp_path / "explicit",
        native_runtime,
        source,
        [("fixture", None)],
        entrypoint="app:app",
        entry_kind="server",
    )
    assert decode_json((staged / "manifest.json").read_bytes())["entry_kind"] == "server"
    launched = _launch_staged(staged, "server")
    assert launched.returncode == 19, launched.stderr.decode(errors="replace")


@pytest.mark.parametrize("link", [None, "../../outside"])
def test_sidecar_rejects_archive_traversal(tmp_path: Path, link: str | None) -> None:
    """Confined vacpack archive extraction rejects path traversal and escaping symlinks."""
    target = _test_target()
    project = tmp_path / "project"
    project.mkdir()
    (project / "app.py").write_text("def main() -> int:\n    return 0\n", encoding="utf-8")
    archive = tmp_path / "unsafe.tar"
    with tarfile.open(archive, "w") as tar:
        if link is None:
            outside = tarfile.TarInfo("../outside")
            outside.size = 1
            tar.addfile(outside, io.BytesIO(b"x"))
        else:
            outside = tarfile.TarInfo("python/unsafe")
            outside.type = tarfile.SYMTYPE
            outside.linkname = link
            tar.addfile(outside)

    with pytest.raises(ValueError, match="escapes extraction root"):
        OnefileBuilder.from_config(
            OnefileConfig(
                project_dir=project,
                target=target,
                entrypoint="app:main",
                entry_kind="command",
                runtime_archive=archive,
                runtime_sha256=_sha256(archive),
                offline=True,
                sign_mode="none",
            )
        ).pack(tmp_path / "out-bin")
    assert not (tmp_path / "outside").exists()


def test_zstd_sidecar_and_minimal_python_run_offline(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
) -> None:
    """Build a zstd minimal-python sidecar offline, extract it, retain libpython, and run with PATH=''."""
    _, _, target = native_runtime
    app_source = (
        "def main() -> int:\n"
        "    import fixture, sys\n"
        "    assert fixture.VALUE == 23 and sys.argv[1:] == ['check']\n"
        "    return 17\n"
    )
    staged = _build_offline_stage(
        tmp_path,
        native_runtime,
        app_source,
        [("fixture", None)],
        compression="zstd",
        python_size="minimal",
        min_macos_version="13.0" if target.os_name == "darwin" else None,
        sign_mode="auto" if target.os_name == "darwin" else "none",
    )
    binary = tmp_path / "demo-bin"
    assert binary.is_file() and os.access(binary, os.X_OK)

    meta = OnefileBuilder.inspect_trailer(binary)
    assert meta["payload_size"] > 0
    with binary.open("rb") as stream:
        stream.seek(int(meta["payload_offset"]))
        assert stream.read(4) == b"\x28\xb5\x2f\xfd"

    extracted = tmp_path / "extracted"
    OnefileBuilder.extract_to(binary, extracted)
    assert (extracted / "__main__.py").is_file()

    host_stdlib = Path(sysconfig.get_path("stdlib"))
    if (host_stdlib / "turtle.py").is_file():
        staged_stdlib = staged / "python" / "lib" / f"python{target.python_version}"
        assert not (staged_stdlib / "turtle.py").exists()

    library_name = sysconfig.get_config_var("LDLIBRARY")
    assert library_name
    assert (staged / "python" / "lib" / library_name).is_file()
    assert (extracted / "python" / "lib" / library_name).is_file()

    cache = tmp_path / "vacpack-cache"
    runtime_home_env = f"{meta['config'].env_prefix}_RUNTIME_HOME"
    env = {**os.environ, "XDG_CACHE_HOME": str(cache), runtime_home_env: str(cache), "PATH": ""}
    launched = subprocess.run(
        [str(binary), "check"],
        env=env,
        check=False,
        capture_output=True,
        timeout=30,
    )
    assert launched.returncode == 17, launched.stderr.decode(errors="replace")
    assert cache.is_dir() and any(cache.iterdir())

    if target.os_name == "darwin":
        with pytest.raises(ValueError, match="target floor 10.15"):
            _build_offline_stage(
                tmp_path / "too-old-macos",
                native_runtime,
                app_source,
                [("fixture", None)],
                compression="zstd",
                python_size="minimal",
                min_macos_version="10.15",
            )


@pytest.mark.parametrize("compression", ["gzip", "zstd"])
def test_sidecar_startup_bench_runs_with_gzip_and_zstd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    compression: Literal["gzip", "zstd"],
) -> None:
    """Run the synthetic sidecar startup benchmark with gzip and zstd compression."""
    if sys.platform == "win32" or shutil.which("cc") is None:
        pytest.skip("sidecar_startup_bench requires POSIX and cc on PATH")
    monkeypatch.setenv("SIDECAR_RUNTIME_HOME", str(tmp_path / "runtime-cache"))
    result = run_bench(
        tmp_path,
        files=8,
        size_bytes=4096,
        runs=1,
        compression=compression,
        cache_dir=tmp_path / "launcher-cache",
    )
    assert result.compression == compression
    assert result.archive_bytes > 0
    assert result.launcher_bytes > result.archive_bytes
    archive_path = tmp_path / ("sidecar.tar.zst" if compression == "zstd" else "sidecar.tar.gz")
    expected_magic = b"\x28\xb5\x2f\xfd" if compression == "zstd" else b"\x1f\x8b"
    with archive_path.open("rb") as stream:
        assert stream.read(len(expected_magic)) == expected_magic
