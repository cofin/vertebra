"""Verify offline runtime staging with target-compatible interpreters and hashed wheels."""

import hashlib
import io
import os
import shutil
import subprocess
import sys
import sysconfig
import tarfile
from pathlib import Path
from zipfile import ZipFile

import pytest

from vertebra.build.packaging import BuildTarget, StandaloneBuilder
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _wheel(output: Path, name: str = "fixture", tag: str = "py3-none-any") -> Path:
    version = "1.0.0"
    stem = f"{name}-{version}.dist-info"
    files = {
        f"{name}.py": b"VALUE = 23\n",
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
    if target.rust_triple not in {"aarch64-apple-darwin", "x86_64-unknown-linux-gnu"}:
        pytest.skip("This test uses a native sidecar staging target")
    return target


@pytest.fixture(scope="module")
def native_runtime(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, BuildTarget]:
    target = _test_target()
    base = Path(sys.base_prefix).resolve()
    library_name = sysconfig.get_config_var("LDLIBRARY")
    lib_dir = base / "lib"
    library = lib_dir / library_name
    tools = (
        ("uv", "cc", "otool", "install_name_tool", "codesign") if sys.platform == "darwin" else ("uv", "cc", "readelf")
    )
    if not (base / "BUILD").is_file() or not library.is_file() or not all(shutil.which(tool) for tool in tools):
        pytest.skip("The native gate requires a relocatable shared Python build, uv, and platform tools")
    out = tmp_path_factory.mktemp("sidecar-offline-inputs")
    compiler_input = out / "server.c"
    compiler_input.write_text(
        "#include <stdlib.h>\n#include <string.h>\n"
        "extern void Py_Initialize(void);\n"
        "int main(int argc, char **argv) {\n"
        "    Py_Initialize();\n"
        '    const char *python = getenv("VERTEBRA_PYTHON_BIN");\n'
        '    return argc == 2 && strcmp(argv[1], "server") == 0 && python\n'
        '        && strstr(python, "/runtime/bin/python3") ? 19 : 2;\n'
        "}\n"
    )
    server = out / "vertebra-server"
    subprocess.run(["cc", str(compiler_input), str(library), "-o", str(server)], check=True, capture_output=True)
    archive = out / "target-runtime.tar"
    with tarfile.open(archive, "w") as tar:
        for child in (base / "bin", lib_dir, base / "BUILD"):
            tar.add(child, arcname=f"python/{child.name}", filter=_runtime_member)
    if zstd := import_optional("zstandard"):
        compressed = archive.with_suffix(".tar.zst")
        with (
            archive.open("rb") as source,
            compressed.open("wb") as output,
            zstd.ZstdCompressor().stream_writer(output) as encoder,
        ):
            shutil.copyfileobj(source, encoder)
        archive = compressed
    return archive, server, target


def _runtime_member(member: tarfile.TarInfo) -> tarfile.TarInfo | None:
    if any(part in {"site-packages", "__pycache__"} for part in member.name.split("/")):
        return None
    return member


def test_sidecar_staging_replaces_only_complete_generated_output(
    tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget]
) -> None:
    archive, server, target = native_runtime
    project = tmp_path / "project"
    project.mkdir()
    (project / "app.py").write_text("def main(): return 0\n", encoding="utf-8")
    wheelhouse = tmp_path / "wheelhouse"
    wheelhouse.mkdir()
    wheel = _wheel(wheelhouse)
    lock = tmp_path / "requirements.lock"
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{_sha256(wheel)}\n", encoding="utf-8")
    builder = StandaloneBuilder(project, target, "app:main", server_binary=server)
    output = tmp_path / "target"
    output.mkdir()
    user_file = output / "notes.md"
    user_file.write_bytes(b"User notes")

    def build() -> Path:
        return builder.build_sidecar(
            output,
            runtime_archive=archive,
            runtime_sha256=_sha256(archive),
            wheelhouse=wheelhouse,
            requirements_lock=lock,
            server_sha256=_sha256(server),
        )

    with pytest.raises(ValueError, match="generated Tauri sidecar output"):
        build()
    assert user_file.read_bytes() == b"User notes"
    assert not (output / "manifest.json").exists()

    user_file.unlink()
    staged = build()
    manifest = (staged / "manifest.json").read_bytes()
    assert build() == staged
    assert (staged / "manifest.json").read_bytes() == manifest

    user_file.write_bytes(b"User notes inside a generated sidecar")
    with pytest.raises(ValueError, match="generated Tauri sidecar output"):
        build()
    assert user_file.read_bytes() == b"User notes inside a generated sidecar"
    assert (staged / "manifest.json").read_bytes() == manifest


def test_stages_and_runs_verified_target_python_with_no_host_python(
    tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget]
) -> None:
    archive, server, target = native_runtime
    project = tmp_path / "project"
    project.mkdir()
    app = project / "app.py"
    app.write_text(
        "def main():\n"
        "    import fixture, sys\n"
        "    assert fixture.VALUE == 23 and sys.argv[1:] == ['check']\n"
        "    assert '/runtime/' in sys.executable and '/site-packages/' in fixture.__file__\n"
        "    return 17\n"
        "import sys\n"
        "if sys.argv[1:] == ['server']:\n"
        "    main = object()\n",
        encoding="utf-8",
    )
    wheelhouse = tmp_path / "wheelhouse"
    wheelhouse.mkdir()
    wheel = _wheel(wheelhouse)
    lock = tmp_path / "requirements.lock"
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{_sha256(wheel)}\n", encoding="utf-8")
    target_dir = tmp_path / "dist"
    builder = StandaloneBuilder(project, target, "app:main", server_binary=server)

    staged = builder.build_sidecar(
        target_dir,
        runtime_archive=archive,
        runtime_sha256=_sha256(archive),
        wheelhouse=wheelhouse,
        requirements_lock=lock,
        server_sha256=_sha256(server),
    )
    manifest = decode_json((staged / "manifest.json").read_bytes())
    assert manifest["target"]["rust_triple"] == target.rust_triple
    assert manifest["runtime"]["python"] == "runtime/bin/python3"
    assert (staged / "site-packages" / "fixture.py").is_file()
    assert not any(path.is_symlink() for path in staged.rglob("*"))
    if target.os_name == "darwin":
        linked = subprocess.check_output(["otool", "-L", str(staged / "bin/vertebra-server")], text=True)
        assert f"@loader_path/../{manifest['runtime']['library']}" in linked
        subprocess.run(["codesign", "--verify", str(staged / "bin/vertebra-server")], check=True, capture_output=True)
    result = subprocess.run(
        [str(staged / "runtime/bin/python3"), "-I", "-S", str(staged / "__main__.py"), "check"],
        env={**os.environ, "PATH": ""},
        check=False,
        capture_output=True,
    )
    assert result.returncode == 17, result.stderr.decode()
    launched = subprocess.run(
        [str(staged / "runtime/bin/python3"), "-I", "-S", str(staged / "__main__.py"), "server"],
        env={**os.environ, "PATH": ""},
        check=False,
        capture_output=True,
    )
    assert launched.returncode == 19, launched.stderr.decode()
    before = (staged / "manifest.json").read_bytes()
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{'0' * 64}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="offline wheel"):
        builder.build_sidecar(
            target_dir,
            runtime_archive=archive,
            runtime_sha256=_sha256(archive),
            wheelhouse=wheelhouse,
            requirements_lock=lock,
            server_sha256=_sha256(server),
        )
    assert (staged / "manifest.json").read_bytes() == before

    wheel.unlink()
    wrong_abi = _wheel(wheelhouse, tag="cp310-cp310-manylinux_2_31_x86_64")
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{_sha256(wrong_abi)}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="offline wheel"):
        builder.build_sidecar(
            target_dir,
            runtime_archive=archive,
            runtime_sha256=_sha256(archive),
            wheelhouse=wheelhouse,
            requirements_lock=lock,
            server_sha256=_sha256(server),
        )
    assert (staged / "manifest.json").read_bytes() == before


@pytest.mark.parametrize("link", [None, "../../outside"])
def test_sidecar_rejects_archive_traversal_and_non_lock_sources(tmp_path: Path, link: str | None) -> None:
    target = _test_target()
    app = tmp_path / "project"
    app.mkdir()
    server = tmp_path / "server"
    server.write_bytes(b"invalid binary")
    wheelhouse = tmp_path / "wheels"
    wheelhouse.mkdir()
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
    builder = StandaloneBuilder(app, target, server_binary=server)
    lock = tmp_path / "requirements.lock"
    lock.write_text("fixture @ https://example.invalid/fixture.whl\n")

    def build() -> Path:
        return builder.build_sidecar(
            tmp_path / "dist",
            runtime_archive=archive,
            runtime_sha256=_sha256(archive),
            wheelhouse=wheelhouse,
            requirements_lock=lock,
            server_sha256=_sha256(server),
        )

    with pytest.raises(ValueError, match="pinned"):
        build()
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{'1' * 64}\n")
    with pytest.raises(ValueError, match="Unsafe runtime archive"):
        build()
    assert not (tmp_path / "outside").exists()
    assert not (tmp_path / "dist").exists()


def test_sidecar_rejects_mismatched_target_interpreter_version(
    tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget]
) -> None:
    archive, server, detected = native_runtime
    other_version = "3.13" if detected.python_version != "3.13" else "3.12"
    target = BuildTarget.resolve(detected.rust_triple, python_version=other_version)
    project = tmp_path / "project"
    project.mkdir()
    wheelhouse = tmp_path / "wheelhouse"
    wheelhouse.mkdir()
    lock = tmp_path / "requirements.lock"
    lock.write_text(f"fixture==1.0.0 --hash=sha256:{'0' * 64}\n")
    builder = StandaloneBuilder(project, target, server_binary=server)
    with pytest.raises(ValueError, match="Python ABI"):
        builder.build_sidecar(
            tmp_path / "dist",
            runtime_archive=archive,
            runtime_sha256=_sha256(archive),
            wheelhouse=wheelhouse,
            requirements_lock=lock,
            server_sha256=_sha256(server),
        )
