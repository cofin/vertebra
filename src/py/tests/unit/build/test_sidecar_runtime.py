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
from typing import Literal
from zipfile import ZipFile

import pytest

from vertebra.build.packaging import BuildTarget, StandaloneBuilder
from vertebra.build.packaging.standalone import EntryKind, _staged_paths
from vertebra.utils.module_loader import import_optional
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
        '    const char *names[] = {"VERTEBRA_APP", "VERTEBRA_APP_ROOT", "PYTHONHOME", "PYTHONPATH"};\n'
        "    for (int i = 0; i < 4; i++) if (!getenv(names[i])) return 3;\n"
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
        "    return 17\n",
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
    assert manifest["entry_kind"] == "command"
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


def _sidecar(
    tmp_path: Path,
    native_runtime: tuple[Path, Path, BuildTarget],
    app_source: str,
    wheels: list[tuple[str, dict[str, bytes] | None]],
    *,
    entrypoint: str = "app:main",
    entry_kind: EntryKind | Literal["auto"] = "auto",
) -> Path:
    archive, server, target = native_runtime
    project = tmp_path / "project"
    project.mkdir(parents=True)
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
    return StandaloneBuilder(project, target, entrypoint, server_binary=server).build_sidecar(
        tmp_path / "dist",
        runtime_archive=archive,
        runtime_sha256=_sha256(archive),
        wheelhouse=wheelhouse,
        requirements_lock=lock,
        server_sha256=_sha256(server),
        entry_kind=entry_kind,
    )


def _launch(staged: Path, *args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [str(staged / "runtime/bin/python3"), "-I", "-S", "-B", str(staged / "__main__.py"), *args],
        env={**os.environ, "PATH": "", **(env or {})},
        check=False,
        capture_output=True,
    )


def _staged_stdlib(staged: Path) -> Path:
    (stdlib,) = {path.parent for path in (staged / "runtime" / "lib").glob("python3*/os.py")}
    return stdlib


def test_sidecar_stages_unchecked_hash_bytecode(tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget]) -> None:
    staged = _sidecar(
        tmp_path,
        native_runtime,
        "def main():\n    import fixture\n    return fixture.VALUE - 6\n",
        [("fixture", {"fixture_template.py": b"def broken(:\n"})],
    )
    tag = sys.implementation.cache_tag
    stdlib = _staged_stdlib(staged)
    assert (staged / "site-packages" / "fixture_template.py").is_file()
    assert not (staged / "site-packages" / "__pycache__" / f"fixture_template.{tag}.pyc").exists()
    bytecode = [
        staged / "app" / "__pycache__" / f"app.{tag}.pyc",
        staged / "site-packages" / "__pycache__" / f"fixture.{tag}.pyc",
        stdlib / "__pycache__" / f"os.{tag}.pyc",
    ]
    for path in bytecode:
        assert path.read_bytes()[4:8] == b"\x01\x00\x00\x00", path
    assert not any(path.parent.name != "__pycache__" for path in (staged / "app").rglob("*.pyc"))
    assert not (stdlib / "test" / "__pycache__").exists()
    manifest = decode_json((staged / "manifest.json").read_bytes())
    assert manifest["compiled_modules"] == sum(1 for _ in (staged / "app").rglob("*.pyc"))

    python = str(staged / "runtime/bin/python3")
    source = staged / "site-packages" / "fixture.py"
    original = source.read_bytes()
    source.write_bytes(b"VALUE = 99\n")
    try:
        probe = subprocess.run(
            [
                python,
                "-I",
                "-S",
                "-B",
                "-c",
                (
                    f"import sys; sys.path.insert(0, {str(staged / 'site-packages')!r}); import fixture; "
                    "print(fixture.VALUE, fixture.__cached__)"
                ),
            ],
            env={**os.environ, "PATH": ""},
            check=True,
            capture_output=True,
            text=True,
        )
    finally:
        source.write_bytes(original)
    value, cached = probe.stdout.split()
    assert value == "23" and Path(cached) == bytecode[1]

    before = _staged_paths(staged)
    launched = subprocess.run(
        [python, "-I", "-S", str(staged / "__main__.py")],
        check=False,
        env={**os.environ, "PATH": ""},
        capture_output=True,
    )
    assert launched.returncode == 17, launched.stderr.decode()
    assert _staged_paths(staged) == before


def test_sidecar_rejects_uncompilable_application(
    tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget]
) -> None:
    with pytest.raises(ValueError, match="compile the application"):
        _sidecar(tmp_path, native_runtime, "def main(:\n", [("fixture", None)], entry_kind="command")


def test_server_kind_bootstrap_starts_server_without_importing_the_app(
    tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget], monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "imports.log"
    log.touch()
    monkeypatch.setenv("IMPORT_LOG", str(log))
    source = (
        "import os\n"
        "with open(os.environ['IMPORT_LOG'], 'a') as stream:\n"
        "    stream.write('imported\\n')\n"
        "app = object()\n"
    )
    staged = _sidecar(tmp_path / "server", native_runtime, source, [("fixture", None)], entrypoint="app:app")
    assert decode_json((staged / "manifest.json").read_bytes())["entry_kind"] == "server"
    assert log.read_text().splitlines() == ["imported"]
    bootstrap = (staged / "__main__.py").read_text()
    for forbidden in ("import importlib", "import inspect", "import subprocess", "pathlib"):
        assert forbidden not in bootstrap
    log.write_text("")
    launched = _launch(staged, "server", env={"IMPORT_LOG": str(log)})
    assert launched.returncode == 19, launched.stderr.decode()
    assert log.read_text() == ""

    rejected = _sidecar(
        tmp_path / "command",
        native_runtime,
        source,
        [("fixture", None)],
        entrypoint="app:app",
        entry_kind="command",
    )
    refused = _launch(rejected, "server", env={"IMPORT_LOG": str(log)})
    assert refused.returncode == 1 and b"not a zero-argument command" in refused.stderr


def test_explicit_entry_kind_skips_the_build_time_import(
    tmp_path: Path, native_runtime: tuple[Path, Path, BuildTarget]
) -> None:
    source = "raise RuntimeError('import only at run time')\n"
    with pytest.raises(ValueError, match="--entry-kind server"):
        _sidecar(tmp_path / "auto", native_runtime, source, [("fixture", None)], entrypoint="app:app")
    staged = _sidecar(
        tmp_path / "explicit", native_runtime, source, [("fixture", None)], entrypoint="app:app", entry_kind="server"
    )
    assert decode_json((staged / "manifest.json").read_bytes())["entry_kind"] == "server"
    launched = _launch(staged, "server")
    assert launched.returncode == 19, launched.stderr.decode()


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
