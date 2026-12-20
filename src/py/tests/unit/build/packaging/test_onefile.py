"""Unit tests for vertebra.build.packaging.onefile compression, determinism, and streaming."""

import hashlib
import os
import subprocess
import sys
import tracemalloc
import types
import zlib
from pathlib import Path
from typing import Any, cast

import pytest
from click.testing import CliRunner

import vertebra.build.packaging.onefile as onefile_mod
from vertebra.build.packaging import BuildTarget, OnefileBuilder
from vertebra.cli.build import build as build_command
from vertebra.typing import MissingDependencyError


def test_onefile_builder_compression_defaults_zstd_and_backtick_escaping(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify OnefileBuilder defaults to zlib, supports zstd via CLI, and escapes shell backticks."""
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    (dist_dir / "__main__.py").write_text("import sys\nsys.exit(0)\n", encoding="utf-8")
    (dist_dir / "manifest.json").write_text("{}", encoding="utf-8")
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")

    class _FakeZstdWriter:
        def __init__(self, writer: Any) -> None:
            self.writer = writer
            self.buffer = bytearray()

        def write(self, data: bytes) -> int:
            self.buffer += data
            return len(data)

        def close(self) -> None:
            self.writer.write(zlib.compress(bytes(self.buffer), level=1))

        def __enter__(self) -> "_FakeZstdWriter":
            return self

        def __exit__(self, *exc: object) -> None:
            self.close()

    class _FakeZstdCompressor:
        def __init__(self, *, level: int = 19, threads: int = 0) -> None:
            self.level = level
            self.threads = threads

        def stream_writer(self, writer: Any, *, size: int = -1, closefd: bool = True) -> _FakeZstdWriter:
            assert size > 0 and not closefd and self.threads >= 1
            return _FakeZstdWriter(writer)

    class _FakeZstdDecompressor:
        def decompress(self, data: bytes) -> bytes:
            return zlib.decompress(data)

    fake_zstd: Any = types.ModuleType("zstandard")
    fake_zstd.ZstdCompressor = _FakeZstdCompressor
    fake_zstd.ZstdDecompressor = _FakeZstdDecompressor

    with pytest.raises(ValueError, match="Unsupported onefile compression"):
        OnefileBuilder(dist_dir, target, compression=cast("Any", "lz4"))

    monkeypatch.setitem(sys.modules, "zstandard", fake_zstd)
    default_bin = tmp_path / "default-bin"
    OnefileBuilder(dist_dir, target).build(default_bin)
    raw_default = default_bin.read_bytes()
    meta_default = OnefileBuilder.inspect_trailer(default_bin)
    payload_default = raw_default[meta_default["stub_size"] : meta_default["stub_size"] + meta_default["payload_size"]]
    assert payload_default[:4] == b"ZLIB"

    zstd_bin = tmp_path / "zstd-bin"
    OnefileBuilder(dist_dir, target, compression="zstd").build(zstd_bin)
    raw_zstd = zstd_bin.read_bytes()
    meta_zstd = OnefileBuilder.inspect_trailer(zstd_bin)
    payload_zstd = raw_zstd[meta_zstd["stub_size"] : meta_zstd["stub_size"] + meta_zstd["payload_size"]]
    assert payload_zstd[:4] == b"ZSTD"
    extracted_zstd = tmp_path / "extracted_zstd"
    OnefileBuilder.extract_to(zstd_bin, extracted_zstd)
    assert (extracted_zstd / "__main__.py").is_file()

    project_dir = tmp_path / "cli_comp_app"
    (project_dir / "app").mkdir(parents=True)
    (project_dir / "pyproject.toml").write_text('[project]\nname = "comp-app"\nversion = "0.1.0"\n', encoding="utf-8")
    (project_dir / "app" / "__init__.py").write_text('"""App."""\n', encoding="utf-8")
    cli_zstd_bin = tmp_path / "cli-zstd-bin"
    res = CliRunner().invoke(
        build_command,
        [
            "--project-dir",
            str(project_dir),
            "--standalone",
            "--onefile",
            "--compression",
            "zstd",
            "--target",
            "linux-x86_64",
            "--output",
            str(cli_zstd_bin),
        ],
    )
    assert res.exit_code == 0, res.output
    cli_meta = OnefileBuilder.inspect_trailer(cli_zstd_bin)
    cli_raw = cli_zstd_bin.read_bytes()
    cli_payload = cli_raw[cli_meta["stub_size"] : cli_meta["stub_size"] + cli_meta["payload_size"]]
    assert cli_payload[:4] == b"ZSTD"

    monkeypatch.delitem(sys.modules, "zstandard", raising=False)
    monkeypatch.setattr("vertebra.build.packaging.onefile.ensure_module", _raise_missing_zstd)
    with pytest.raises(MissingDependencyError, match="zstandard") as exc_info:
        OnefileBuilder(dist_dir, target, compression="zstd").build(tmp_path / "missing-zstd-bin")
    assert exc_info.value.install_package == "zstandard"

    sample_code = 'import sys\nsys.stdout.write("`backticks`")\n'
    quoted = OnefileBuilder._quote_python_code(sample_code)
    proc = subprocess.run(
        ["/bin/sh", "-c", f"{sys.executable} -c {quoted}"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == "`backticks`"


def _payload_tree(root: Path, files: dict[str, bytes]) -> Path:
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return root


def test_onefile_payload_is_deterministic(tmp_path: Path) -> None:
    """Two onefile builds of one tree produce byte-identical executables."""
    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n", "pkg/data.txt": b"x" * 5000})
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    first = OnefileBuilder(dist, target).build(tmp_path / "first")
    second = OnefileBuilder(dist, target).build(tmp_path / "second")
    assert first.read_bytes() == second.read_bytes()
    assert sorted(path.name for path in tmp_path.iterdir()) == ["dist", "first", "second"]


def test_zstd_payload_is_identical_across_worker_counts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Zstd payload bytes do not depend on the worker count and extract through the onefile extractor."""
    pytest.importorskip("zstandard")
    dist = _payload_tree(
        tmp_path / "dist",
        {"__main__.py": b"raise SystemExit(0)\n", "pkg/noise.bin": os.urandom(3 * 1024 * 1024)},
    )
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    builder = OnefileBuilder(dist, target, compression="zstd")
    payloads = []
    for threads in (1, 4):
        monkeypatch.setattr(onefile_mod, "_zstd_threads", lambda threads=threads: threads)
        sink = tmp_path / f"payload-{threads}.bin"
        with sink.open("wb") as stream:
            digest, length = builder._write_payload(stream, dereference=False)
        data = sink.read_bytes()
        assert data[:4] == b"ZSTD" and len(data) == length and hashlib.sha256(data).digest() == digest
        payloads.append(data)
    assert payloads[0] == payloads[1]
    executable = builder.build(tmp_path / "zstd-bin")
    OnefileBuilder.extract_to(executable, tmp_path / "extracted")
    assert (tmp_path / "extracted" / "pkg" / "noise.bin").read_bytes() == (dist / "pkg" / "noise.bin").read_bytes()


def test_payload_streams_without_holding_the_archive(tmp_path: Path) -> None:
    """A zlib payload for a 24 MiB tree streams with a Python allocation peak below 8 MiB."""
    dist = _payload_tree(
        tmp_path / "dist",
        {f"pkg/blob_{index}.bin": os.urandom(4 * 1024 * 1024) for index in range(6)},
    )
    builder = OnefileBuilder(dist, BuildTarget.resolve("linux-x86_64", python_version="3.12"))
    with (tmp_path / "payload.bin").open("wb") as stream:
        tracemalloc.start()
        try:
            _, length = builder._write_payload(stream, dereference=False)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    assert length > 24 * 1024 * 1024
    assert peak < 8 * 1024 * 1024


def _raise_missing_zstd(
    module_name: str,
    *,
    package: str | None = None,
    extra: str | None = None,
    install_package: str | None = None,
) -> object:
    """Test helper raising MissingDependencyError for absent zstandard."""
    _ = module_name
    raise MissingDependencyError(package or "zstandard", install_package=install_package, extra=extra)


def test_onefile_inspect_trailer_and_extract_avoid_read_bytes_and_reject_corruption(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """inspect_trailer and extract_to seek the 48-byte footer and stream-hash without Path.read_bytes."""
    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"print('ok')\n", "data.bin": b"a" * 150_000})
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")
    binary = OnefileBuilder(dist, target).build(tmp_path / "app-bin")
    original_bytes = binary.read_bytes()

    truncated = tmp_path / "truncated-bin"
    truncated.write_bytes(b"short")

    bad_magic = tmp_path / "bad-magic-bin"
    bad_magic.write_bytes(original_bytes[:-48] + b"BADMAGIC" + original_bytes[-40:])

    tampered = tmp_path / "tampered-bin"
    tampered_buf = bytearray(original_bytes)
    tampered_buf[-60] ^= 0xFF
    tampered.write_bytes(bytes(tampered_buf))

    def _forbid_read_bytes(self: Path) -> bytes:
        raise AssertionError(f"Path.read_bytes() must not be called on {self}")

    monkeypatch.setattr(Path, "read_bytes", _forbid_read_bytes)

    meta = OnefileBuilder.inspect_trailer(binary)
    assert meta["payload_size"] > 0
    assert meta["stub_size"] > 0
    assert len(meta["sha256"]) == 64

    extracted = tmp_path / "extracted"
    OnefileBuilder.extract_to(binary, extracted)
    assert (extracted / "__main__.py").is_file()

    with pytest.raises(ValueError, match="Binary too small"):
        OnefileBuilder.inspect_trailer(truncated)
    with pytest.raises(ValueError, match="Invalid onefile trailer magic"):
        OnefileBuilder.inspect_trailer(bad_magic)
    with pytest.raises(ValueError, match="SHA-256 payload digest mismatch"):
        OnefileBuilder.inspect_trailer(tampered)


def test_onefile_zstd_single_tar_pass_and_atomic_replace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Zstd builds run _write_tar once and commit outputs via Path.replace, preserving existing files on error."""
    dist = _payload_tree(tmp_path / "dist", {"__main__.py": b"raise SystemExit(0)\n", "pkg/a.txt": b"hello" * 200})
    target = BuildTarget.resolve("linux-x86_64", python_version="3.12")

    class _FakeZstdWriter:
        def __init__(self, writer: Any) -> None:
            self.writer = writer
            self.buffer = bytearray()

        def write(self, data: bytes) -> int:
            self.buffer += data
            return len(data)

        def __enter__(self) -> "_FakeZstdWriter":
            return self

        def __exit__(self, *exc: object) -> None:
            self.writer.write(zlib.compress(bytes(self.buffer), level=1))

    class _FakeZstdCompressor:
        def __init__(self, *, level: int = 19, threads: int = 0) -> None:
            self.level = level
            self.threads = threads

        def stream_writer(self, writer: Any, *, size: int = -1, closefd: bool = True) -> _FakeZstdWriter:
            assert size > 0 and not closefd
            return _FakeZstdWriter(writer)

    fake_zstd: Any = types.ModuleType("zstandard")
    fake_zstd.ZstdCompressor = _FakeZstdCompressor
    monkeypatch.setitem(sys.modules, "zstandard", fake_zstd)

    builder = OnefileBuilder(dist, target, compression="zstd")
    tar_calls = 0
    orig_write_tar = OnefileBuilder._write_tar

    def _counting_write_tar(self: OnefileBuilder, fileobj: Any, *, dereference: bool) -> None:
        nonlocal tar_calls
        tar_calls += 1
        orig_write_tar(self, fileobj, dereference=dereference)

    monkeypatch.setattr(OnefileBuilder, "_write_tar", _counting_write_tar)

    replace_calls: list[tuple[Path, Path]] = []
    orig_replace = Path.replace

    def _recording_replace(self: Path, target: str | os.PathLike[str]) -> Path:
        replace_calls.append((self, Path(target)))
        return orig_replace(self, target)

    monkeypatch.setattr(Path, "replace", _recording_replace)

    out = tmp_path / "atomic-bin"
    builder.build(out)
    assert tar_calls == 1
    assert len(replace_calls) == 1
    assert replace_calls[0][1] == out.resolve()
    assert replace_calls[0][0].parent == out.parent
    assert not replace_calls[0][0].exists()

    previous_bytes = out.read_bytes()

    def _failing_replace(self: Path, target: str | os.PathLike[str]) -> Path:
        _ = (self, target)
        raise OSError("simulated replace failure")

    monkeypatch.setattr(Path, "replace", _failing_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        builder.build(out)
    assert out.read_bytes() == previous_bytes
    assert not list(tmp_path.glob(".atomic-bin-*.tmp"))
