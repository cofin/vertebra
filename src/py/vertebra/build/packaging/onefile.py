"""Self-extracting single-binary builder with zlib/zstd compression and VTB1FILE SHA-256 footer."""

import contextlib
import hashlib
import inspect
import os
import re
import shutil
import stat
import struct
import subprocess
import tarfile
import zlib
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import IO, Any, Literal

from vertebra.build.packaging import _onefile_extract
from vertebra.build.packaging._onefile_extract import (
    TRAILER_MAGIC,
    TRAILER_SIZE,
    TRAILER_STRUCT,
    extract_payload_archive,
    inspect_trailer_file,
)
from vertebra.build.packaging.standalone import _check_native_binary
from vertebra.build.packaging.targets import BuildTarget
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

__all__ = (
    "ONEFILE_MAGIC",
    "ONEFILE_TRAILER_SIZE",
    "OnefileBuilder",
)

ONEFILE_MAGIC: bytes = TRAILER_MAGIC
ONEFILE_TRAILER_SIZE: int = TRAILER_SIZE
_TAURI_NAME = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?")
_WINDOWS_RESERVED = frozenset(
    {"con", "prn", "aux", "nul", *(f"com{n}" for n in range(1, 10)), *(f"lpt{n}" for n in range(1, 10))}
)
_LAUNCHER_NAME = "vertebra-tauri-launcher"
_LAUNCHER_SOURCE = Path(__file__).with_name("_tauri_launcher")
_TREE_MAGIC: bytes = b"VTBTREE1"
_TREE_COUNT = struct.Struct("<I")
_TREE_ENTRY = struct.Struct("<BHH")
_TREE_FILE = struct.Struct("<Q32s")
_TREE_DIRECTORY = 0x64
_TREE_REGULAR = 0x66
_TREE_PATH_LIMIT = 0xFFFF
_TREE_COUNT_LIMIT = 0xFFFFFFFF
_ZSTD_LEVEL = 19
_ZSTD_MAX_THREADS = 8


class OnefileBuilder:
    """Package a standalone distribution directory into a single-file executable with a VTB1FILE footer."""

    __slots__ = ("compression", "dist_dir", "target")

    def __init__(
        self,
        dist_dir: Path,
        target: BuildTarget,
        *,
        compression: Literal["zlib", "zstd"] = "zlib",
    ) -> None:
        if not dist_dir.exists():
            msg = f"Standalone distribution folder not found: {dist_dir}"
            raise ValueError(msg)
        if compression not in {"zlib", "zstd"}:
            msg = f"Unsupported onefile compression: {compression!r}"
            raise ValueError(msg)
        self.dist_dir = dist_dir
        self.target = target
        self.compression: Literal["zlib", "zstd"] = compression

    def build(self, output_path: Path) -> Path:
        """Create a single-file executable containing a launcher stub, compressed tar archive, and 48-byte footer.

        The payload and final executable stream into same-directory temporary files before an atomic
        ``os.replace()``, so no full archive is held in memory and a failed build leaves ``output_path``
        untouched.
        """
        out = output_path.resolve()
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None
        try:
            with NamedTemporaryFile(prefix=f".{out.name}-", suffix=".payload", dir=out.parent) as payload:
                digest, length = self._write_payload(payload, dereference=False, staging_dir=out.parent)
                payload.seek(0)
                stub = self._launcher_stub(digest.hex()[:16])
                trailer = TRAILER_STRUCT.pack(ONEFILE_MAGIC, length, digest)
                with NamedTemporaryFile(
                    prefix=f".{out.name}-",
                    suffix=".tmp",
                    dir=out.parent,
                    delete=False,
                ) as handle:
                    tmp_path = Path(handle.name)
                    handle.write(stub)
                    shutil.copyfileobj(payload, handle)
                    handle.write(trailer)
            tmp_path.chmod(0o755)
            tmp_path.replace(out)
            tmp_path = None
        finally:
            if tmp_path is not None:
                with contextlib.suppress(OSError):
                    tmp_path.unlink()
        return out

    @staticmethod
    def tauri_sidecar_filename(project_name: str, target: BuildTarget) -> str:
        """Return Tauri's external binary filename for a safe project basename and canonical target."""
        if not _TAURI_NAME.fullmatch(project_name) or (
            target.os_name == "windows" and project_name.split(".", 1)[0].lower() in _WINDOWS_RESERVED
        ):
            raise ValueError("Tauri sidecar project name must be a safe single basename")
        suffix = ".exe" if target.os_name == "windows" else ""
        return f"{project_name}-{target.rust_triple}{suffix}"

    def build_native_sidecar(self, output_path: Path) -> Path:
        """Link a verified standalone payload into a native Tauri executable."""
        self.target.require_native_sidecar_staging()
        self._verify_sidecar_distribution()
        cargo = shutil.which("cargo")
        if cargo is None:
            raise ValueError("Building a Tauri sidecar requires Cargo and cached launcher dependencies")
        if output_path.is_symlink():
            raise ValueError("Tauri sidecar output cannot be a symbolic link")
        out = output_path.resolve()
        if out.is_relative_to(self.dist_dir.resolve()) or (out.exists() and not out.is_file()):
            raise ValueError("Tauri sidecar output must be an executable file outside the staged distribution")
        out.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix=f".{out.name}-", dir=out.parent) as tmp:
            workspace = Path(tmp)
            crate = workspace / "launcher"
            if not (_LAUNCHER_SOURCE / "Cargo.lock").is_file():
                raise ValueError("The native Tauri launcher source is missing from the Vertebra package")
            shutil.copytree(_LAUNCHER_SOURCE, crate, ignore=shutil.ignore_patterns("target"))
            payload = workspace / "payload.bin"
            with payload.open("wb") as stream:
                payload_digest, _ = self._write_payload(stream, dereference=True, staging_dir=workspace)
            digest = payload_digest.hex()
            tree = workspace / "tree.bin"
            manifest = _tree_manifest(self.dist_dir)
            tree.write_bytes(manifest)
            cargo_out = workspace / "cargo-output"
            env = {
                **os.environ,
                "VERTEBRA_SIDECAR_PAYLOAD": str(payload),
                "VERTEBRA_SIDECAR_SHA256": digest,
                "VERTEBRA_SIDECAR_TREE": str(tree),
                "VERTEBRA_SIDECAR_TREE_SHA256": hashlib.sha256(manifest).hexdigest(),
            }
            command = [
                cargo,
                "build",
                "--release",
                "--locked",
                "--offline",
                "--manifest-path",
                str(crate / "Cargo.toml"),
                "--target",
                self.target.rust_triple,
                "--target-dir",
                str(cargo_out),
            ]
            if self.compression == "zstd":
                command.extend(("--features", "zstd"))
            result = subprocess.run(command, cwd=crate, env=env, check=False, capture_output=True, text=True)
            if result.returncode:
                raise ValueError(f"Unable to compile the native Tauri sidecar offline: {result.stderr.strip()}")
            native = cargo_out / self.target.rust_triple / "release" / _LAUNCHER_NAME
            _check_native_binary(native, self.target, "Tauri sidecar")
            native.chmod(0o755)
            native.replace(out)
        return out

    @classmethod
    def inspect_trailer(cls, binary_path: Path) -> dict[str, Any]:
        """Read and verify the 48-byte VTB1FILE footer at the end of a onefile executable."""
        payload_size, stub_size, hex_digest = inspect_trailer_file(binary_path)
        return {
            "payload_size": payload_size,
            "sha256": hex_digest,
            "stub_size": stub_size,
        }

    @classmethod
    def extract_to(cls, binary_path: Path, destination: Path) -> Path:
        """Verify the VTB1FILE trailer and extract the embedded archive into destination."""
        return extract_payload_archive(binary_path, destination)

    def _verify_sidecar_distribution(self) -> None:
        with (self.dist_dir / "manifest.json").open("rb") as stream:
            metadata: dict[str, Any] = decode_json(stream.read(), type=dict[str, Any])
        platform = metadata.get("target")
        runtime = metadata.get("runtime")
        server = "bin/vertebra-server"
        python = "runtime/bin/python3"
        executables = (self.dist_dir / python, self.dist_dir / server)
        if (
            not isinstance(platform, dict)
            or platform.get("rust_triple") != self.target.rust_triple
            or platform.get("python_version") != self.target.python_version
            or not isinstance(runtime, dict)
            or runtime.get("python") != python
            or metadata.get("server_binary") != server
            or not (self.dist_dir / "__main__.py").is_file()
            or not (self.dist_dir / "site-packages").is_dir()
            or not all(path.is_file() and os.access(path, os.X_OK) for path in executables)
        ):
            raise ValueError("The standalone distribution does not contain the requested offline Tauri runtime")
        for path in self.dist_dir.rglob("*"):
            if path.is_symlink() or not (path.is_file() or path.is_dir()):
                raise ValueError(f"Unsafe file in Tauri sidecar distribution: {path.relative_to(self.dist_dir)}")
        with executables[1].open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != runtime.get("server_sha256"):
                raise ValueError("The staged Vertebra server does not match its manifest checksum")
        for path, label in zip(executables, ("Python runtime", "Vertebra server"), strict=True):
            _check_native_binary(path, self.target, label)

    def _write_payload(
        self, sink: IO[bytes], *, dereference: bool, staging_dir: Path | None = None
    ) -> tuple[bytes, int]:
        """Stream the tagged, compressed tar of ``dist_dir`` into ``sink`` and return its SHA-256 digest and length.

        The payload is the 4-byte tag ``ZLIB`` or ``ZSTD`` followed by the compressed tar stream. zstd runs
        at level 19 on several worker threads and records the exact tar length in its frame header by
        staging the normalized tar once into a temporary file and streaming it into the compressor.

        Args:
            sink: Binary output that receives the payload.
            dereference: Archive the targets of symbolic links instead of the links.
            staging_dir: Optional directory for the staged uncompressed tar file during zstd builds.

        Returns:
            The payload SHA-256 digest and byte length.
        """
        writer = _DigestWriter(sink)
        if self.compression == "zstd":
            zstd = ensure_module("zstandard", package="zstandard")
            with NamedTemporaryFile(prefix=".vtb-tar-", suffix=".tar", dir=staging_dir) as tar_tmp:
                self._write_tar(tar_tmp, dereference=dereference)
                tar_size = tar_tmp.tell()
                tar_tmp.seek(0)
                writer.write(b"ZSTD")
                compressor = zstd.ZstdCompressor(level=_ZSTD_LEVEL, threads=_zstd_threads())
                with compressor.stream_writer(writer, size=tar_size, closefd=False) as encoder:
                    shutil.copyfileobj(tar_tmp, encoder)
        else:
            writer.write(b"ZLIB")
            deflater = _ZlibWriter(writer)
            self._write_tar(deflater, dereference=dereference)
            deflater.close()
        return writer.hasher.digest(), writer.size

    def _write_tar(self, fileobj: Any, *, dereference: bool) -> None:
        """Write the normalized tar stream of ``dist_dir`` into ``fileobj`` without seeking."""
        with tarfile.open(fileobj=fileobj, mode="w|", dereference=dereference) as tar:
            for item in sorted(self.dist_dir.iterdir()):
                tar.add(item, arcname=item.name, filter=self._normalize_tar_member)

    @classmethod
    def _normalize_tar_member(cls, info: tarfile.TarInfo) -> tarfile.TarInfo:
        """Strip ownership and pin mtimes to `SOURCE_DATE_EPOCH` (or `0`) for reproducible archives."""
        info.uid = 0
        info.gid = 0
        info.uname = ""
        info.gname = ""
        info.mtime = cls._source_date_epoch()
        return info

    @staticmethod
    def _source_date_epoch() -> int:
        """Return the `SOURCE_DATE_EPOCH` timestamp, or `0` when unset or invalid."""
        raw = os.environ.get("SOURCE_DATE_EPOCH", "").strip()
        return int(raw) if raw.isdigit() else 0

    @classmethod
    def _launcher_stub(cls, short_hash: str) -> bytes:
        extract_source = inspect.getsource(_onefile_extract)
        shebang = chr(35) + "!/bin/sh\n"
        script = (
            f"{shebang}"
            "set -e\n"
            f'VTB_HASH="{short_hash}"\n'
            'CACHE_ROOT="${VERTEBRA_CACHE_DIR:-${XDG_CACHE_HOME:-${XDG_RUNTIME_DIR:-/tmp}}/vertebra}/onefile/$VTB_HASH"\n'
            'if ! mkdir -p -m 0700 "$CACHE_ROOT" 2>/dev/null; then\n'
            '  CACHE_ROOT="${TMPDIR:-/tmp}/vertebra/onefile/$VTB_HASH"\n'
            '  mkdir -p -m 0700 "$CACHE_ROOT"\n'
            "fi\n"
            'if [ ! -f "$CACHE_ROOT/__main__.py" ]; then\n'
            f'  python3 -c {cls._quote_python_code(extract_source)} "$0" "$CACHE_ROOT"\n'
            "fi\n"
            'exec python3 "$CACHE_ROOT/__main__.py" "$@"\n'
            "__VTB_PAYLOAD__\n"
        )
        return script.encode("utf-8")

    @staticmethod
    def _quote_python_code(code: str) -> str:
        """Double-quote Python source for /bin/sh -c without expanding backslashes, quotes, $, or backticks."""
        escaped = code.replace("\\", "\\\\").replace('"', '\\"').replace("$", "\\$").replace("`", "\\`")
        return f'"{escaped}"'


def _zstd_threads() -> int:
    """Return the zstd worker count: the CPU count capped at 8, never 0.

    zstd output for ``threads=0`` differs from output for one or more workers, while any count of
    one or more yields identical bytes.
    """
    return min(_ZSTD_MAX_THREADS, os.cpu_count() or 1)


class _DigestWriter:
    """Binary sink wrapper that hashes and counts every byte it forwards."""

    __slots__ = ("hasher", "sink", "size")

    def __init__(self, sink: IO[bytes]) -> None:
        self.sink = sink
        self.hasher = hashlib.sha256()
        self.size = 0

    def write(self, data: bytes) -> int:
        """Forward ``data`` to the sink, update the digest and length, and return the byte count."""
        self.sink.write(data)
        self.hasher.update(data)
        self.size += len(data)
        return len(data)

    def flush(self) -> None:
        """Flush the wrapped sink."""
        self.sink.flush()


class _ZlibWriter:
    """Binary sink wrapper that deflates at level 9 and writes the remaining output on close."""

    __slots__ = ("compressor", "sink")

    def __init__(self, sink: _DigestWriter) -> None:
        self.sink = sink
        self.compressor = zlib.compressobj(9)

    def write(self, data: bytes) -> int:
        """Compress ``data`` into the sink and return its length."""
        self.sink.write(self.compressor.compress(data))
        return len(data)

    def close(self) -> None:
        """Write the end of the zlib stream."""
        self.sink.write(self.compressor.flush())


def _tree_manifest(directory: Path) -> bytes:
    """Return the VTBTREE1 manifest for every directory and file under ``directory``.

    Entries are sorted by path bytes. Each records the mode the sidecar launcher writes and checks:
    ``0o700`` for directories and executable files, ``0o600`` for other files.

    Args:
        directory: Staged sidecar distribution root. The root itself has no entry.

    Returns:
        The encoded manifest.

    Raises:
        ValueError: When the tree holds a link or special file, a path longer than 65,535 bytes,
            or more entries than the format can count.
    """
    entries: list[tuple[bytes, Path, os.stat_result]] = []
    for path in directory.rglob("*"):
        info = path.lstat()
        relative = path.relative_to(directory)
        if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
            raise ValueError(f"Unsafe file in Tauri sidecar distribution: {relative}")
        encoded = os.fsencode(relative.as_posix())
        if len(encoded) > _TREE_PATH_LIMIT:
            raise ValueError(f"Tauri sidecar path is too long for the tree manifest: {relative}")
        entries.append((encoded, path, info))
    if len(entries) > _TREE_COUNT_LIMIT:
        raise ValueError("Tauri sidecar distribution has too many entries for the tree manifest")
    entries.sort(key=lambda entry: entry[0])
    chunks = [_TREE_MAGIC, _TREE_COUNT.pack(len(entries))]
    for encoded, path, info in entries:
        if stat.S_ISDIR(info.st_mode):
            chunks.extend((_TREE_ENTRY.pack(_TREE_DIRECTORY, 0o700, len(encoded)), encoded))
            continue
        mode = 0o700 if info.st_mode & 0o111 else 0o600
        with path.open("rb") as stream:
            file_digest = hashlib.file_digest(stream, "sha256").digest()
        chunks.extend(
            (
                _TREE_ENTRY.pack(_TREE_REGULAR, mode, len(encoded)),
                encoded,
                _TREE_FILE.pack(info.st_size, file_digest),
            )
        )
    return b"".join(chunks)
