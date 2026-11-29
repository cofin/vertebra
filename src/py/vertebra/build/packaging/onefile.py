"""Self-extracting single-binary builder with zlib/zstd compression and VTB1FILE SHA-256 footer."""

import hashlib
import inspect
import io
import os
import re
import shutil
import subprocess
import tarfile
import zlib
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Literal

from vertebra.build.packaging import _onefile_extract
from vertebra.build.packaging._onefile_extract import (
    TRAILER_MAGIC,
    TRAILER_SIZE,
    TRAILER_STRUCT,
    extract_payload_archive,
    inspect_trailer_bytes,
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
ONEFILE_TRAILER_STRUCT = TRAILER_STRUCT
ONEFILE_TRAILER_SIZE: int = TRAILER_SIZE
_TAURI_NAME = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?")
_WINDOWS_RESERVED = frozenset(
    {"con", "prn", "aux", "nul", *(f"com{n}" for n in range(1, 10)), *(f"lpt{n}" for n in range(1, 10))}
)
_LAUNCHER_NAME = "vertebra-tauri-launcher"
_LAUNCHER_SOURCE = Path(__file__).with_name("_tauri_launcher")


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
        """Create a single-file executable containing a launcher stub, compressed tar archive, and 48-byte footer."""
        payload = self._create_compressed_archive()
        digest = hashlib.sha256(payload).digest()
        hex_digest = digest.hex()

        stub = self._launcher_stub(hex_digest[:16])
        trailer = ONEFILE_TRAILER_STRUCT.pack(ONEFILE_MAGIC, len(payload), digest)

        out = output_path.resolve()
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("wb") as handle:
            handle.write(stub)
            handle.write(payload)
            handle.write(trailer)

        out.chmod(0o755)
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
            compressed = self._create_sidecar_payload()
            payload.write_bytes(compressed)
            digest = hashlib.sha256(compressed).hexdigest()
            cargo_out = workspace / "cargo-output"
            env = {
                **os.environ,
                "VERTEBRA_SIDECAR_PAYLOAD": str(payload),
                "VERTEBRA_SIDECAR_SHA256": digest,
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

    def _create_sidecar_payload(self) -> bytes:
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w", dereference=True) as tar:
            for item in sorted(self.dist_dir.iterdir()):
                tar.add(item, arcname=item.name, filter=self._normalize_tar_member)
        return self._compress_payload(archive.getvalue(), compression=self.compression)

    @classmethod
    def inspect_trailer(cls, binary_path: Path) -> dict[str, Any]:
        """Read and verify the 48-byte VTB1FILE footer at the end of a onefile executable."""
        raw = binary_path.read_bytes()
        payload_size, stub_size, hex_digest = inspect_trailer_bytes(raw)
        return {
            "payload_size": payload_size,
            "sha256": hex_digest,
            "stub_size": stub_size,
        }

    @classmethod
    def extract_to(cls, binary_path: Path, destination: Path) -> Path:
        """Verify the VTB1FILE trailer and extract the embedded archive into destination."""
        return extract_payload_archive(binary_path, destination)

    def _create_compressed_archive(self) -> bytes:
        """Archive the distribution with normalized tar headers so identical trees yield identical payloads."""
        tar_buffer = io.BytesIO()
        with tarfile.open(fileobj=tar_buffer, mode="w") as tar:
            for item in sorted(self.dist_dir.iterdir()):
                tar.add(item, arcname=item.name, filter=self._normalize_tar_member)
        tar_bytes = tar_buffer.getvalue()
        return self._compress_payload(tar_bytes, compression=self.compression)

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
    def _compress_payload(
        cls,
        raw_tar: bytes,
        *,
        compression: Literal["zlib", "zstd"] = "zlib",
    ) -> bytes:
        """Compress a raw tar archive using stdlib zlib or optional zstandard."""
        if compression == "zlib":
            return b"ZLIB" + zlib.compress(raw_tar, level=9)
        if compression == "zstd":
            zstd = ensure_module("zstandard", package="zstandard", extra="zstandard")
            compressor = zstd.ZstdCompressor(level=19)
            return b"ZSTD" + bytes(compressor.compress(raw_tar))
        msg = f"Unsupported onefile compression: {compression!r}"
        raise ValueError(msg)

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
