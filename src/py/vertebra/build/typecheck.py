"""Managed ``tsgo`` TypeScript typechecker resolution, verification, and execution."""

import hashlib
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Final

import msgspec

from vertebra.build.config import BuildConfig
from vertebra.build.executor import build_node_path_env

__all__ = (
    "DEFAULT_TSGO_VERSION",
    "TSGO_BIN_ENV",
    "TSGO_CHECKSUMS",
    "TSGO_PLATFORMS",
    "TypecheckConfig",
    "TypecheckError",
    "TypecheckResult",
    "resolve_tsconfig_path",
    "resolve_tsgo_binary",
    "resolve_tsgo_cache_path",
    "resolve_tsgo_platform",
    "run_typecheck",
    "sha256_file",
    "tsgo_download_url",
    "verify_sha256",
)

DEFAULT_TSGO_VERSION: str = "7.0.0-dev.20250601.1"
"""Default pinned ``tsgo`` release version managed by Vertebra."""

TSGO_BIN_ENV: str = "VERTEBRA_TSGO_BIN"
"""Environment variable overriding the managed ``tsgo`` executable path."""

TSGO_PLATFORMS: dict[tuple[str, str], str] = {
    ("darwin", "arm64"): "darwin-arm64",
    ("darwin", "aarch64"): "darwin-arm64",
    ("darwin", "x86_64"): "darwin-x64",
    ("darwin", "amd64"): "darwin-x64",
    ("linux", "x86_64"): "linux-x64",
    ("linux", "amd64"): "linux-x64",
    ("linux", "arm64"): "linux-arm64",
    ("linux", "aarch64"): "linux-arm64",
    ("win32", "amd64"): "win32-x64",
    ("win32", "x86_64"): "win32-x64",
    ("win32", "arm64"): "win32-arm64",
    ("win32", "aarch64"): "win32-arm64",
}
"""Mapping from ``(sys.platform, normalized_machine)`` to ``tsgo`` platform artifact identifiers."""

TSGO_CHECKSUMS: Final[dict[str, dict[str, str]]] = {
    DEFAULT_TSGO_VERSION: {
        "darwin-arm64": "80ace75f099e3ac1506b3c209cc39040115465769a721f3170d70a789e7ffc9c",
        "darwin-x64": "e1f3eae08e6af0320750ae2fa995c453e3226a164a35a40994b943ba2cf7ea42",
        "linux-x64": "b26b5cf69e62c9aed5e7c3448ee37cdaf77578316c2cc11ea04554106e644775",
        "linux-arm64": "245c455214874fbde171542e69b4240bac9f7275c5e4c5dde96dc5e3d2a6dda6",
        "win32-x64": "ee43980b921fe679e786b25e8d0be06eeffc014cfd228da9c4eefda2bbff9e99",
        "win32-arm64": "375d2c911fcffa5a8a32d8e3a7ed2a9bde064ee8cef7ed03b6077dda9363428e",
    },
}
"""Pinned SHA-256 digests keyed by ``tsgo`` version and platform artifact identifier."""


class TypecheckError(RuntimeError):
    """Raised when managed ``tsgo`` resolution or verification fails."""


_GZIP_MAGIC = b"\x1f\x8b"
_DOWNLOAD_TIMEOUT_SECONDS = 60.0
_CHUNK_SIZE = 65536


class TypecheckConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration for managed ``tsgo`` TypeScript typechecking."""

    tsconfig: str | None = None
    """Optional path to ``tsconfig.json`` relative to the project root or absolute."""

    tsgo_version: str | None = None
    """Optional pinned ``tsgo`` release version to resolve from cache or download."""

    tsgo_bin: str | None = None
    """Explicit path to a pre-installed ``tsgo`` binary, bypassing managed resolution."""

    cache_dir: str | None = None
    """Override root directory for cached managed ``tsgo`` binaries."""

    offline: bool = False
    """When True, fail loudly if the managed ``tsgo`` binary is not already cached."""

    extra_args: tuple[str, ...] = ()
    """Additional CLI arguments forwarded directly to ``tsgo``."""


class TypecheckResult(msgspec.Struct, frozen=True, gc=False):
    """Structured outcome from a ``tsgo --noEmit`` invocation."""

    exit_code: int
    """Process exit status returned by ``tsgo`` (0 indicates no type errors)."""

    stdout: str
    """Captured standard output emitted by ``tsgo``."""

    stderr: str
    """Captured standard error emitted by ``tsgo``."""

    binary: str
    """Resolved filesystem path to the ``tsgo`` executable that ran."""

    tsconfig: str
    """Resolved filesystem path to the ``tsconfig.json`` checked."""

    duration_ms: float
    """Wall-clock execution time in milliseconds."""

    @property
    def ok(self) -> bool:
        """Return True when ``tsgo`` exited cleanly with status 0."""
        return self.exit_code == 0


def resolve_tsgo_platform(system: str | None = None, machine: str | None = None) -> str:
    """Resolve the canonical ``tsgo`` platform artifact tag for the host or given OS/architecture.

    Args:
        system: Optional ``sys.platform`` override (for example ``"darwin"`` or ``"linux"``).
        machine: Optional ``platform.machine()`` override (for example ``"arm64"`` or ``"x86_64"``).

    Returns:
        Canonical platform identifier such as ``"darwin-arm64"`` or ``"linux-x64"``.

    Raises:
        RuntimeError: If the platform and architecture pair is unsupported.
    """
    plat = (system if system is not None else sys.platform).lower()
    arch = (machine if machine is not None else platform.machine()).lower()
    key = (plat, arch)
    resolved = TSGO_PLATFORMS.get(key)
    if resolved is None:
        supported = ", ".join(sorted(set(TSGO_PLATFORMS.values())))
        msg = f"Unsupported platform for managed tsgo: ({plat!r}, {arch!r}); supported: {supported}"
        raise RuntimeError(msg)
    return resolved


def tsgo_download_url(version: str, platform_tag: str) -> str:
    """Return the npm registry tarball URL for a pinned ``tsgo`` platform artifact."""
    return (
        f"https://registry.npmjs.org/@typescript/native-preview-{platform_tag}"
        f"/-/native-preview-{platform_tag}-{version}.tgz"
    )


def resolve_tsgo_cache_path(
    version: str,
    platform_tag: str,
    *,
    cache_dir: Path | str | None = None,
) -> Path:
    """Compute the deterministic cache path for a managed ``tsgo`` binary."""
    root = Path(cache_dir) if cache_dir is not None else _default_cache_root()
    binary_name = "tsgo.exe" if platform_tag.startswith("win32") else "tsgo"
    return root / "tools" / "tsgo" / version / platform_tag / binary_name


def sha256_file(file_path: Path) -> str:
    """Return the lowercase hexadecimal SHA-256 digest of *file_path* via streaming read."""
    with file_path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_sha256(file_path: Path, expected_sha256: str) -> None:
    """Verify that *file_path* matches *expected_sha256*, raising ValueError on mismatch."""
    actual = sha256_file(file_path).lower()
    expected = expected_sha256.strip().lower()
    if actual != expected:
        msg = f"SHA-256 verification failed for {file_path.name}: expected {expected}, got {actual}"
        raise ValueError(msg)


def resolve_tsconfig_path(
    project_dir: Path,
    tsconfig: str | None = None,
    *,
    build_config: BuildConfig | None = None,
) -> Path:
    """Locate ``tsconfig.json`` for *project_dir*, failing loudly if missing."""
    root = project_dir.resolve()
    build_cfg = build_config if build_config is not None else BuildConfig.load(root)
    frontend_root = build_cfg.resolve_frontend_root(root)
    configured = tsconfig if tsconfig is not None else (build_cfg.js.tsconfig or "tsconfig.json")
    candidate = Path(configured)
    if candidate.is_absolute():
        if not candidate.is_file():
            msg = (
                f"TypeScript configuration file not found: {candidate}. "
                "Create tsconfig.json or pass --tsconfig / [tool.vertebra.js].tsconfig."
            )
            raise FileNotFoundError(msg)
        return candidate.resolve()

    fe_candidate = frontend_root / candidate
    if fe_candidate.is_file():
        return fe_candidate.resolve()
    if frontend_root != root:
        root_candidate = root / candidate
        if root_candidate.is_file():
            return root_candidate.resolve()

    msg = (
        f"TypeScript configuration file not found: {fe_candidate}. "
        "Create tsconfig.json or pass --tsconfig / [tool.vertebra.js].tsconfig."
    )
    raise FileNotFoundError(msg)


def resolve_tsgo_binary(
    config: TypecheckConfig | None = None,
    *,
    downloader: Callable[[str, Path], None] | None = None,
    checksums: dict[str, dict[str, str]] | None = None,
) -> Path:
    """Resolve an executable ``tsgo`` binary via override, cache, or SHA-256-verified download.

    Args:
        config: Optional typechecker configuration.
        downloader: Optional ``(url, destination)`` callable replacing HTTP download.
        checksums: Optional checksum table override replacing ``TSGO_CHECKSUMS``.

    Returns:
        Path to the verified executable ``tsgo`` binary.

    Raises:
        FileNotFoundError: If an explicit ``tsgo_bin`` or ``VERTEBRA_TSGO_BIN`` path does not exist.
        RuntimeError: If offline mode is active and the binary is absent from cache.
        TypecheckError: If no verified SHA-256 checksum is pinned for ``(version, platform)``.
        ValueError: If SHA-256 verification fails for the downloaded archive.
    """
    cfg = config if config is not None else TypecheckConfig()
    explicit = cfg.tsgo_bin or os.environ.get(TSGO_BIN_ENV)
    if explicit:
        override = Path(explicit).expanduser()
        if not override.is_file():
            msg = f"Configured tsgo binary does not exist: {override}"
            raise FileNotFoundError(msg)
        return override.resolve()

    version = cfg.tsgo_version or DEFAULT_TSGO_VERSION
    platform_tag = resolve_tsgo_platform()
    target_path = resolve_tsgo_cache_path(version, platform_tag, cache_dir=cfg.cache_dir)
    if target_path.is_file():
        return target_path

    if cfg.offline:
        msg = (
            f"Managed tsgo {version} ({platform_tag}) is not cached at {target_path} and offline mode is enabled. "
            f"Pass --tsgo-bin, set {TSGO_BIN_ENV}, or run once online to populate the cache."
        )
        raise RuntimeError(msg)

    table = checksums if checksums is not None else TSGO_CHECKSUMS
    expected_sha = table.get(version, {}).get(platform_tag)
    if not expected_sha:
        msg = (
            f"No verified SHA-256 checksum is pinned for tsgo {version} on {platform_tag}. "
            f"Pass --tsgo-bin, set {TSGO_BIN_ENV}, or configure a verified SHA-256 checksum."
        )
        raise TypecheckError(msg)

    target_path.parent.mkdir(parents=True, exist_ok=True)
    url = tsgo_download_url(version, platform_tag)
    fetch = downloader if downloader is not None else _download_file

    download_fd, download_raw = tempfile.mkstemp(prefix=".tsgo-dl-", dir=target_path.parent)
    os.close(download_fd)
    download_tmp = Path(download_raw)
    staged_tmp: Path | None = None
    try:
        fetch(url, download_tmp)
        verify_sha256(download_tmp, expected_sha)

        if _is_gzip_archive(download_tmp):
            staged_fd, staged_raw = tempfile.mkstemp(prefix=".tsgo-bin-", dir=target_path.parent)
            os.close(staged_fd)
            staged_tmp = Path(staged_raw)
            _extract_tsgo_from_tarball(download_tmp, staged_tmp, target_path.name)
            candidate_bin = staged_tmp
        else:
            candidate_bin = download_tmp

        if not platform_tag.startswith("win32"):
            candidate_bin.chmod(0o755)
        candidate_bin.replace(target_path)
    finally:
        if download_tmp.exists():
            download_tmp.unlink()
        if staged_tmp is not None and staged_tmp.exists():
            staged_tmp.unlink()

    return target_path


def run_typecheck(
    project_dir: Path,
    config: TypecheckConfig | None = None,
    *,
    downloader: Callable[[str, Path], None] | None = None,
    checksums: dict[str, dict[str, str]] | None = None,
) -> TypecheckResult:
    """Run ``tsgo --noEmit -p <tsconfig>`` for *project_dir* and return structured results."""
    root = project_dir.resolve()
    cfg = config if config is not None else TypecheckConfig()
    build_cfg = BuildConfig.load(root)
    frontend_root = build_cfg.resolve_frontend_root(root)
    effective_version = cfg.tsgo_version or build_cfg.js.tsgo_version or DEFAULT_TSGO_VERSION
    effective_cfg = msgspec.structs.replace(cfg, tsgo_version=effective_version)

    tsconfig_path = resolve_tsconfig_path(root, effective_cfg.tsconfig, build_config=build_cfg)
    binary_path = resolve_tsgo_binary(effective_cfg, downloader=downloader, checksums=checksums)
    runner_cwd = frontend_root if frontend_root.is_dir() else root
    env = build_node_path_env(frontend_root)

    argv = [str(binary_path), "--noEmit", "-p", str(tsconfig_path), *effective_cfg.extra_args]
    start = time.perf_counter()
    completed = subprocess.run(
        argv,
        cwd=runner_cwd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )
    duration_ms = (time.perf_counter() - start) * 1000.0
    return TypecheckResult(
        exit_code=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        binary=str(binary_path),
        tsconfig=str(tsconfig_path),
        duration_ms=duration_ms,
    )


def _default_cache_root() -> Path:
    """Return the default user cache root for Vertebra managed tools."""
    xdg = os.environ.get("XDG_CACHE_HOME")
    if xdg:
        return Path(xdg) / "vertebra"
    return Path.home() / ".cache" / "vertebra"


def _download_file(url: str, destination: Path) -> None:
    """Stream *url* into *destination* over HTTPS."""
    request = urllib.request.Request(url, headers={"User-Agent": "vertebra-tsgo-downloader"})
    with urllib.request.urlopen(request, timeout=_DOWNLOAD_TIMEOUT_SECONDS) as response, destination.open("wb") as out:
        shutil.copyfileobj(response, out, length=_CHUNK_SIZE)


def _is_gzip_archive(path: Path) -> bool:
    """Return True when *path* begins with the gzip magic header."""
    with path.open("rb") as handle:
        return handle.read(2) == _GZIP_MAGIC


def _extract_tsgo_from_tarball(archive_path: Path, destination: Path, binary_name: str) -> None:
    """Extract the ``tsgo`` binary member from a verified ``.tgz`` archive safely."""
    with tarfile.open(archive_path, mode="r:gz") as archive:
        for member in archive.getmembers():
            if not member.isfile():
                continue
            member_name = Path(member.name).name
            if member_name != binary_name:
                continue
            extracted = archive.extractfile(member)
            if extracted is None:
                continue
            with extracted, destination.open("wb") as out:
                shutil.copyfileobj(extracted, out, length=_CHUNK_SIZE)
            return
    msg = f"Archive {archive_path.name} does not contain expected binary {binary_name!r}"
    raise ValueError(msg)
