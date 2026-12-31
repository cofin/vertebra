"""Platform target triples and python-build-standalone release resolution."""

import platform
import sys
from typing import Any

import msgspec

from vertebra.utils.module_loader import ensure_module, import_optional

__all__ = (
    "KNOWN_TARGETS",
    "PBS_BASE_URL",
    "PBS_RELEASE_TAG",
    "SUPPORTED_PYTHON_VERSIONS",
    "UNIVERSAL_DARWIN_TRIPLE",
    "BuildTarget",
)

PBS_RELEASE_TAG: str = "20260807"
PBS_BASE_URL: str = "https://github.com/astral-sh/python-build-standalone/releases/download"
UNIVERSAL_DARWIN_TRIPLE: str = "universal-apple-darwin"
_UNIVERSAL_DARWIN_COMPONENTS: tuple[str, str] = ("aarch64-apple-darwin", "x86_64-apple-darwin")

SUPPORTED_PYTHON_VERSIONS: tuple[str, ...] = (
    "3.12",
    "3.13",
    "3.14",
    "3.14t",
    "3.15",
    "3.15t",
)

_PATCH_VERSIONS: dict[str, str] = {
    "3.12": "3.12.13",
    "3.13": "3.13.15",
    "3.14": "3.14.7",
    "3.14t": "3.14.7",
    "3.15": "3.15.0rc1",
    "3.15t": "3.15.0rc1",
}

KNOWN_TARGETS: dict[str, tuple[str, str, str, str]] = {
    "linux-x86_64": ("linux", "x86_64", "gnu", "x86_64-unknown-linux-gnu"),
    "linux-x64": ("linux", "x86_64", "gnu", "x86_64-unknown-linux-gnu"),
    "linux-amd64": ("linux", "x86_64", "gnu", "x86_64-unknown-linux-gnu"),
    "x86_64-unknown-linux-gnu": ("linux", "x86_64", "gnu", "x86_64-unknown-linux-gnu"),
    "linux-x86_64-musl": ("linux", "x86_64", "musl", "x86_64-unknown-linux-musl"),
    "linux-x64-musl": ("linux", "x86_64", "musl", "x86_64-unknown-linux-musl"),
    "linux-amd64-musl": ("linux", "x86_64", "musl", "x86_64-unknown-linux-musl"),
    "x86_64-unknown-linux-musl": ("linux", "x86_64", "musl", "x86_64-unknown-linux-musl"),
    "linux-aarch64": ("linux", "aarch64", "gnu", "aarch64-unknown-linux-gnu"),
    "linux-arm64": ("linux", "aarch64", "gnu", "aarch64-unknown-linux-gnu"),
    "aarch64-unknown-linux-gnu": ("linux", "aarch64", "gnu", "aarch64-unknown-linux-gnu"),
    "linux-aarch64-musl": ("linux", "aarch64", "musl", "aarch64-unknown-linux-musl"),
    "linux-arm64-musl": ("linux", "aarch64", "musl", "aarch64-unknown-linux-musl"),
    "aarch64-unknown-linux-musl": ("linux", "aarch64", "musl", "aarch64-unknown-linux-musl"),
    "darwin-x86_64": ("darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    "darwin-x64": ("darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    "darwin-amd64": ("darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    "macos-x86_64": ("darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    "macos-x64": ("darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    "macos-amd64": ("darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    "x86_64-apple-darwin": ("darwin", "x86_64", "apple", "x86_64-apple-darwin"),
    "darwin-aarch64": ("darwin", "aarch64", "apple", "aarch64-apple-darwin"),
    "darwin-arm64": ("darwin", "aarch64", "apple", "aarch64-apple-darwin"),
    "macos-aarch64": ("darwin", "aarch64", "apple", "aarch64-apple-darwin"),
    "macos-arm64": ("darwin", "aarch64", "apple", "aarch64-apple-darwin"),
    "aarch64-apple-darwin": ("darwin", "aarch64", "apple", "aarch64-apple-darwin"),
    "darwin-universal": ("darwin", "universal", "apple", UNIVERSAL_DARWIN_TRIPLE),
    "macos-universal": ("darwin", "universal", "apple", UNIVERSAL_DARWIN_TRIPLE),
    "universal-apple-darwin": ("darwin", "universal", "apple", UNIVERSAL_DARWIN_TRIPLE),
    "universal2-apple-darwin": ("darwin", "universal", "apple", UNIVERSAL_DARWIN_TRIPLE),
    "windows-x86_64": ("windows", "x86_64", "msvc", "x86_64-pc-windows-msvc"),
    "windows-x64": ("windows", "x86_64", "msvc", "x86_64-pc-windows-msvc"),
    "windows-amd64": ("windows", "x86_64", "msvc", "x86_64-pc-windows-msvc"),
    "x86_64-pc-windows-msvc": ("windows", "x86_64", "msvc", "x86_64-pc-windows-msvc"),
    "windows-aarch64": ("windows", "aarch64", "msvc", "aarch64-pc-windows-msvc"),
    "windows-arm64": ("windows", "aarch64", "msvc", "aarch64-pc-windows-msvc"),
    "aarch64-pc-windows-msvc": ("windows", "aarch64", "msvc", "aarch64-pc-windows-msvc"),
}


class BuildTarget(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    """Resolved platform triple and python-build-standalone release coordinates.

    On macOS targets, ``vacpack`` defaults to a macOS 13.0 compatibility floor,
    configurable per build via ``OnefileConfig.min_macos_version`` and
    ``vtb build --min-macos``.
    """

    os_name: str
    arch: str
    libc: str
    python_version: str
    rust_triple: str

    @property
    def is_freethreaded(self) -> bool:
        """Return True when targeting a free-threaded Python build (e.g. 3.14t)."""
        return self.python_version.endswith("t")

    @property
    def is_universal(self) -> bool:
        """Return True when targeting a combined macOS universal (FAT Mach-O) executable."""
        return self.arch == "universal"

    def expand(self) -> tuple["BuildTarget", ...]:
        """Return single-architecture targets spanned by this target (both macOS arches when universal)."""
        if not self.is_universal:
            return (self,)
        return tuple(
            self.resolve(triple, python_version=self.python_version) for triple in _UNIVERSAL_DARWIN_COMPONENTS
        )

    def to_vacpack_target(self) -> Any:
        """Convert this build target into a ``vacpack.TargetSpec``.

        macOS target specs default to a macOS 13.0 compatibility floor under
        ``vacpack``, configurable per build via ``OnefileConfig.min_macos_version``
        and ``vtb build --min-macos``.
        """
        vacpack_mod = ensure_module("vacpack", package="vertebra-server[pack]", extra="pack")
        if self.is_universal:
            return vacpack_mod.TargetSpec.universal_darwin()
        return vacpack_mod.resolve_target(self.rust_triple)

    @property
    def pbs_archive_name(self) -> str:
        """Return the python-build-standalone archive filename."""
        if self.is_universal:
            msg = (
                "Universal macOS targets span multiple architectures; "
                "resolve darwin-arm64 and darwin-x64 for individual Python archive coordinates"
            )
            raise ValueError(msg)
        vacpack_mod = import_optional("vacpack")
        if vacpack_mod is not None:
            pin = vacpack_mod.resolve_pbs_pin(vacpack_mod.resolve_target(self.rust_triple), self.python_version)
            return str(pin.filename)
        full_ver = _PATCH_VERSIONS.get(self.python_version, "3.12.13")
        ft_suffix = "-freethreaded" if self.is_freethreaded else ""
        return f"cpython-{full_ver}+{PBS_RELEASE_TAG}-{self.rust_triple}{ft_suffix}-install_only_stripped.tar.gz"

    @property
    def pbs_url(self) -> str:
        """Return the full download URL for the python-build-standalone archive."""
        if self.is_universal:
            msg = (
                "Universal macOS targets span multiple architectures; "
                "resolve darwin-arm64 and darwin-x64 for individual Python archive coordinates"
            )
            raise ValueError(msg)
        vacpack_mod = import_optional("vacpack")
        if vacpack_mod is not None:
            pin = vacpack_mod.resolve_pbs_pin(vacpack_mod.resolve_target(self.rust_triple), self.python_version)
            return str(pin.url)
        full_ver = _PATCH_VERSIONS.get(self.python_version, "3.12.13")
        ft_suffix = "-freethreaded" if self.is_freethreaded else ""
        return (
            f"{PBS_BASE_URL}/{PBS_RELEASE_TAG}/"
            f"cpython-{full_ver}%2B{PBS_RELEASE_TAG}-{self.rust_triple}{ft_suffix}-install_only_stripped.tar.gz"
        )

    @property
    def python_executable(self) -> str:
        """Return the relative Python interpreter binary name inside the PBS distribution."""
        return "python.exe" if self.os_name == "windows" else "python3"

    @classmethod
    def detect_host(cls, *, python_version: str = "3.12") -> "BuildTarget":
        """Detect the running host OS and CPU architecture."""
        cls._validate_python_version(python_version)
        machine = platform.machine().lower()
        if machine in {"x86_64", "amd64"}:
            arch = "x86_64"
        elif machine in {"aarch64", "arm64"}:
            arch = "aarch64"
        else:
            msg = f"Unsupported host architecture: {machine}"
            raise RuntimeError(msg)

        if sys.platform.startswith("linux"):
            os_name = "linux"
            libc = "gnu"
            triple = f"{arch}-unknown-linux-gnu"
        elif sys.platform == "darwin":
            os_name = "darwin"
            libc = "apple"
            triple = f"{arch}-apple-darwin"
        elif sys.platform in {"win32", "cygwin"}:
            os_name = "windows"
            libc = "msvc"
            triple = f"{arch}-pc-windows-msvc"
        else:
            msg = f"Unsupported host platform: {sys.platform}"
            raise RuntimeError(msg)

        return cls(
            os_name=os_name,
            arch=arch,
            libc=libc,
            python_version=python_version,
            rust_triple=triple,
        )

    @classmethod
    def resolve(
        cls,
        target: str | None = None,
        *,
        python_version: str = "3.12",
    ) -> "BuildTarget":
        """Resolve a target alias or Rust triple into a BuildTarget."""
        cls._validate_python_version(python_version)
        if not target or target in {"host", "native"}:
            return cls.detect_host(python_version=python_version)
        entry = KNOWN_TARGETS.get(target.strip().lower())
        if entry is None:
            msg = f"Unsupported build target specification: {target}"
            raise ValueError(msg)
        os_name, arch, libc, triple = entry
        return cls(
            os_name=os_name,
            arch=arch,
            libc=libc,
            python_version=python_version,
            rust_triple=triple,
        )

    @staticmethod
    def _validate_python_version(python_version: str) -> None:
        if python_version not in SUPPORTED_PYTHON_VERSIONS:
            supported = ", ".join(SUPPORTED_PYTHON_VERSIONS)
            msg = f"Unsupported Python runtime version: {python_version!r} (expected one of {supported})"
            raise ValueError(msg)
