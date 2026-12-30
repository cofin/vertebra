"""Process supervisor for the Vertebra server.

Manages the lifecycle of the Rust HTTP server binary.
"""

import contextlib
import logging
import os
import shutil
import signal
import subprocess
import sys
import sysconfig
import threading
from collections.abc import MutableMapping
from pathlib import Path
from typing import Any

import msgspec

from vertebra.server.platform import SHMAllocationPolicy

__all__ = (
    "EmbeddedPythonRuntime",
    "build_server_command",
    "find_repo_root",
    "find_server_binary",
    "is_packaged_server_binary",
    "resolve_shutdown_timeout_ms",
    "run_supervisor",
)

logger = logging.getLogger("vertebra.supervisor")

_SERVER_BINARY_NAMES: tuple[str, ...] = ("vertebra-server", "vertebra-server.exe")
_LOADER_PATH_VARS: dict[str, str] = {"win32": "PATH", "darwin": "DYLD_LIBRARY_PATH"}


def resolve_shutdown_timeout_ms(
    drain_timeout_ms: int,
    shutdown_timeout_ms: int | None = None,
) -> int:
    """Resolve and validate the hard shutdown timeout against ``drain_timeout_ms``.

    Args:
        drain_timeout_ms: Graceful drain window in milliseconds; must be non-negative.
        shutdown_timeout_ms: Explicit hard shutdown timeout in milliseconds, or ``None``
            to default to ``max(30_000, drain_timeout_ms + 5_000)``.

    Returns:
        Effective shutdown timeout in milliseconds, guaranteed ``>= drain_timeout_ms``.

    Raises:
        ValueError: If ``drain_timeout_ms < 0`` or an explicit ``shutdown_timeout_ms`` is
            smaller than ``drain_timeout_ms``.
    """
    if drain_timeout_ms < 0:
        msg = f"drain_timeout_ms must be non-negative, got {drain_timeout_ms}"
        raise ValueError(msg)
    if shutdown_timeout_ms is None:
        return max(30_000, drain_timeout_ms + 5_000)
    if shutdown_timeout_ms < drain_timeout_ms:
        msg = (
            f"shutdown_timeout_ms ({shutdown_timeout_ms}) must be greater than or equal to "
            f"drain_timeout_ms ({drain_timeout_ms})"
        )
        raise ValueError(msg)
    return shutdown_timeout_ms


def is_packaged_server_binary(binary: str | Path) -> bool:
    """Return True when ``binary`` resolves inside ``<vertebra>/bin`` or Python ``scripts`` without env override."""
    if os.getenv("VERTEBRA_SERVER_BINARY"):
        return False
    try:
        resolved = Path(binary).resolve()
    except OSError:
        return False
    pkg_bin_dir = (Path(__file__).resolve().parent.parent / "bin").resolve()
    if resolved.is_relative_to(pkg_bin_dir):
        return True
    scripts_dir = sysconfig.get_path("scripts")
    if scripts_dir:
        try:
            resolved_scripts = Path(scripts_dir).resolve()
        except OSError:
            return False
        return resolved.is_relative_to(resolved_scripts)
    return False


class EmbeddedPythonRuntime(msgspec.Struct, frozen=True, gc=False):
    """Host CPython embedding metadata exported to ``vertebra-server`` subprocesses."""

    python_home: Path
    library_dir: Path | None
    library_name: str | None
    is_shared: bool
    platform: str = sys.platform

    @classmethod
    def detect(cls) -> "EmbeddedPythonRuntime":
        """Inspect the running CPython interpreter for ``PYTHONHOME`` and shared ``libpython`` paths."""
        python_home = Path(sys.base_prefix)
        libdir_raw = sysconfig.get_config_var("LIBDIR")
        ldlibrary_raw = sysconfig.get_config_var("LDLIBRARY")
        enable_shared_raw = sysconfig.get_config_var("ENABLE_SHARED")
        framework_raw = sysconfig.get_config_var("PYTHONFRAMEWORK")
        plat = sys.platform

        library_dir = Path(libdir_raw) if isinstance(libdir_raw, str) and libdir_raw else None
        library_name = str(ldlibrary_raw) if isinstance(ldlibrary_raw, str) and ldlibrary_raw else None

        if plat == "win32" or os.name == "nt":
            resolved_dir = library_dir or python_home
            return cls(
                python_home=python_home,
                library_dir=resolved_dir,
                library_name=library_name,
                is_shared=True,
                platform="win32",
            )

        is_static_archive = library_name is not None and library_name.endswith(".a")
        is_macos_framework = plat == "darwin" and isinstance(framework_raw, str) and bool(framework_raw.strip())
        enable_shared_norm = str(enable_shared_raw).strip().lower()
        is_explicit_shared = enable_shared_raw is True or enable_shared_raw == 1 or enable_shared_norm in {"1", "true"}
        is_explicit_static = (
            enable_shared_raw is False or enable_shared_raw == 0 or enable_shared_norm in {"0", "false"}
        )
        has_shared_path = (not is_static_archive) and library_dir is not None and library_name is not None
        if is_macos_framework and has_shared_path:
            is_shared = True
        elif is_explicit_static or not has_shared_path:
            is_shared = False
        elif is_explicit_shared:
            is_shared = True
        elif library_dir is not None and library_name is not None:
            is_shared = (library_dir / library_name).exists()
        else:
            is_shared = False
        return cls(
            python_home=python_home,
            library_dir=library_dir,
            library_name=library_name,
            is_shared=is_shared,
            platform=plat,
        )

    def require_shared_library(self, binary: str | Path) -> None:
        """Fail loudly when a packaged POSIX ``vertebra-server`` lacks a shared ``libpython`` runtime."""
        if self.platform == "win32" or not is_packaged_server_binary(binary):
            return
        if not self.is_shared or self.library_dir is None or not self.library_name:
            msg = (
                "Packaged vertebra-server requires a shared libpython installation "
                "(sysconfig LIBDIR/LDLIBRARY with ENABLE_SHARED=1), but this Python interpreter "
                "is statically linked or missing shared library metadata. Install a shared CPython "
                "build (for example via 'uv python install') or set VERTEBRA_SERVER_BINARY."
            )
            raise SystemExit(msg)

    def apply(self, env: MutableMapping[str, str]) -> MutableMapping[str, str]:
        """Export ``PYTHONHOME`` and prepend ``library_dir`` to the platform dynamic loader variable."""
        env["PYTHONHOME"] = str(self.python_home)
        if self.library_dir is None:
            return env
        lib_entry = str(self.library_dir)
        var_name = _LOADER_PATH_VARS.get(self.platform, "LD_LIBRARY_PATH")
        existing = env.get(var_name, "")
        if not existing:
            env[var_name] = lib_entry
            return env
        parts = [part for part in existing.split(os.pathsep) if part]
        if parts and parts[0] == lib_entry:
            return env
        env[var_name] = os.pathsep.join([lib_entry, *parts])
        return env


class _SigtermInterrupt(BaseException):
    """Internal control-flow signal raised on main-thread SIGTERM to enforce shutdown timeout."""


def run_supervisor(
    *,
    server_cmd: list[str],
    env: dict[str, str],
    drain_timeout_ms: int = 5000,
    shutdown_timeout_ms: int | None = None,
) -> int:
    """Spawn the Rust server binary and wait for it to exit."""
    if not server_cmd:
        msg = "server_cmd must not be empty"
        raise ValueError(msg)

    resolved_shutdown_ms = resolve_shutdown_timeout_ms(drain_timeout_ms, shutdown_timeout_ms)

    SHMAllocationPolicy().validate_environment()

    full_env = os.environ | env
    runtime = EmbeddedPythonRuntime.detect()
    runtime.require_shared_library(server_cmd[0])
    runtime.apply(full_env)
    full_env["VERTEBRA_DRAIN_TIMEOUT_MS"] = str(drain_timeout_ms)
    full_env["VERTEBRA_SHUTDOWN_TIMEOUT_MS"] = str(resolved_shutdown_ms)

    popen_kwargs: dict[str, Any] = {"env": full_env}
    if os.name == "posix":
        popen_kwargs["start_new_session"] = True
    proc = subprocess.Popen(server_cmd, **popen_kwargs)
    prev_sigterm = None
    prev_sighup = None
    installed_sigterm = False
    installed_sighup = False
    stopping = False
    if threading.current_thread() is threading.main_thread():
        if hasattr(signal, "SIGTERM"):

            def _forward_sigterm(signum: int, _frame: object) -> None:
                nonlocal stopping
                if proc.poll() is None:
                    with contextlib.suppress(ProcessLookupError, OSError):
                        proc.send_signal(signum)
                if not stopping:
                    stopping = True
                    raise _SigtermInterrupt

            with contextlib.suppress(OSError, ValueError):
                prev_sigterm = signal.getsignal(signal.SIGTERM)
                signal.signal(signal.SIGTERM, _forward_sigterm)
                installed_sigterm = True
        if os.name == "posix" and hasattr(signal, "SIGHUP"):

            def _forward_sighup(_signum: int, _frame: object) -> None:
                if proc.poll() is None:
                    with contextlib.suppress(ProcessLookupError, OSError):
                        os.kill(proc.pid, signal.SIGHUP)

            with contextlib.suppress(OSError, ValueError):
                prev_sighup = signal.getsignal(signal.SIGHUP)
                signal.signal(signal.SIGHUP, _forward_sighup)
                installed_sighup = True
    try:
        return proc.wait()
    except _SigtermInterrupt:
        return _wait_or_force_stop(proc, resolved_shutdown_ms / 1000)
    except KeyboardInterrupt:
        stopping = True
        if proc.poll() is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                if os.name == "posix" and hasattr(signal, "SIGTERM"):
                    proc.send_signal(signal.SIGTERM)
                else:
                    proc.terminate()
        banner_mod = sys.modules.get("vertebra.cli.banner")
        if banner_mod is not None:
            with contextlib.suppress(Exception):
                banner_mod.render_shutdown()

        return _wait_or_force_stop(proc, resolved_shutdown_ms / 1000)
    finally:
        if installed_sigterm and prev_sigterm is not None:
            with contextlib.suppress(OSError, ValueError):
                signal.signal(signal.SIGTERM, prev_sigterm)
        if installed_sighup and prev_sighup is not None:
            with contextlib.suppress(OSError, ValueError):
                signal.signal(signal.SIGHUP, prev_sighup)


def _force_kill_process(proc: subprocess.Popen[Any]) -> None:
    """Terminate the child process group with ``SIGKILL`` on POSIX, falling back to ``proc.kill()``."""
    if os.name == "posix" and hasattr(os, "killpg") and hasattr(signal, "SIGKILL"):
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, OSError):
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()
        return
    with contextlib.suppress(ProcessLookupError, OSError):
        proc.kill()


def _wait_or_force_stop(proc: subprocess.Popen[Any], timeout_s: float, *, force_timeout_s: float = 5.0) -> int:
    """Wait ``timeout_s`` for the server to drain, then make it exit.

    A draining server ignores further ``SIGTERM`` signals, so on POSIX the follow-up is ``SIGINT``,
    which makes it exit without draining. Repeated ``KeyboardInterrupt`` escalates immediately so a
    second ``Ctrl+C`` never leaves a detached child process running. Forced escalation after
    ``force_timeout_s`` sends ``SIGKILL`` to the child's process group on POSIX when available,
    falling back to ``proc.kill()``.

    Returns:
        The server's exit code.
    """
    try:
        return proc.wait(timeout=timeout_s)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        logger.warning("Server did not exit after timeout, stopping it without draining")
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.send_signal(signal.SIGINT if os.name == "posix" else signal.SIGTERM)
    try:
        return proc.wait(timeout=force_timeout_s)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        logger.warning("Server still running, killing it")
        _force_kill_process(proc)
        return proc.wait()


def find_repo_root(start: Path) -> Path | None:
    """Find the repository root by looking for pyproject.toml."""
    for parent in [start, *start.parents]:
        if (parent / "pyproject.toml").exists():
            return parent
    return None


def find_server_binary() -> str:
    """Find the vertebra-server binary, honoring CARGO_TARGET_DIR and freshest release artifacts."""
    if env_path := os.getenv("VERTEBRA_SERVER_BINARY"):
        return env_path

    target_dirs: list[Path] = []
    if cargo_target := os.getenv("CARGO_TARGET_DIR"):
        cargo_dir = Path(cargo_target)
        for profile in ("release", "debug"):
            if explicit_bin := _first_existing_binary(cargo_dir / profile):
                return explicit_bin
        target_dirs.append(cargo_dir)

    if pkg_bin := _first_existing_binary(Path(__file__).resolve().parent.parent / "bin"):
        return pkg_bin

    repo_root = find_repo_root(Path(__file__).resolve())
    if repo_root:
        target_dirs.extend([repo_root / "target", repo_root / "src" / "rs" / "target"])

    for profile in ("release", "debug"):
        existing = [
            candidate
            for target_dir in target_dirs
            for name in _SERVER_BINARY_NAMES
            if (candidate := target_dir / profile / name).exists()
        ]
        if existing:
            return str(max(existing, key=lambda candidate: candidate.stat().st_mtime_ns))

    if (scripts_dir := sysconfig.get_path("scripts")) and (
        scripts_bin := _first_existing_binary(Path(scripts_dir), files_only=True)
    ):
        return scripts_bin

    if which_bin := shutil.which("vertebra-server"):
        return which_bin

    msg = "Unable to locate vertebra-server binary. Please set VERTEBRA_SERVER_BINARY."
    raise SystemExit(msg)


def build_server_command(binary: str | None = None) -> list[str]:
    """Build command to start the Rust server."""
    server_bin = binary or find_server_binary()
    EmbeddedPythonRuntime.detect().require_shared_library(server_bin)
    return [server_bin]


def _first_existing_binary(directory: Path, *, files_only: bool = False) -> str | None:
    for name in _SERVER_BINARY_NAMES:
        candidate = directory / name
        if candidate.is_file() if files_only else candidate.exists():
            return str(candidate)
    return None
