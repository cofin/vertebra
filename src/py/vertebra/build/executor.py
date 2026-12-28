"""Lockfile-aware JavaScript package manager detection and command execution argv builders."""

import os
import shutil
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal

from vertebra.build.config import BuildConfig
from vertebra.utils.serializers import decode_json

__all__ = (
    "LOCKFILE_PRIORITY",
    "PackageManager",
    "build_exec_argv",
    "build_node_path_env",
    "build_vite_argv",
    "detect_package_manager",
    "find_node_modules_dirs",
    "find_workspace_search_dirs",
    "resolve_local_bin",
)

type PackageManager = Literal["bun", "pnpm", "yarn", "deno", "npm"]

LOCKFILE_PRIORITY: tuple[tuple[str, PackageManager], ...] = (
    ("bun.lock", "bun"),
    ("bun.lockb", "bun"),
    ("pnpm-lock.yaml", "pnpm"),
    ("yarn.lock", "yarn"),
    ("deno.lock", "deno"),
    ("package-lock.json", "npm"),
    ("npm-shrinkwrap.json", "npm"),
)
"""Ordered lockfile filename to package manager mappings checked during detection."""

_VALID_MANAGERS: frozenset[str] = frozenset({"bun", "pnpm", "yarn", "deno", "npm"})
_MANAGER_BINARIES: tuple[tuple[PackageManager, tuple[str, ...]], ...] = (
    ("bun", ("bunx", "bun")),
    ("pnpm", ("pnpm",)),
    ("yarn", ("yarn",)),
    ("deno", ("deno",)),
    ("npm", ("npx", "npm")),
)
_MAX_WORKSPACE_ANCESTORS: int = 8
_VCS_ROOT_MARKERS: tuple[str, ...] = (".git", ".hg", ".jj", ".svn")
_WORKSPACE_ROOT_MARKERS: tuple[str, ...] = (
    "pnpm-workspace.yaml",
    "turbo.json",
    "nx.json",
    "lerna.json",
    "rush.json",
)


def find_workspace_search_dirs(
    start_dir: Path,
    *,
    max_depth: int = _MAX_WORKSPACE_ANCESTORS,
) -> tuple[Path, ...]:
    """Return directories from *start_dir* upward through its nearest workspace or VCS root.

    Stops inclusively at the nearest ancestor containing a workspace manifest or VCS marker.
    When no workspace or VCS boundary exists within *max_depth* levels, returns only the
    resolved *start_dir* so lookups never leak outside standalone directories.
    """
    resolved = start_dir.resolve()
    if max_depth <= 0 or _is_workspace_or_vcs_root(resolved):
        return (resolved,)

    chain: list[Path] = [resolved]
    cursor = resolved
    for _ in range(max_depth):
        parent = cursor.parent
        if parent == cursor:
            break
        chain.append(parent)
        if _is_workspace_or_vcs_root(parent):
            return tuple(chain)
        cursor = parent
    return (resolved,)


def find_node_modules_dirs(
    start_dir: Path,
    *,
    max_depth: int = _MAX_WORKSPACE_ANCESTORS,
) -> tuple[Path, ...]:
    """Return existing ``node_modules`` directories ordered from *start_dir* up to the workspace root."""
    return tuple(
        node_modules
        for directory in find_workspace_search_dirs(start_dir, max_depth=max_depth)
        if (node_modules := directory / "node_modules").is_dir()
    )


def detect_package_manager(
    project_dir: Path,
    *,
    preferred: PackageManager | None = None,
) -> PackageManager:
    """Detect the JavaScript package manager for *project_dir* from lockfiles, ``package.json``, or PATH.

    Args:
        project_dir: Project root directory.
        preferred: Optional explicit package manager override.

    Returns:
        Selected package manager identifier.

    Raises:
        ValueError: If *preferred* is not a supported package manager name.
    """
    if preferred is not None:
        if preferred not in _VALID_MANAGERS:
            valid = ", ".join(sorted(_VALID_MANAGERS))
            msg = f"Unsupported package manager {preferred!r}; expected one of: {valid}"
            raise ValueError(msg)
        return preferred

    frontend_dir = _resolve_frontend_dir(project_dir)
    declared = _detect_from_project_files(frontend_dir)
    if declared is not None:
        return declared

    for manager, binaries in _MANAGER_BINARIES:
        if any(shutil.which(binary) for binary in binaries):
            return manager

    return "npm"


def resolve_local_bin(project_dir: Path, command: str) -> Path | None:
    """Resolve an executable from ``node_modules/.bin/<command>`` across workspace ancestor directories."""
    clean = command.strip()
    if not clean or "/" in clean or "\\" in clean or ".." in clean:
        return None

    frontend_dir = _resolve_frontend_dir(project_dir)
    suffixes: tuple[str, ...] = (".cmd", ".exe", ".bat", ".ps1", "") if sys.platform == "win32" else ("",)
    for directory in find_workspace_search_dirs(frontend_dir):
        bin_dir = directory / "node_modules" / ".bin"
        if not bin_dir.is_dir():
            continue
        for suffix in suffixes:
            candidate = bin_dir / f"{clean}{suffix}"
            if candidate.is_file() and (sys.platform == "win32" or os.access(candidate, os.X_OK)):
                return candidate
    return None


def build_exec_argv(
    cmd: Sequence[str] | str,
    *,
    project_dir: Path,
    manager: PackageManager | None = None,
) -> list[str]:
    """Build an argv list to execute *cmd*, preferring ``node_modules/.bin`` then the detected manager.

    Args:
        cmd: Command name or sequence of command and arguments.
        project_dir: Project root directory used for local binary and lockfile lookup.
        manager: Optional explicit package manager override.

    Returns:
        Command argument list ready for ``subprocess.run`` or ``subprocess.Popen``.

    Raises:
        ValueError: If *cmd* is empty or *manager* is invalid.
        RuntimeError: If neither a local binary nor an executor is available on PATH.
    """
    parts = [cmd] if isinstance(cmd, str) else list(cmd)
    if not parts or not parts[0].strip():
        raise ValueError("Command for build_exec_argv must be non-empty")

    command = parts[0]
    rest = parts[1:]

    frontend_dir = _resolve_frontend_dir(project_dir)
    local_bin = resolve_local_bin(frontend_dir, command)
    if local_bin is not None:
        return [str(local_bin), *rest]

    selected = detect_package_manager(frontend_dir, preferred=manager)
    argv = _manager_exec_argv(selected, command, rest)
    if argv is not None:
        return argv

    if manager is None:
        for fallback_manager, _ in _MANAGER_BINARIES:
            if fallback_manager == selected:
                continue
            fallback_argv = _manager_exec_argv(fallback_manager, command, rest)
            if fallback_argv is not None:
                return fallback_argv

    direct = shutil.which(command)
    if direct is not None:
        return [direct, *rest]

    msg = f"Unable to execute {command!r}: package manager {selected!r} and {command!r} were not found on PATH"
    raise RuntimeError(msg)


def build_vite_argv(
    *args: str,
    project_dir: Path,
    manager: PackageManager | None = None,
) -> list[str]:
    """Build an argv list for invoking Vite with local-bin and lockfile-aware executor resolution.

    Args:
        *args: Arguments forwarded to Vite (for example ``"build"`` or ``"--port", "5173"``).
        project_dir: Project root directory.
        manager: Optional explicit package manager override.

    Returns:
        Command argument list invoking Vite.

    Raises:
        RuntimeError: If Vite and all supported package-manager executors are unavailable.
    """
    frontend_dir = _resolve_frontend_dir(project_dir)
    local_bin = resolve_local_bin(frontend_dir, "vite")
    if local_bin is not None:
        return [str(local_bin), *args]

    declared_manager = manager if manager is not None else _detect_from_project_files(frontend_dir)
    if declared_manager is not None:
        if declared_manager not in _VALID_MANAGERS:
            valid = ", ".join(sorted(_VALID_MANAGERS))
            msg = f"Unsupported package manager {declared_manager!r}; expected one of: {valid}"
            raise ValueError(msg)
        managed_argv = _manager_exec_argv(declared_manager, "vite", list(args))
        if managed_argv is not None:
            return managed_argv

    vite_bin = shutil.which("vite")
    if vite_bin is not None:
        return [vite_bin, *args]

    for candidate_manager, _ in _MANAGER_BINARIES:
        managed_argv = _manager_exec_argv(candidate_manager, "vite", list(args))
        if managed_argv is not None:
            return managed_argv

    msg = "Neither 'vite' nor a supported package-manager executor (bunx, pnpm, yarn, deno, npx) found on PATH (Vite not found)"
    raise RuntimeError(msg)


def build_node_path_env(
    frontend_root: Path,
    *,
    extra_env: Mapping[str, str] | None = None,
    base_env: Mapping[str, str] | None = None,
) -> dict[str, str] | None:
    """Build a subprocess environment with ``<frontend_root>/node_modules`` first on ``NODE_PATH``.

    Args:
        frontend_root: Project or frontend root directory.
        extra_env: Optional extra environment variables to merge into the returned mapping.
        base_env: Optional base environment mapping, defaulting to ``os.environ``.

    Returns:
        A copied environment dictionary with ``NODE_PATH`` prepended when ``node_modules``
        exists and ``extra_env`` merged, or ``None`` when ``node_modules`` does not exist
        and ``extra_env`` is ``None``.
    """
    resolved_root = _resolve_frontend_dir(frontend_root)
    node_modules_dirs = find_node_modules_dirs(resolved_root)
    has_node_modules = bool(node_modules_dirs)
    if not has_node_modules and extra_env is None:
        return None
    env = dict(base_env if base_env is not None else os.environ)
    if has_node_modules:
        new_entries = [str(node_modules) for node_modules in node_modules_dirs]
        new_set = set(new_entries)
        existing = [item for item in env.get("NODE_PATH", "").split(os.pathsep) if item and item not in new_set]
        env["NODE_PATH"] = os.pathsep.join([*new_entries, *existing])
    if extra_env is not None:
        env.update(extra_env)
    return env


def _resolve_frontend_dir(project_dir: Path) -> Path:
    """Resolve the frontend root directory from ``pyproject.toml`` when present, else *project_dir*."""
    root = project_dir.resolve()
    if (root / "pyproject.toml").is_file():
        return BuildConfig.load(root).resolve_frontend_root(root)
    return root


def _is_workspace_or_vcs_root(directory: Path) -> bool:
    """Return True when *directory* contains a VCS root marker or JS workspace root manifest."""
    if any((directory / marker).exists() for marker in _VCS_ROOT_MARKERS):
        return True
    if any((directory / marker).is_file() for marker in _WORKSPACE_ROOT_MARKERS):
        return True
    package_json = directory / "package.json"
    if package_json.is_file():
        try:
            raw = decode_json(package_json.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return False
        if isinstance(raw, dict):
            workspaces = raw.get("workspaces")
            if isinstance(workspaces, list) and workspaces:
                return True
            if isinstance(workspaces, dict) and isinstance(workspaces.get("packages"), list):
                return True
    return False


def _read_package_manager_field(package_json: Path) -> PackageManager | None:
    """Parse the ``packageManager`` field from *package_json* when present and supported."""
    if not package_json.is_file():
        return None
    try:
        raw = decode_json(package_json.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if isinstance(raw, dict):
        field = raw.get("packageManager")
        if isinstance(field, str):
            name = field.split("@", 1)[0].strip().lower()
            if name == "bun":
                return "bun"
            if name == "pnpm":
                return "pnpm"
            if name == "yarn":
                return "yarn"
            if name == "deno":
                return "deno"
            if name == "npm":
                return "npm"
    return None


def _detect_from_project_files(project_dir: Path) -> PackageManager | None:
    """Detect package manager from lockfiles or ``package.json`` ``packageManager`` up to the workspace root."""
    for directory in find_workspace_search_dirs(project_dir):
        for filename, manager in LOCKFILE_PRIORITY:
            if (directory / filename).is_file():
                return manager
        declared = _read_package_manager_field(directory / "package.json")
        if declared is not None:
            return declared
    return None


def _manager_exec_argv(manager: PackageManager, command: str, rest: list[str]) -> list[str] | None:
    """Resolve the manager-specific executor argv if the manager binary is on PATH."""
    if manager == "bun":
        bunx_bin = shutil.which("bunx")
        if bunx_bin is not None:
            return [bunx_bin, command, *rest]
        bun_bin = shutil.which("bun")
        if bun_bin is not None:
            return [bun_bin, "x", command, *rest]
        return None
    if manager == "pnpm":
        pnpm_bin = shutil.which("pnpm")
        return [pnpm_bin, "exec", command, *rest] if pnpm_bin is not None else None
    if manager == "yarn":
        yarn_bin = shutil.which("yarn")
        return [yarn_bin, "exec", command, *rest] if yarn_bin is not None else None
    if manager == "deno":
        deno_bin = shutil.which("deno")
        return [deno_bin, "run", "-A", command, *rest] if deno_bin is not None else None
    npx_bin = shutil.which("npx")
    return [npx_bin, command, *rest] if npx_bin is not None else None
