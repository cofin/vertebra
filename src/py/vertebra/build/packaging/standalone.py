"""Standalone relocatable directory builder for Vertebra applications."""

import hashlib
import os
import py_compile
import re
import shutil
import subprocess
import sys
import tarfile
import tomllib
import warnings
from contextlib import ExitStack
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Any, Literal
from urllib.parse import unquote, urlsplit

from vertebra.build.packaging.targets import BuildTarget
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, format_json

__all__ = ("StandaloneBuilder", "detect_freethreaded_sdist_packages")

_EXCLUDED_DIRS: frozenset[str] = frozenset(
    {
        ".git",
        ".hg",
        ".jj",
        ".venv",
        ".venv-ft",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        "node_modules",
        "dist",
        "build",
    }
)
_SHA256 = re.compile(r"[a-f0-9]{64}")
_REQUIREMENT = re.compile(r"[A-Za-z0-9_.-]+(?:\[[A-Za-z0-9_., -]+\])?==[A-Za-z0-9_.+!-]+(?:\s*;\s*[^#]+)?")
_LIBPYTHON = re.compile(r"libpython(3\.\d+t?)(?:\.so(?:\.\d+)*|\.dylib)")
_CPYTHON_TAG = re.compile(r"cp(\d)(\d+)t?")
_RUNTIME_PYTHON = "runtime/bin/python3"
_RUNTIME_SERVER = "bin/vertebra-server"
_STAGE_MANIFESTS = ("manifest.json", "build-manifest.json")
_PYTHON_METADATA = """
import json, platform, sys, sysconfig
print(json.dumps({
    "base_prefix": sys.base_prefix, "machine": platform.machine(), "platform": sys.platform,
    "version": platform.python_version(), "implementation": sys.implementation.name,
    "free_threaded": bool(sysconfig.get_config_var("Py_GIL_DISABLED")),
    "library": sysconfig.get_config_var("LDLIBRARY"), "stdlib": sysconfig.get_path("stdlib"),
}))
"""
_EMBEDDED_SERVER_ENV = (
    "    srv_env = os.environ.copy()\n"
    "    try:\n"
    "        from vertebra.supervisor import EmbeddedPythonRuntime\n\n"
    "        EmbeddedPythonRuntime.detect().apply(srv_env)\n"
    "    except ImportError:\n"
    "        pass\n"
)
_ZERO_ARGUMENT_PREDICATE = (
    "def _accepts_zero_positional_args(fn: object) -> bool:\n"
    "    if not callable(fn) or hasattr(fn, '__rsgi__'):\n"
    "        return False\n"
    "    if inspect.iscoroutinefunction(fn) or (\n"
    "        not inspect.isfunction(fn)\n"
    "        and not inspect.ismethod(fn)\n"
    "        and inspect.iscoroutinefunction(getattr(fn, '__call__', None))\n"
    "    ):\n"
    "        return False\n"
    "    try:\n"
    "        sig = inspect.signature(fn)\n"
    "    except (TypeError, ValueError):\n"
    "        return False\n"
    "    for param in sig.parameters.values():\n"
    "        if (\n"
    "            param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)\n"
    "            and param.default is inspect.Parameter.empty\n"
    "        ):\n"
    "            return False\n"
    "    return True\n"
)
_ENTRY_PROBE = (
    "import importlib\n"
    "import inspect\n"
    "import os\n"
    "import sys\n\n\n"
    f"{_ZERO_ARGUMENT_PREDICATE}\n\n"
    "app_dir = os.getcwd()\n"
    'extra_site = os.environ.get("VERTEBRA_PROBE_SITE_PACKAGES") or os.path.join(os.path.dirname(app_dir), "site-packages")\n'
    "sys.path[:0] = [app_dir, extra_site]\n"
    "target = getattr(importlib.import_module(sys.argv[1]), sys.argv[2])\n"
    "runner = None if inspect.isclass(target) else getattr(target, 'run', None)\n"
    "command = _accepts_zero_positional_args(target) or _accepts_zero_positional_args(runner)\n"
    'print("command" if command else "server")\n'
)
_SIDECAR_SERVER_ENV = (
    '    runtime = os.path.join(root, "runtime")\n'
    '    env = {key: val for key, val in os.environ.items() if not key.startswith(("PYTHON", "DYLD_", "LD_"))}\n'
    '    env.pop("VIRTUAL_ENV", None)\n'
    '    env["PYTHONHOME"] = runtime\n'
    '    env["PYTHONNOUSERSITE"] = "1"\n'
    '    env["PYTHONDONTWRITEBYTECODE"] = "1"\n'
    '    env["VERTEBRA_PYTHON_BIN"] = os.path.join(runtime, "bin", "python3")\n'
    '    loader_path = "DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"\n'
    '    env[loader_path] = os.path.join(runtime, "lib")\n'
)
_ENTRY_KINDS = frozenset({"auto", "server", "command"})
_LOCKFILE_SOURCES: tuple[tuple[str, str], ...] = (
    ("uv.lock", "package"),
    ("pylock.toml", "packages"),
)

type EntryKind = Literal["server", "command"]


def detect_freethreaded_sdist_packages(project_dir: Path, target: BuildTarget) -> tuple[str, ...]:
    """Detect locked dependencies without free-threaded wheels compatible with ``target``.

    Inspects ``uv.lock`` (``[[package]]``) and ``pylock.toml`` (PEP 751 ``[[packages]]``) under
    ``project_dir`` when targeting a free-threaded Python build (e.g. ``3.14t`` or ``3.15t``).
    Workspace and editable entries that carry neither ``sdist`` nor ``wheels`` are skipped.

    Args:
        project_dir: Project root directory containing optional lockfiles.
        target: Resolved build target triple and Python runtime version.

    Returns:
        Sorted, deduplicated ``name==version`` (or ``name``) entries lacking a compatible
        pure-Python or free-threaded native wheel, or an empty tuple for GIL targets.
    """
    if not target.is_freethreaded:
        return ()
    expected_abi = _freethreaded_abi_tag(target.python_version)
    flagged: set[str] = set()
    for filename, table_key in _LOCKFILE_SOURCES:
        lock_path = project_dir / filename
        if not lock_path.is_file():
            continue
        try:
            with lock_path.open("rb") as stream:
                payload = tomllib.load(stream)
        except (OSError, tomllib.TOMLDecodeError) as exc:
            warnings.warn(
                f"Skipping unreadable lockfile {lock_path}: {exc}",
                UserWarning,
                stacklevel=2,
            )
            continue
        entries = payload.get(table_key)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            name = entry.get("name")
            if not isinstance(name, str) or not name:
                continue
            sdist = entry.get("sdist")
            wheels = entry.get("wheels")
            has_sdist = bool(sdist)
            wheel_list = wheels if isinstance(wheels, list) and wheels else None
            if not has_sdist and wheel_list is None:
                continue
            if wheel_list is not None and any(
                _wheel_entry_compatible(wheel, expected_abi, target) for wheel in wheel_list
            ):
                continue
            version = entry.get("version")
            label = f"{name}=={version}" if isinstance(version, str) and version else name
            flagged.add(label)
    return tuple(sorted(flagged))


class StandaloneBuilder:
    """Build a standalone relocatable directory distribution for a Vertebra application."""

    __slots__ = (
        "entrypoint",
        "include_agent_skills",
        "profile",
        "project_dir",
        "server_binary",
        "target",
    )

    def __init__(
        self,
        project_dir: Path,
        target: BuildTarget,
        entrypoint: str = "app:app",
        *,
        server_binary: Path | None = None,
        profile: str = "release",
        include_agent_skills: bool = False,
    ) -> None:
        self.project_dir = project_dir
        self.target = target
        self.entrypoint = entrypoint
        self.server_binary = server_binary
        self.profile = profile
        self.include_agent_skills = include_agent_skills

    def build(
        self,
        output_dir: Path,
        *,
        emit_warnings: bool = True,
        freethreaded_sdist_packages: tuple[str, ...] | None = None,
    ) -> Path:
        """Stage application sources, compile hash-checked bytecode, and write manifest.json and __main__.py.

        Bytecode goes to `__pycache__/<name>.<tag>.pyc` for the building interpreter's cache tag, where
        the import system finds it. It uses `PycInvalidationMode.CHECKED_HASH` and app-relative source
        paths, so `.pyc` files carry neither mtimes nor build-machine paths and repeated builds of the
        same tree produce identical bytes.
        Lockfiles (`*.lock`, `pylock.toml`, `pyproject.toml`) are staged as-is for whichever
        package manager the project uses.
        """
        return self._build(
            output_dir,
            emit_warnings=emit_warnings,
            freethreaded_sdist_packages=freethreaded_sdist_packages,
        )

    def build_sidecar(
        self,
        output_dir: Path,
        *,
        runtime_archive: Path,
        runtime_sha256: str,
        wheelhouse: Path,
        requirements_lock: Path,
        server_sha256: str,
        excluded_paths: tuple[Path, ...] = (),
        entry_kind: EntryKind | Literal["auto"] = "auto",
        emit_warnings: bool = True,
        freethreaded_sdist_packages: tuple[str, ...] | None = None,
    ) -> Path:
        """Stage a verified native Python, offline wheels and matching server for a Tauri sidecar.

        The bootstrap is rendered for one entry kind. ``auto`` imports the entry once at build time with
        the staged interpreter to choose: ``command`` for a zero-argument callable or ``run``, else
        ``server``. A server-kind launch starts ``vertebra-server`` without importing the application.
        """
        if entry_kind not in _ENTRY_KINDS:
            raise ValueError(f"Unsupported Tauri sidecar entry kind: {entry_kind!r}")
        self.target.require_native_sidecar_staging()
        if self.server_binary is None:
            raise ValueError("A Tauri sidecar requires an explicit verified vertebra-server binary")
        archive = runtime_archive.resolve(strict=True)
        server_input = self.server_binary.resolve(strict=True)
        wheels = wheelhouse.resolve(strict=True)
        lock = requirements_lock.resolve(strict=True)
        if not wheels.is_dir():
            raise ValueError("The offline wheelhouse must be a local directory")
        requirements = _read_requirements_lock(lock)
        output = output_dir.resolve()
        project = self.project_dir.resolve(strict=True)
        inputs = {archive, server_input, wheels, lock}
        if (
            output_dir.is_symlink()
            or project.is_relative_to(output)
            or any(item.is_relative_to(output) or output.is_relative_to(item) for item in inputs)
            or (output.exists() and not output.is_dir())
        ):
            raise ValueError("Sidecar staging output must be a dedicated directory away from build inputs")
        output.parent.mkdir(parents=True, exist_ok=True)
        sdist_warnings = self._resolve_freethreaded_sdist_warnings(
            emit_warnings=emit_warnings,
            freethreaded_sdist_packages=freethreaded_sdist_packages,
            stacklevel=3,
        )
        with TemporaryDirectory(prefix=f".{output.name}-", dir=output.parent) as workspace:
            scratch = Path(workspace)
            stage = scratch / "staged"
            _stage_python(archive, runtime_sha256, scratch / "unpacked", stage / "runtime")
            python_meta = _validate_python(stage, self.target)
            stdlib = stage / python_meta["stdlib"]
            ignored = inputs | {output, scratch} | {path.resolve() for path in excluded_paths}
            skills_staged = self._build_app(stage, ignored=ignored)
            server = stage / _RUNTIME_SERVER
            server.parent.mkdir()
            shutil.copyfile(server_input, server)
            server.chmod(0o755)
            _require_digest(server, server_sha256, "Vertebra server")
            link = _validate_server(server, stage / "runtime" / "lib", self.target)
            _install_wheels(stage, scratch, wheels, requirements)
            module_name, attribute = self._entry_target()
            kind: EntryKind = _probe_entry_kind(stage, module_name, attribute) if entry_kind == "auto" else entry_kind
            compiled_count = _compile_bytecode(stage, stdlib)
            manifest = self._manifest(
                compiled_count,
                server_binary_rel=_RUNTIME_SERVER,
                agent_skills_staged=skills_staged,
                offline=True,
                freethreaded_sdist_warnings=sdist_warnings,
            )
            manifest["entry_kind"] = kind
            manifest["runtime"] = {
                "python": _RUNTIME_PYTHON,
                "python_version": python_meta["version"],
                "library": f"runtime/lib/{link}",
                "site_packages": "site-packages",
                "archive": archive.name,
                "archive_sha256": _expected_hash(runtime_sha256, "Python runtime archive"),
                "requirements_sha256": hashlib.sha256(requirements).hexdigest(),
                "server_source_sha256": _expected_hash(server_sha256, "Vertebra server"),
                "server_sha256": _file_hash(server),
            }
            self._write_outputs(stage, manifest, server_binary_rel=_RUNTIME_SERVER, entry_kind=kind)
            _publish_directory(stage, output, scratch / "previous")
        return output

    def _resolve_freethreaded_sdist_warnings(
        self,
        *,
        emit_warnings: bool,
        freethreaded_sdist_packages: tuple[str, ...] | None,
        stacklevel: int,
    ) -> tuple[str, ...]:
        if not self.target.is_freethreaded:
            return ()
        packages = (
            detect_freethreaded_sdist_packages(self.project_dir, self.target)
            if freethreaded_sdist_packages is None
            else freethreaded_sdist_packages
        )
        if packages and emit_warnings:
            warnings.warn(
                _format_freethreaded_sdist_warning(packages, self.target),
                UserWarning,
                stacklevel=stacklevel,
            )
        return packages

    def _build(
        self,
        output_dir: Path,
        *,
        emit_warnings: bool = True,
        freethreaded_sdist_packages: tuple[str, ...] | None = None,
    ) -> Path:
        self._project_root()
        sdist_warnings = self._resolve_freethreaded_sdist_warnings(
            emit_warnings=emit_warnings,
            freethreaded_sdist_packages=freethreaded_sdist_packages,
            stacklevel=4,
        )
        dist_root = output_dir.resolve()
        if dist_root.exists():
            shutil.rmtree(dist_root)
        agent_skills_staged = self._build_app(dist_root)

        app_stage = dist_root / "app"
        compiled_count = 0
        cache_tag = sys.implementation.cache_tag
        for py_file in sorted(app_stage.rglob("*.py")):
            cfile = py_file.parent / "__pycache__" / f"{py_file.stem}.{cache_tag}.pyc"
            py_compile.compile(
                str(py_file),
                cfile=str(cfile),
                dfile=py_file.relative_to(app_stage).as_posix(),
                doraise=True,
                invalidation_mode=py_compile.PycInvalidationMode.CHECKED_HASH,
            )
            compiled_count += 1

        staged_binary_rel: str | None = None
        if self.server_binary is not None:
            binary_src = self.server_binary.resolve()
            if not binary_src.is_file():
                msg = f"Server binary does not exist: {binary_src}"
                raise FileNotFoundError(msg)
            bin_dir = dist_root / "bin"
            bin_dir.mkdir(parents=True, exist_ok=True)
            staged_bin = bin_dir / binary_src.name
            shutil.copy2(binary_src, staged_bin)
            staged_bin.chmod(0o755)
            staged_binary_rel = f"bin/{binary_src.name}"

        manifest = self._manifest(
            compiled_count,
            server_binary_rel=staged_binary_rel,
            agent_skills_staged=agent_skills_staged,
            freethreaded_sdist_warnings=sdist_warnings,
        )
        self._write_outputs(dist_root, manifest, server_binary_rel=staged_binary_rel)
        return dist_root

    def _project_root(self) -> Path:
        project_root = self.project_dir.resolve()
        if not project_root.exists():
            msg = f"Project directory does not exist: {project_root}"
            raise FileNotFoundError(msg)
        if self.include_agent_skills and self._is_vertebra_repo_root(project_root):
            msg = "Refusing to bundle Vertebra repository's own .agents/skills into an application distribution."
            raise ValueError(msg)
        return project_root

    def _build_app(self, dist_root: Path, *, ignored: set[Path] | None = None) -> bool:
        project_root = self._project_root()
        app_stage = dist_root / "app"
        app_stage.mkdir(parents=True, exist_ok=True)
        offline = ignored is not None
        excluded = ignored or set()
        patterns = shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo", ".pytest_cache", "node_modules", "target")

        def ignore_tree(path: str, names: list[str]) -> set[str]:
            return set(patterns(path, names)) | {name for name in names if Path(path) / name in excluded}

        for child in sorted(project_root.iterdir()):
            if child.name in _EXCLUDED_DIRS or child.name.startswith(".") or child in excluded:
                continue
            if offline and child.is_symlink():
                raise ValueError(f"Sidecar application source contains a symbolic link: {child.name}")
            dest = app_stage / child.name
            if child.is_dir():
                shutil.copytree(child, dest, symlinks=offline, ignore=ignore_tree)
            elif child.suffix in {".py", ".toml", ".json", ".lock"}:
                shutil.copy2(child, dest)

        agent_skills_staged = False
        if self.include_agent_skills:
            skills_src = project_root / ".agents" / "skills"
            if skills_src.is_dir():
                if offline and (skills_src.is_symlink() or not skills_src.resolve().is_relative_to(project_root)):
                    raise ValueError("Sidecar application skills must be stored inside the project")
                skills_dest = app_stage / ".agents" / "skills"
                skills_dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copytree(
                    skills_src,
                    skills_dest,
                    symlinks=offline,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".DS_Store"),
                )
                agent_skills_staged = True
        if offline:
            for path in app_stage.rglob("*"):
                if path.is_symlink():
                    raise ValueError(
                        f"Sidecar application source contains a symbolic link: {path.relative_to(app_stage)}"
                    )
        return agent_skills_staged

    def _manifest(
        self,
        compiled_count: int,
        *,
        server_binary_rel: str | None,
        agent_skills_staged: bool = False,
        offline: bool = False,
        freethreaded_sdist_warnings: tuple[str, ...] = (),
    ) -> dict[str, object]:
        platform = {
            "os": self.target.os_name,
            "arch": self.target.arch,
            "libc": self.target.libc,
            "python_version": self.target.python_version,
            "rust_triple": self.target.rust_triple,
        }
        if not offline:
            platform["pbs_url"] = self.target.pbs_url
        manifest: dict[str, object] = {
            "entrypoint": self.entrypoint,
            "profile": self.profile,
            "target": platform,
            "compiled_modules": compiled_count,
        }
        if server_binary_rel is not None:
            manifest["server_binary"] = server_binary_rel
        if agent_skills_staged:
            manifest["agent_skills_staged"] = True
        if freethreaded_sdist_warnings:
            manifest["freethreaded_sdist_warnings"] = list(freethreaded_sdist_warnings)
        return manifest

    def _write_outputs(
        self,
        dist_root: Path,
        manifest: dict[str, object],
        *,
        server_binary_rel: str | None,
        entry_kind: EntryKind | None = None,
    ) -> None:
        bootstrap = (
            self._render_bootstrap(server_binary_rel=server_binary_rel)
            if entry_kind is None
            else self._render_sidecar_bootstrap(entry_kind)
        )
        (dist_root / "__main__.py").write_text(bootstrap, encoding="utf-8")
        if entry_kind is not None:
            manifest["staged_paths"] = _staged_paths(dist_root)
        formatted = format_json(manifest, indent=2)
        for filename in _STAGE_MANIFESTS:
            (dist_root / filename).write_text(formatted + "\n", encoding="utf-8")

    @staticmethod
    def _is_vertebra_repo_root(project_root: Path) -> bool:
        """Return True when ``project_root`` is Vertebra's own framework source repository."""
        return (project_root / "src" / "rs" / "vertebra-core").exists() and (
            project_root / "src" / "py" / "vertebra"
        ).exists()

    def _entry_target(self) -> tuple[str, str]:
        module_name, _, attr_name = self.entrypoint.partition(":")
        return module_name, attr_name or "app"

    def _render_sidecar_bootstrap(self, kind: EntryKind) -> str:
        """Render the sidecar bootstrap for one entry kind.

        Args:
            kind: ``server`` replaces the process with the bundled server and imports only ``os`` and
                ``sys``; ``command`` imports the entry once and calls it or its zero-argument ``run``.

        Returns:
            The bootstrap source.
        """
        module_name, attribute = self._entry_target()
        header = '"""Auto-generated Vertebra Tauri sidecar bootstrap."""\n\n{imports}import os\nimport sys\n\n\n'
        locations = (
            "    root = os.path.dirname(os.path.abspath(__file__))\n"
            '    app_dir = os.path.join(root, "app")\n'
            f"    server = os.path.join(root, {_RUNTIME_SERVER!r})\n"
        )
        footer = '\n\nif __name__ == "__main__":\n    sys.exit(main())\n'
        if kind == "server":
            return (
                header.format(imports="")
                + "def main() -> int:\n"
                + locations
                + "    if not os.path.isfile(server):\n"
                + '        sys.stderr.write("vertebra-server binary not found\\n")\n'
                + "        return 1\n"
                + _SIDECAR_SERVER_ENV
                + f'    env["VERTEBRA_APP"] = {f"{module_name}:{attribute}"!r}\n'
                + '    env["VERTEBRA_APP_ROOT"] = app_dir\n'
                + '    env["VERTEBRA_SERVER_BINARY"] = server\n'
                + '    env["PYTHONPATH"] = app_dir + os.pathsep + os.path.join(root, "site-packages")\n'
                + "    os.chdir(app_dir)\n"
                + "    os.execve(server, [server, *sys.argv[1:]], env)\n"
                + footer
            )
        return (
            header.format(imports="import importlib\nimport inspect\n")
            + f"{_ZERO_ARGUMENT_PREDICATE}\n\n"
            + "def main() -> int:\n"
            + locations
            + '    os.environ["VERTEBRA_APP_ROOT"] = app_dir\n'
            + '    os.environ["VERTEBRA_SERVER_BINARY"] = server\n'
            + "    os.chdir(app_dir)\n"
            + '    sys.path.insert(0, os.path.join(root, "site-packages"))\n'
            + "    sys.path.insert(0, app_dir)\n"
            + f"    target = getattr(importlib.import_module({module_name!r}), {attribute!r})\n"
            + "    if _accepts_zero_positional_args(target):\n"
            + "        ret = target()\n"
            + "        return ret if isinstance(ret, int) else 0\n"
            + "    runner = None if inspect.isclass(target) else getattr(target, 'run', None)\n"
            + "    if _accepts_zero_positional_args(runner):\n"
            + "        ret = runner()\n"
            + "        return ret if isinstance(ret, int) else 0\n"
            + '    sys.stderr.write("Sidecar entrypoint is not a zero-argument command\\n")\n'
            + "    return 1\n"
            + footer
        )

    def _render_bootstrap(self, *, server_binary_rel: str | None = None) -> str:
        module_name, attr_name = self._entry_target()
        entrypoint_spec = f"{module_name}:{attr_name}"
        server_env_line = (
            f'    os.environ.setdefault("VERTEBRA_SERVER_BINARY", str(root_dir / {server_binary_rel!r}))\n'
            if server_binary_rel is not None
            else ""
        )
        return (
            '"""Auto-generated Vertebra standalone bootstrap."""\n\n'
            "import importlib\n"
            "import inspect\n"
            "import os\n"
            "from pathlib import Path\n"
            "import subprocess\n"
            "import sys\n\n\n"
            f"{_ZERO_ARGUMENT_PREDICATE}\n\n"
            "def _launch_server_for_app(app_dir: Path, entrypoint_spec: str) -> int:\n"
            '    server_bin = os.environ.get("VERTEBRA_SERVER_BINARY", "")\n'
            "    if not server_bin:\n"
            "        try:\n"
            "            from vertebra.supervisor import find_server_binary\n\n"
            "            server_bin = find_server_binary()\n"
            "        except (ImportError, SystemExit):\n"
            '            server_bin = ""\n'
            "    if not server_bin or not Path(server_bin).is_file():\n"
            '        sys.stderr.write("vertebra-server binary not found; bundle with --server-binary or set VERTEBRA_SERVER_BINARY\\n")\n'
            "        return 1\n"
            f"{_EMBEDDED_SERVER_ENV}"
            '    srv_env.setdefault("VERTEBRA_APP", entrypoint_spec)\n'
            '    srv_env.setdefault("VERTEBRA_APP_ROOT", str(app_dir))\n'
            '    existing_py_path = srv_env.get("PYTHONPATH", "")\n'
            "    srv_env['PYTHONPATH'] = (\n"
            '        f"{app_dir}{os.pathsep}{existing_py_path}" if existing_py_path else str(app_dir)\n'
            "    )\n"
            "    return subprocess.run([server_bin, *sys.argv[1:]], env=srv_env, check=False).returncode\n\n\n"
            "def main() -> int:\n"
            "    root_dir = Path(__file__).resolve().parent\n"
            '    app_dir = root_dir / "app"\n'
            '    os.environ.setdefault("VERTEBRA_APP_ROOT", str(app_dir))\n'
            f"{server_env_line}"
            "    sys.path.insert(0, str(app_dir))\n"
            f"    module = importlib.import_module({module_name!r})\n"
            f"    target = getattr(module, {attr_name!r})\n"
            "    if _accepts_zero_positional_args(target):\n"
            "        ret = target()\n"
            "        return ret if isinstance(ret, int) else 0\n"
            "    runner = None if inspect.isclass(target) else getattr(target, 'run', None)\n"
            "    if _accepts_zero_positional_args(runner):\n"
            "        ret = runner()\n"
            "        return ret if isinstance(ret, int) else 0\n"
            f"    return _launch_server_for_app(app_dir, {entrypoint_spec!r})\n\n\n"
            'if __name__ == "__main__":\n'
            "    sys.exit(main())\n"
        )


def _freethreaded_abi_tag(python_version: str) -> str:
    major, _, minor = python_version.rstrip("t").partition(".")
    return f"cp{major}{minor}t"


def _format_freethreaded_sdist_warning(packages: tuple[str, ...], target: BuildTarget) -> str:
    pkg_list = ", ".join(packages)
    return (
        f"Free-threaded Python {target.python_version} ({target.rust_triple}) has no compatible pre-built wheels "
        f"for: {pkg_list}. Installing on free-threaded Python {target.python_version} may require a C compiler to "
        "build from source, and extensions without Py_MOD_GIL_NOT_USED will re-enable the GIL."
    )


def _wheel_filename(wheel: object) -> str | None:
    if isinstance(wheel, str):
        name = PurePosixPath(unquote(urlsplit(wheel).path)).name
        return name if name.endswith(".whl") else None
    if not isinstance(wheel, dict):
        return None
    for key in ("filename", "name"):
        value = wheel.get(key)
        if isinstance(value, str) and value.endswith(".whl"):
            return PurePosixPath(value).name
    for key in ("url", "path"):
        value = wheel.get(key)
        if isinstance(value, str):
            name = PurePosixPath(unquote(urlsplit(value).path)).name
            if name.endswith(".whl"):
                return name
    return None


def _parse_wheel_tags(filename: str) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]] | None:
    if not filename.endswith(".whl"):
        return None
    parts = filename[:-4].split("-")
    if len(parts) not in (5, 6) or any(not part for part in parts):
        return None
    py_tags = tuple(parts[-3].lower().split("."))
    abi_tags = tuple(parts[-2].lower().split("."))
    plat_tags = tuple(parts[-1].lower().split("."))
    return py_tags, abi_tags, plat_tags


def _platform_tag_matches(plat: str, target: BuildTarget) -> bool:
    if target.os_name == "linux":
        if target.libc == "musl":
            return plat.startswith("musllinux") and plat.endswith(f"_{target.arch}")
        return (plat.startswith("manylinux") and plat.endswith(f"_{target.arch}")) or plat == f"linux_{target.arch}"
    if target.os_name == "darwin":
        if not plat.startswith("macosx_"):
            return False
        if target.arch == "aarch64":
            return plat.endswith(("_arm64", "_universal2"))
        return plat.endswith((f"_{target.arch}", "_universal2"))
    if target.os_name == "windows":
        win_arch = "amd64" if target.arch == "x86_64" else "arm64" if target.arch == "aarch64" else target.arch
        return plat == f"win_{win_arch}"
    return False


def _target_python_tuple(python_version: str) -> tuple[int, int]:
    major, _, minor = python_version.rstrip("t").partition(".")
    return int(major), int(minor)


def _abi3t_py_tags_compatible(py_tags: tuple[str, ...], target: BuildTarget) -> bool:
    target_version = _target_python_tuple(target.python_version)
    for tag in py_tags:
        match = _CPYTHON_TAG.fullmatch(tag)
        if match is None:
            continue
        if (int(match.group(1)), int(match.group(2))) <= target_version:
            return True
    return False


def _wheel_entry_compatible(wheel: object, expected_abi: str, target: BuildTarget) -> bool:
    filename = _wheel_filename(wheel)
    if filename is None:
        return False
    parsed = _parse_wheel_tags(filename)
    if parsed is None:
        return False
    py_tags, abi_tags, plat_tags = parsed
    if "none" in abi_tags:
        return "any" in plat_tags or any(_platform_tag_matches(plat, target) for plat in plat_tags)
    abi_compatible = expected_abi in abi_tags or ("abi3t" in abi_tags and _abi3t_py_tags_compatible(py_tags, target))
    if not abi_compatible:
        return False
    return any(_platform_tag_matches(plat, target) for plat in plat_tags)


def _expected_hash(value: str, label: str) -> str:
    digest = value.lower().removeprefix("sha256:")
    if not _SHA256.fullmatch(digest):
        raise ValueError(f"{label} needs a pinned SHA-256 digest")
    return digest


def _file_hash(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _require_digest(path: Path, expected: str, label: str) -> None:
    if _file_hash(path) != _expected_hash(expected, label):
        raise ValueError(f"{label} SHA-256 digest mismatch")


def _read_requirements_lock(path: Path) -> bytes:
    requirements = path.read_bytes()
    logical_lines = re.sub(r"\\\r?\n", " ", requirements.decode("utf-8")).splitlines()
    for line in logical_lines:
        value = line.partition(" #")[0].strip()
        if not value or value.startswith("#"):
            continue
        requirement, *hashes = re.split(r"\s+--hash=sha256:", value)
        if (
            not _REQUIREMENT.fullmatch(requirement.strip())
            or not hashes
            or any(not _SHA256.fullmatch(digest.strip()) for digest in hashes)
        ):
            raise ValueError("Offline requirements must contain only pinned versions and SHA-256 hashes")
    return requirements


def _stage_python(archive: Path, digest: str, scratch: Path, runtime: Path) -> None:
    with ExitStack() as stack:
        file = stack.enter_context((scratch.parent / "input-runtime").open("w+b"))
        with archive.open("rb") as original:
            shutil.copyfileobj(original, file)
        file.seek(0)
        if hashlib.file_digest(file, "sha256").hexdigest() != _expected_hash(digest, "Python runtime archive"):
            raise ValueError("Python runtime archive SHA-256 digest mismatch")
        file.seek(0)
        mode: Literal["r|", "r:*"]
        if archive.name.endswith((".tar.zst", ".tzst")):
            zstd = ensure_module("zstandard", package="zstandard")
            payload = stack.enter_context(zstd.ZstdDecompressor().stream_reader(file))
            mode = "r|"
        else:
            payload = file
            mode = "r:*"
        scratch.mkdir()
        names: set[PurePosixPath] = set()
        try:
            with tarfile.open(fileobj=payload, mode=mode) as tar:
                for member in tar:
                    member_path = PurePosixPath(member.name)
                    if (
                        member_path.is_absolute()
                        or not member_path.parts
                        or ".." in member_path.parts
                        or "\\" in member.name
                        or member_path in names
                        or not (member.isfile() or member.isdir() or member.issym() or member.islnk())
                    ):
                        raise ValueError(f"Unsafe runtime archive member: {member.name!r}")
                    names.add(member_path)
                    tar.extract(member, path=scratch, filter="data")
        except (tarfile.TarError, OSError) as exc:
            raise ValueError(f"Unsafe runtime archive: {exc}") from exc
    python = scratch / "python"
    install = python / "install"
    source = install if (install / "bin" / "python3").is_file() else python
    if source.resolve() != source or not (source / "bin" / "python3").is_file():
        raise ValueError("Python runtime archive does not contain python/bin/python3 or python/install/bin/python3")
    for path in source.rglob("*"):
        if path.is_symlink():
            try:
                resolved = path.resolve(strict=True)
            except (OSError, RuntimeError) as exc:
                raise ValueError(f"Invalid runtime archive link: {path.relative_to(source)}") from exc
            if not resolved.is_relative_to(source) or not resolved.is_file():
                raise ValueError(f"Unsafe runtime archive link: {path.relative_to(source)}")
    shutil.copytree(source, runtime, ignore=shutil.ignore_patterns("site-packages", "__pycache__"))


def _check_native_binary(path: Path, target: BuildTarget, label: str) -> None:
    with path.open("rb") as source:
        header = source.read(20)
    if target.os_name == "darwin":
        valid = (
            header[:4] == b"\xcf\xfa\xed\xfe"
            and int.from_bytes(header[4:8], "little") == 0x0100000C
            and int.from_bytes(header[12:16], "little") == 2
        )
    else:
        valid = (
            header[:6] == b"\x7fELF\x02\x01"
            and int.from_bytes(header[16:18], "little") in (2, 3)
            and int.from_bytes(header[18:20], "little") == 62
        )
    if not valid:
        raise ValueError(f"{label} executable does not match target {target.rust_triple}")
    if target.os_name == "linux":
        phdr = _run_checked(["readelf", "-W", "-l", str(path)], f"Unable to verify {label} ELF runtime")
        if not re.search(r"Requesting program interpreter: [^\]]*/ld-linux-x86-64\.so\.2\]", phdr):
            raise ValueError(f"{label} does not use the target GNU Linux dynamic loader")


def _run_checked(command: list[str], label: str, *, env: dict[str, str] | None = None) -> str:
    try:
        result = subprocess.run(command, check=False, capture_output=True, text=True, env=env)
    except OSError as exc:
        raise ValueError(f"{label}: {exc}") from exc
    if result.returncode:
        raise ValueError(f"{label}: {result.stderr.strip() or result.stdout.strip() or result.returncode}")
    return result.stdout


def _clean_env() -> dict[str, str]:
    return {
        name: value
        for name, value in os.environ.items()
        if name != "VIRTUAL_ENV" and not name.startswith(("PYTHON", "UV_", "DYLD_", "LD_"))
    }


def _validate_python(stage: Path, target: BuildTarget) -> dict[str, Any]:
    python = stage / _RUNTIME_PYTHON
    _check_native_binary(python, target, "Python runtime")
    dependency, linked_library = _linked_python(python, target, "Python runtime")
    if not (stage / "runtime/lib" / linked_library).is_file() or not _relocatable_runtime_reference(
        python, target, dependency, linked_library
    ):
        raise ValueError("The staged Python executable does not load libpython relative to its runtime directory")
    payload = _run_checked(
        [str(python), "-I", "-S", "-B", "-c", _PYTHON_METADATA],
        "Unable to run the staged Python runtime",
        env=_clean_env(),
    )
    values: dict[str, Any] = decode_json(payload, type=dict[str, Any])
    runtime = (stage / "runtime").resolve()
    stdlib = values.get("stdlib")
    stdlib_path = Path(stdlib).resolve() if isinstance(stdlib, str) else None
    version = ".".join(values["version"].split(".")[:2]) + ("t" if values["free_threaded"] else "")
    arch = {"arm64": "aarch64", "aarch64": "aarch64", "x86_64": "x86_64", "AMD64": "x86_64"}.get(values["machine"])
    if (
        values["implementation"] != "cpython"
        or values["platform"] != target.os_name
        or arch != target.arch
        or version != target.python_version
        or Path(values["base_prefix"]).resolve() != stage / "runtime"
        or stdlib_path is None
        or not stdlib_path.is_dir()
        or not stdlib_path.is_relative_to(runtime)
    ):
        raise ValueError(f"Staged Python ABI {version} does not match {target.python_version} on {target.rust_triple}")
    library = values["library"]
    if (
        not isinstance(library, str)
        or not _LIBPYTHON.fullmatch(library)
        or not (stage / "runtime/lib" / library).is_file()
    ):
        raise ValueError("The staged Python runtime must include its shared libpython")
    values["stdlib"] = (Path("runtime") / stdlib_path.relative_to(runtime)).as_posix()
    return values


def _linked_python(executable: Path, target: BuildTarget, label: str) -> tuple[str, str]:
    if target.os_name == "darwin":
        inspected = _run_checked(["otool", "-L", str(executable)], f"Unable to inspect the {label} executable")
        dependencies = [line.strip().split(" (", 1)[0] for line in inspected.splitlines()[1:]]
    else:
        inspected = _run_checked(["readelf", "-W", "-d", str(executable)], f"Unable to inspect the {label} executable")
        dependencies = re.findall(r"\(NEEDED\)[^\[]*\[([^\]]+)\]", inspected)
    python_deps = [(entry, Path(entry).name) for entry in dependencies if Path(entry).name.startswith("libpython")]
    if len(python_deps) != 1:
        raise ValueError(f"The {label} executable must link to exactly one shared Python ABI")
    return python_deps[0]


def _relocatable_runtime_reference(path: Path, target: BuildTarget, dependency: str, library: str) -> bool:
    if target.os_name == "darwin":
        relative_paths = ("@loader_path/../lib", "@executable_path/../lib")
        if dependency in {f"{relative}/{library}" for relative in relative_paths}:
            return True
        if dependency != f"@rpath/{library}":
            return False
        commands = _run_checked(["otool", "-l", str(path)], "Unable to inspect staged Python's loader paths")
        paths = re.findall(r"cmd LC_RPATH\n\s+cmdsize [^\n]+\n\s+path ([^\n]+) \(offset \d+\)", commands)
        return bool(paths) and all(path in relative_paths for path in paths)
    linux_relative_paths = ("$ORIGIN/../lib", "${ORIGIN}/../lib")
    if dependency in {f"{relative}/{library}" for relative in linux_relative_paths}:
        return True
    if dependency != library:
        return False
    commands = _run_checked(["readelf", "-W", "-d", str(path)], "Unable to inspect staged Python's loader paths")
    entries = re.findall(r"\((?:RUNPATH|RPATH)\)[^\[]*\[([^\]]+)\]", commands)
    return bool(entries) and all(part in linux_relative_paths for entry in entries for part in entry.split(":"))


def _validate_server(server: Path, library_dir: Path, target: BuildTarget) -> str:
    _check_native_binary(server, target, "Vertebra server")
    dependency, library = _linked_python(server, target, "Vertebra server")
    match = _LIBPYTHON.fullmatch(library)
    if match is None or match[1] != target.python_version or not (library_dir / library).is_file():
        raise ValueError(f"Vertebra server Python ABI {library!r} does not match the staged runtime")
    if target.os_name == "darwin":
        expected = f"@loader_path/../runtime/lib/{library}"
        if dependency != expected:
            _run_checked(
                ["install_name_tool", "-change", dependency, expected, str(server)],
                "Unable to relocate the Vertebra server to its bundled libpython",
            )
            _run_checked(["codesign", "--force", "--sign", "-", str(server)], "Unable to sign the relocated server")
    elif dependency != library:
        raise ValueError("The Vertebra server references an absolute libpython loader path")
    return library


def _install_wheels(stage: Path, scratch: Path, wheelhouse: Path, requirements: bytes) -> None:
    uv = shutil.which("uv")
    if uv is None:
        raise ValueError("Offline sidecar wheel installation requires uv on PATH")
    pinned = scratch / "requirements.txt"
    pinned.write_bytes(requirements)
    site = stage / "site-packages"
    site.mkdir()
    args = [
        uv,
        "pip",
        "install",
        "--offline",
        "--no-cache",
        "--no-index",
        "--no-config",
        "--no-python-downloads",
        "--require-hashes",
        "--only-binary",
        ":all:",
        "--python",
        str(stage / _RUNTIME_PYTHON),
        "--target",
        str(site),
        "--find-links",
        str(wheelhouse),
        "--requirements",
        str(pinned),
    ]
    _run_checked(args, "Unable to install pinned offline wheels", env=_clean_env())


def _is_vertebra_repo_root(project_root: Path) -> bool:
    """Return True when ``project_root`` is Vertebra's own framework source repository."""
    return (project_root / "src" / "rs" / "vertebra-core").exists() and (
        project_root / "src" / "py" / "vertebra"
    ).exists()


def _stage_app_tree(
    project_dir: Path,
    dest_app_dir: Path,
    *,
    include_agent_skills: bool,
    excluded: set[Path] | None = None,
    strict_no_symlinks: bool = False,
) -> bool:
    """Copy project sources and optional ``.agents/skills`` into ``dest_app_dir``."""
    project_root = project_dir.resolve()
    if not project_root.exists():
        msg = f"Project directory does not exist: {project_root}"
        raise FileNotFoundError(msg)
    if include_agent_skills and _is_vertebra_repo_root(project_root):
        msg = "Refusing to bundle Vertebra repository's own .agents/skills into an application distribution."
        raise ValueError(msg)
    dest_app_dir.mkdir(parents=True, exist_ok=True)
    ignored = excluded or set()
    patterns = shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo", ".pytest_cache", "node_modules", "target")

    def ignore_tree(path: str, names: list[str]) -> set[str]:
        return set(patterns(path, names)) | {name for name in names if Path(path) / name in ignored}

    for child in sorted(project_root.iterdir()):
        if child.name in _EXCLUDED_DIRS or child.name.startswith(".") or child in ignored:
            continue
        if strict_no_symlinks and child.is_symlink():
            raise ValueError(f"Sidecar application source contains a symbolic link: {child.name}")
        dest = dest_app_dir / child.name
        if child.is_dir():
            shutil.copytree(child, dest, symlinks=strict_no_symlinks, ignore=ignore_tree)
        elif child.suffix in {".py", ".toml", ".json", ".lock"}:
            shutil.copy2(child, dest)

    agent_skills_staged = False
    if include_agent_skills:
        skills_src = project_root / ".agents" / "skills"
        if skills_src.is_dir():
            if strict_no_symlinks and (skills_src.is_symlink() or not skills_src.resolve().is_relative_to(project_root)):
                raise ValueError("Sidecar application skills must be stored inside the project")
            skills_dest = dest_app_dir / ".agents" / "skills"
            skills_dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(
                skills_src,
                skills_dest,
                symlinks=strict_no_symlinks,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".DS_Store"),
            )
            agent_skills_staged = True
    if strict_no_symlinks:
        for path in dest_app_dir.rglob("*"):
            if path.is_symlink():
                raise ValueError(
                    f"Sidecar application source contains a symbolic link: {path.relative_to(dest_app_dir)}"
                )
    return agent_skills_staged


def _relocate_server_binary(
    server_path: Path,
    python_lib_dir: Path,
    target: BuildTarget,
    *,
    expected_sha256: str | None = None,
) -> str | None:
    """Verify optional SHA-256 and relocate macOS ``libpython`` linkage for a staged ``vertebra-server``."""
    if expected_sha256 is not None:
        _require_digest(server_path, expected_sha256, "Vertebra server")
    if target.os_name != "darwin" or not python_lib_dir.is_dir():
        return None
    if shutil.which("otool") is None or shutil.which("install_name_tool") is None:
        return None
    with server_path.open("rb") as stream:
        magic = stream.read(4)
    if magic not in {b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf", b"\xca\xfe\xba\xbe", b"\xbe\xba\xfe\xca"}:
        return None
    inspected = _run_checked(["otool", "-L", str(server_path)], "Unable to inspect the Vertebra server executable")
    dependencies = [line.strip().split(" (", 1)[0] for line in inspected.splitlines()[1:]]
    python_deps = [(entry, Path(entry).name) for entry in dependencies if Path(entry).name.startswith("libpython")]
    if not python_deps:
        return None
    dependency, library = python_deps[0]
    if not (python_lib_dir / library).is_file():
        return None
    expected = f"@loader_path/../python/lib/{library}"
    if dependency != expected:
        _run_checked(
            ["install_name_tool", "-change", dependency, expected, str(server_path)],
            "Unable to relocate the Vertebra server to its bundled libpython",
        )
        if shutil.which("codesign") is not None:
            _run_checked(["codesign", "--force", "--sign", "-", str(server_path)], "Unable to sign the relocated server")
    return library


def _render_onefile_bootstrap(
    entrypoint: str,
    *,
    entry_kind: EntryKind,
    target: BuildTarget,
    has_app_dir: bool = True,
    server_binary_rel: str | None = _RUNTIME_SERVER,
) -> str:
    """Render the ``__main__.py`` bootstrap for a vacpack-staged Vertebra bundle."""
    module_name, _, attr_name = entrypoint.partition(":")
    attribute = attr_name or "app"
    server_rel = server_binary_rel or ("bin/vertebra-server.exe" if target.os_name == "windows" else _RUNTIME_SERVER)
    python_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    app_line = '    app_dir = os.path.join(root, "app")\n' if has_app_dir else "    app_dir = root\n"
    footer = '\n\nif __name__ == "__main__":\n    sys.exit(main())\n'
    if entry_kind == "server":
        exec_block = (
            "    if sys.platform == 'win32':\n"
            "        import subprocess\n"
            "        return subprocess.run([server, *sys.argv[1:]], env=env, check=False).returncode\n"
            "    os.execve(server, [server, *sys.argv[1:]], env)\n"
        )
        return (
            '"""Auto-generated Vertebra onefile server bootstrap."""\n\n'
            "import os\n"
            "import sys\n\n\n"
            "def main() -> int:\n"
            "    root = os.path.dirname(os.path.abspath(__file__))\n"
            f"{app_line}"
            f"    server = os.path.join(root, {server_rel!r})\n"
            "    if not os.path.isfile(server):\n"
            '        sys.stderr.write("vertebra-server binary not found\\n")\n'
            "        return 1\n"
            '    python_root = os.path.join(root, "python")\n'
            "    env = os.environ.copy()\n"
            '    env["PYTHONHOME"] = python_root\n'
            '    env["PYTHONNOUSERSITE"] = "1"\n'
            f'    env["VERTEBRA_PYTHON_BIN"] = os.path.join(root, {python_rel!r})\n'
            '    if sys.platform == "darwin":\n'
            '        env["DYLD_LIBRARY_PATH"] = os.path.join(python_root, "lib")\n'
            '    elif sys.platform != "win32":\n'
            '        env["LD_LIBRARY_PATH"] = os.path.join(python_root, "lib")\n'
            f'    env["VERTEBRA_APP"] = {f"{module_name}:{attribute}"!r}\n'
            '    env["VERTEBRA_APP_ROOT"] = app_dir\n'
            '    env["VERTEBRA_SERVER_BINARY"] = server\n'
            '    existing_py_path = env.get("PYTHONPATH", "")\n'
            '    env["PYTHONPATH"] = f"{app_dir}{os.pathsep}{existing_py_path}" if existing_py_path else app_dir\n'
            "    os.chdir(app_dir)\n"
            f"{exec_block}"
            f"{footer}"
        )
    return (
        '"""Auto-generated Vertebra onefile command bootstrap."""\n\n'
        "import importlib\n"
        "import inspect\n"
        "import os\n"
        "import sys\n\n\n"
        f"{_ZERO_ARGUMENT_PREDICATE}\n\n"
        "def main() -> int:\n"
        "    root = os.path.dirname(os.path.abspath(__file__))\n"
        f"{app_line}"
        f"    server = os.path.join(root, {server_rel!r})\n"
        '    os.environ["VERTEBRA_APP_ROOT"] = app_dir\n'
        "    if os.path.isfile(server):\n"
        '        os.environ["VERTEBRA_SERVER_BINARY"] = server\n'
        "    os.chdir(app_dir)\n"
        "    if app_dir not in sys.path:\n"
        "        sys.path.insert(0, app_dir)\n"
        f"    target = getattr(importlib.import_module({module_name!r}), {attribute!r})\n"
        "    if _accepts_zero_positional_args(target):\n"
        "        ret = target()\n"
        "        return ret if isinstance(ret, int) else 0\n"
        "    runner = None if inspect.isclass(target) else getattr(target, 'run', None)\n"
        "    if _accepts_zero_positional_args(runner):\n"
        "        ret = runner()\n"
        "        return ret if isinstance(ret, int) else 0\n"
        '    sys.stderr.write("Entrypoint is not a zero-argument command\\n")\n'
        "    return 1\n"
        f"{footer}"
    )


def _probe_entry_kind(
    stage: Path,
    module: str,
    attribute: str,
    *,
    python_exe: Path | None = None,
    site_packages: Path | None = None,
) -> EntryKind:
    """Import the staged entry once with the staged interpreter and classify it.

    The probe runs in ``app/`` of the stage with a clean environment and no arguments, so import side
    effects happen once on the build host.

    Args:
        stage: Stage root with the application and site-packages installed.
        module: Entry module name.
        attribute: Entry attribute name.
        python_exe: Optional explicit staged Python executable path.
        site_packages: Optional explicit staged site-packages directory.

    Returns:
        ``command`` when the entry or its ``run`` is a zero-argument callable, else ``server``.

    Raises:
        ValueError: When the entry cannot be imported or classified.
    """
    spec = f"{module}:{attribute}"
    hint = "Pass --entry-kind server or --entry-kind command."
    exe = python_exe or (stage / _RUNTIME_PYTHON)
    env = _clean_env()
    if site_packages is not None:
        env["VERTEBRA_PROBE_SITE_PACKAGES"] = str(site_packages)
    work_dir = stage / "app" if (stage / "app").is_dir() else stage
    try:
        result = subprocess.run(
            [str(exe), "-I", "-S", "-B", "-c", _ENTRY_PROBE, module, attribute],
            cwd=work_dir,
            env=env,
            check=False,
            capture_output=True,
            text=True,
        )
    except OSError as exc:
        raise ValueError(f"Unable to classify the sidecar entrypoint {spec}: {exc}. {hint}") from exc
    lines = result.stdout.strip().splitlines()
    kind = lines[-1] if lines else ""
    if result.returncode or kind not in {"server", "command"}:
        details = result.stderr.strip().splitlines()
        tail = details[-1] if details else f"exit status {result.returncode}"
        raise ValueError(f"Unable to classify the sidecar entrypoint {spec}: {tail}. {hint}")
    return "server" if kind == "server" else "command"


def _compile_bytecode(stage: Path, stdlib: Path) -> int:
    """Compile unchecked-hash bytecode for the staged application, site-packages, and standard library.

    Bytecode goes to `__pycache__` beside each source and is loaded without reading or hashing the
    source, which is safe because the launcher verifies source and bytecode as one tree. Stored source
    paths are relative to `app/`, the sidecar's working directory. An application file that fails to
    compile fails the build; a site-packages or standard-library file that fails is left without bytecode.

    Args:
        stage: Sidecar stage root.
        stdlib: Staged standard-library directory inside `stage`.

    Returns:
        The number of bytecode files under `app/`.

    Raises:
        ValueError: When the application does not compile or the staged interpreter cannot run.
    """
    python = str(stage / _RUNTIME_PYTHON)
    base = [python, "-I", "-S", "-B", "-m", "compileall", "-q", "-j", "0", "--invalidation-mode", "unchecked-hash"]
    env = _clean_env()
    app = stage / "app"
    _run_checked(
        [*base, "-s", str(app), str(app)],
        "Unable to compile the application with the staged Python ABI",
        env=env,
    )
    dependencies = (
        [*base, "-qq", "-s", str(stage), "-p", "..", str(stage / "site-packages")],
        [*base, "-qq", "-s", str(stage), "-p", "..", "-x", re.escape(str(stdlib)) + "/test/", str(stdlib)],
    )
    for command in dependencies:
        try:
            subprocess.run(command, check=False, capture_output=True, env=env)
        except OSError as exc:
            raise ValueError(f"Unable to compile dependencies with the staged Python ABI: {exc}") from exc
    return sum(1 for _ in app.rglob("*.pyc"))


def _publish_directory(stage: Path, output: Path, previous: Path) -> None:
    if output.is_symlink():
        raise ValueError("The sidecar staging output cannot be a symbolic link")
    if output.exists():
        if any(output.iterdir()):
            _validate_staged_output(output)
        output.rename(previous)
    try:
        stage.rename(output)
    except OSError:
        if previous.exists() and not output.exists():
            previous.rename(output)
        raise


def _staged_paths(directory: Path) -> list[str]:
    entries = []
    for path in sorted(directory.rglob("*")):
        relative = path.relative_to(directory).as_posix()
        if path.is_symlink():
            raise ValueError("The sidecar stage contains a symbolic link")
        if relative in _STAGE_MANIFESTS:
            continue
        if path.is_dir():
            entries.append(relative + "/")
        elif path.is_file():
            entries.append(relative)
        else:
            raise ValueError("The sidecar stage contains an unsupported filesystem entry")
    return entries


def _validate_staged_output(directory: Path) -> None:
    error = "Destination does not match a generated Tauri sidecar output. Choose a dedicated staging directory."
    first, second = (directory / filename for filename in _STAGE_MANIFESTS)
    if any(not path.is_file() or path.is_symlink() for path in (first, second)):
        raise ValueError(error)
    try:
        data = first.read_bytes()
        second_data = second.read_bytes()
        manifest = decode_json(data, type=dict[str, Any])
        staged_paths = _staged_paths(directory)
        server_hash = _file_hash(directory / _RUNTIME_SERVER)
    except (OSError, ValueError):
        raise ValueError(error) from None
    runtime = manifest.get("runtime")
    if (
        data != second_data
        or not isinstance(runtime, dict)
        or runtime.get("python") != _RUNTIME_PYTHON
        or manifest.get("server_binary") != _RUNTIME_SERVER
        or manifest.get("entry_kind") not in {"server", "command"}
        or not (directory / "__main__.py").is_file()
        or not (directory / _RUNTIME_PYTHON).is_file()
        or not (directory / "site-packages").is_dir()
        or manifest.get("staged_paths") != staged_paths
        or runtime.get("server_sha256") != server_hash
    ):
        raise ValueError(error)
