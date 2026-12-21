"""Standalone relocatable directory builder for Vertebra applications."""

import hashlib
import os
import py_compile
import re
import shutil
import subprocess
import sys
import tomllib
import warnings
from pathlib import Path, PurePosixPath
from typing import Literal
from urllib.parse import unquote, urlsplit

from vertebra.build.packaging.targets import BuildTarget
from vertebra.utils.serializers import format_json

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
        "src-tauri",
    }
)
_SHA256 = re.compile(r"[a-f0-9]{64}")
_CPYTHON_TAG = re.compile(r"cp(\d)(\d+)t?")
_RUNTIME_SERVER = "bin/vertebra-server"
_STAGE_MANIFESTS = ("manifest.json", "build-manifest.json")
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

        Bytecode goes to ``__pycache__/<name>.<tag>.pyc`` for the building interpreter's cache tag, where
        the import system finds it. It uses ``PycInvalidationMode.CHECKED_HASH`` and app-relative source
        paths, so ``.pyc`` files carry neither mtimes nor build-machine paths and repeated builds of the
        same tree produce identical bytes.
        Lockfiles (``*.lock``, ``pylock.toml``, ``pyproject.toml``) are staged as-is for whichever
        package manager the project uses.
        """
        return self._build(
            output_dir,
            emit_warnings=emit_warnings,
            freethreaded_sdist_packages=freethreaded_sdist_packages,
        )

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
        agent_skills_staged = _stage_app_tree(
            self.project_dir,
            dist_root / "app",
            include_agent_skills=self.include_agent_skills,
        )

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
        if self.include_agent_skills and _is_vertebra_repo_root(project_root):
            msg = "Refusing to bundle Vertebra repository's own .agents/skills into an application distribution."
            raise ValueError(msg)
        return project_root

    def _manifest(
        self,
        compiled_count: int,
        *,
        server_binary_rel: str | None,
        agent_skills_staged: bool = False,
        freethreaded_sdist_warnings: tuple[str, ...] = (),
    ) -> dict[str, object]:
        platform_meta = {
            "os": self.target.os_name,
            "arch": self.target.arch,
            "libc": self.target.libc,
            "python_version": self.target.python_version,
            "rust_triple": self.target.rust_triple,
            "pbs_url": self.target.pbs_url,
        }
        manifest: dict[str, object] = {
            "entrypoint": self.entrypoint,
            "profile": self.profile,
            "target": platform_meta,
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
    ) -> None:
        bootstrap = self._render_bootstrap(server_binary_rel=server_binary_rel)
        (dist_root / "__main__.py").write_text(bootstrap, encoding="utf-8")
        formatted = format_json(manifest, indent=2)
        for filename in _STAGE_MANIFESTS:
            (dist_root / filename).write_text(formatted + "\n", encoding="utf-8")

    def _entry_target(self) -> tuple[str, str]:
        module_name, _, attr_name = self.entrypoint.partition(":")
        return module_name, attr_name or "app"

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
    ignored = {path.resolve() for path in (excluded or set())}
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
            if strict_no_symlinks and (
                skills_src.is_symlink() or not skills_src.resolve().is_relative_to(project_root)
            ):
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
            _run_checked(
                ["codesign", "--force", "--sign", "-", str(server_path)], "Unable to sign the relocated server"
            )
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
            '    py_lib = os.path.join(python_root, "lib")\n'
            '    has_stdlib = os.path.isfile(os.path.join(python_root, "Lib", "encodings", "__init__.py")) or (\n'
            "        os.path.isdir(py_lib)\n"
            "        and any(\n"
            '            os.path.isfile(os.path.join(py_lib, name, "encodings", "__init__.py"))\n'
            "            for name in os.listdir(py_lib)\n"
            '            if name.startswith("python")\n'
            "        )\n"
            "    )\n"
            "    if has_stdlib:\n"
            '        env["PYTHONHOME"] = python_root\n'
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
    """Import the staged entry once with the staged interpreter and classify it."""
    spec = f"{module}:{attribute}"
    hint = "Pass --entry-kind server or --entry-kind command."
    exe = python_exe or (stage / "python" / "bin" / "python3")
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
