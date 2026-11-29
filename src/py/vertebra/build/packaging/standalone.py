"""Standalone relocatable directory builder for Vertebra applications."""

import hashlib
import os
import py_compile
import re
import shutil
import subprocess
import tarfile
from contextlib import ExitStack
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Any, Literal

from vertebra.build.packaging.targets import BuildTarget
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, format_json

__all__ = ("StandaloneBuilder",)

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
_RUNTIME_PYTHON = "runtime/bin/python3"
_RUNTIME_SERVER = "bin/vertebra-server"
_STAGE_MANIFESTS = ("manifest.json", "build-manifest.json")
_PYTHON_METADATA = """
import json, platform, sys, sysconfig
print(json.dumps({
    "base_prefix": sys.base_prefix, "machine": platform.machine(), "platform": sys.platform,
    "version": platform.python_version(), "implementation": sys.implementation.name,
    "free_threaded": bool(sysconfig.get_config_var("Py_GIL_DISABLED")),
    "library": sysconfig.get_config_var("LDLIBRARY"),
}))
"""
_EMBEDDED_SERVER_ENV = (
    "    srv_env = os.environ.copy()\n"
    "    try:\n"
    "        from vertebra.supervisor._supervisor import EmbeddedPythonRuntime\n\n"
    "        EmbeddedPythonRuntime.detect().apply(srv_env)\n"
    "    except ImportError:\n"
    "        pass\n"
)
_SIDECAR_SERVER_ENV = (
    "    root = app_dir.parent\n"
    '    runtime = root / "runtime"\n'
    '    srv_env = {key: val for key, val in os.environ.items() if not key.startswith(("PYTHON", "DYLD_", "LD_"))}\n'
    '    srv_env.pop("VIRTUAL_ENV", None)\n'
    '    srv_env["PYTHONHOME"] = str(runtime)\n'
    '    srv_env["PYTHONNOUSERSITE"] = "1"\n'
    '    srv_env["PYTHONDONTWRITEBYTECODE"] = "1"\n'
    '    srv_env["PYTHONPATH"] = str(root / "site-packages")\n'
    '    srv_env["VERTEBRA_PYTHON_BIN"] = str(runtime / "bin" / "python3")\n'
    '    loader_path = "DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"\n'
    '    srv_env[loader_path] = str(runtime / "lib")\n'
)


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

    def build(self, output_dir: Path) -> Path:
        """Stage application sources, compile hash-checked .pyc files, and write manifest.json and __main__.py.

        Bytecode uses `PycInvalidationMode.CHECKED_HASH` and app-relative source paths, so `.pyc`
        files carry neither mtimes nor build-machine paths and repeated builds of the same tree
        produce identical bytes.
        Lockfiles (`*.lock`, `pylock.toml`, `pyproject.toml`) are staged as-is for whichever
        package manager the project uses.
        """
        return self._build(output_dir)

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
    ) -> Path:
        """Stage a verified native Python, offline wheels and matching server for a Tauri sidecar."""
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
        with TemporaryDirectory(prefix=f".{output.name}-", dir=output.parent) as workspace:
            scratch = Path(workspace)
            stage = scratch / "staged"
            _stage_python(archive, runtime_sha256, scratch / "unpacked", stage / "runtime")
            python_meta = _validate_python(stage, self.target)
            ignored = inputs | {output, scratch} | {path.resolve() for path in excluded_paths}
            skills_staged = self._build_app(stage, ignored=ignored)
            server = stage / _RUNTIME_SERVER
            server.parent.mkdir()
            shutil.copyfile(server_input, server)
            server.chmod(0o755)
            _require_digest(server, server_sha256, "Vertebra server")
            link = _validate_server(server, stage / "runtime" / "lib", self.target)
            _install_wheels(stage, scratch, wheels, requirements)
            compiled_count = _compile_application(stage)
            manifest = self._manifest(
                compiled_count, server_binary_rel=_RUNTIME_SERVER, agent_skills_staged=skills_staged, offline=True
            )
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
            self._write_outputs(stage, manifest, server_binary_rel=_RUNTIME_SERVER, offline=True)
            _publish_directory(stage, output, scratch / "previous")
        return output

    def _build(self, output_dir: Path) -> Path:
        self._project_root()
        dist_root = output_dir.resolve()
        if dist_root.exists():
            shutil.rmtree(dist_root)
        agent_skills_staged = self._build_app(dist_root)

        app_stage = dist_root / "app"
        compiled_count = 0
        for py_file in sorted(app_stage.rglob("*.py")):
            cfile = py_file.with_suffix(".pyc")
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
            compiled_count, server_binary_rel=staged_binary_rel, agent_skills_staged=agent_skills_staged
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
        return manifest

    def _write_outputs(
        self, dist_root: Path, manifest: dict[str, object], *, server_binary_rel: str | None, offline: bool = False
    ) -> None:
        (dist_root / "__main__.py").write_text(
            self._render_bootstrap(server_binary_rel=server_binary_rel, offline=offline), encoding="utf-8"
        )
        if offline:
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

    def _render_bootstrap(self, *, server_binary_rel: str | None = None, offline: bool = False) -> str:
        module_name, _, attr_name = self.entrypoint.partition(":")
        target_attr = attr_name or "app"
        entrypoint_spec = f"{module_name}:{target_attr}"
        server_env_line = (
            f'    os.environ.setdefault("VERTEBRA_SERVER_BINARY", str(root_dir / {server_binary_rel!r}))\n'
            if server_binary_rel is not None
            else ""
        )
        if offline and server_binary_rel is not None:
            server_env_line = f'    os.environ["VERTEBRA_SERVER_BINARY"] = str(root_dir / {server_binary_rel!r})\n'
        site_packages_line = '    sys.path.insert(0, str(root_dir / "site-packages"))\n' if offline else ""
        app_root_setup = (
            '    os.environ["VERTEBRA_APP_ROOT"] = str(app_dir)\n    os.chdir(app_dir)\n'
            if offline
            else '    os.environ.setdefault("VERTEBRA_APP_ROOT", str(app_dir))\n'
        )
        server_entry = (
            '    srv_env["VERTEBRA_APP"] = entrypoint_spec\n'
            if offline
            else '    srv_env.setdefault("VERTEBRA_APP", entrypoint_spec)\n'
        )
        return_action = (
            "    os.execve(server_bin, [server_bin, *sys.argv[1:]], srv_env)\n"
            if offline
            else "    return subprocess.run([server_bin, *sys.argv[1:]], env=srv_env, check=False).returncode\n"
        )
        runtime_env = _SIDECAR_SERVER_ENV if offline else _EMBEDDED_SERVER_ENV
        return (
            '"""Auto-generated Vertebra standalone bootstrap."""\n\n'
            "import importlib\n"
            "import inspect\n"
            "import os\n"
            "from pathlib import Path\n"
            "import subprocess\n"
            "import sys\n\n\n"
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
            "    return True\n\n\n"
            "def _launch_server_for_app(app_dir: Path, entrypoint_spec: str) -> int:\n"
            '    server_bin = os.environ.get("VERTEBRA_SERVER_BINARY", "")\n'
            "    if not server_bin:\n"
            "        try:\n"
            "            from vertebra.supervisor._supervisor import find_server_binary\n\n"
            "            server_bin = find_server_binary()\n"
            "        except (ImportError, SystemExit):\n"
            '            server_bin = ""\n'
            "    if not server_bin or not Path(server_bin).is_file():\n"
            '        sys.stderr.write("vertebra-server binary not found; bundle with --server-binary or set VERTEBRA_SERVER_BINARY\\n")\n'
            "        return 1\n"
            f"{runtime_env}"
            f"{server_entry}"
            '    srv_env.setdefault("VERTEBRA_APP_ROOT", str(app_dir))\n'
            '    existing_py_path = srv_env.get("PYTHONPATH", "")\n'
            "    srv_env['PYTHONPATH'] = (\n"
            '        f"{app_dir}{os.pathsep}{existing_py_path}" if existing_py_path else str(app_dir)\n'
            "    )\n"
            f"{return_action}\n\n"
            "def main() -> int:\n"
            "    root_dir = Path(__file__).resolve().parent\n"
            '    app_dir = root_dir / "app"\n'
            f"{app_root_setup}"
            f"{server_env_line}"
            f"{site_packages_line}"
            "    sys.path.insert(0, str(app_dir))\n"
            f"    module = importlib.import_module({module_name!r})\n"
            f"    target = getattr(module, {target_attr!r})\n"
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
            zstd = ensure_module("zstandard", package="zstandard", extra="zstandard")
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
    version = ".".join(values["version"].split(".")[:2]) + ("t" if values["free_threaded"] else "")
    arch = {"arm64": "aarch64", "aarch64": "aarch64", "x86_64": "x86_64", "AMD64": "x86_64"}.get(values["machine"])
    if (
        values["implementation"] != "cpython"
        or values["platform"] != target.os_name
        or arch != target.arch
        or version != target.python_version
        or Path(values["base_prefix"]).resolve() != stage / "runtime"
    ):
        raise ValueError(f"Staged Python ABI {version} does not match {target.python_version} on {target.rust_triple}")
    library = values["library"]
    if (
        not isinstance(library, str)
        or not _LIBPYTHON.fullmatch(library)
        or not (stage / "runtime/lib" / library).is_file()
    ):
        raise ValueError("The staged Python runtime must include its shared libpython")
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
    if dependency != library:
        return False
    commands = _run_checked(["readelf", "-W", "-d", str(path)], "Unable to inspect staged Python's loader paths")
    entries = re.findall(r"\((?:RUNPATH|RPATH)\)[^\[]*\[([^\]]+)\]", commands)
    return bool(entries) and all(
        part in ("$ORIGIN/../lib", "${ORIGIN}/../lib") for entry in entries for part in entry.split(":")
    )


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


def _compile_application(stage: Path) -> int:
    app = stage / "app"
    args = [
        str(stage / _RUNTIME_PYTHON),
        "-I",
        "-S",
        "-B",
        "-m",
        "compileall",
        "-q",
        "-b",
        "--invalidation-mode",
        "checked-hash",
        "-s",
        str(app),
        str(app),
    ]
    _run_checked(args, "Unable to compile the application with the staged Python ABI", env=_clean_env())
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
    try:
        if any(not path.is_file() or path.is_symlink() for path in (first, second)):
            raise ValueError(error)
        data = first.read_bytes()
        manifest = decode_json(data, type=dict[str, Any])
        runtime = manifest.get("runtime")
        if (
            data != second.read_bytes()
            or not isinstance(runtime, dict)
            or runtime.get("python") != _RUNTIME_PYTHON
            or manifest.get("server_binary") != _RUNTIME_SERVER
            or not (directory / "__main__.py").is_file()
            or not (directory / _RUNTIME_PYTHON).is_file()
            or not (directory / "site-packages").is_dir()
            or manifest.get("staged_paths") != _staged_paths(directory)
            or runtime.get("server_sha256") != _file_hash(directory / _RUNTIME_SERVER)
        ):
            raise ValueError(error)
    except (OSError, ValueError):
        raise ValueError(error) from None
