"""Vacpack plugin integrating Vertebra application staging, server relocation, and bootstrap generation."""

import dataclasses
import hashlib
import os
import re
import shutil
import subprocess
import warnings
from pathlib import Path
from typing import Any, Literal

from vertebra.build.packaging.standalone import (
    _ZERO_ARGUMENT_PREDICATE,
    EntryKind,
    _is_vertebra_repo_root,
    _stage_app_tree,
)
from vertebra.build.packaging.targets import SUPPORTED_PYTHON_VERSIONS, BuildTarget
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import format_json

__all__ = ("PackagingPlugin",)

_STAGE_MANIFESTS: tuple[str, str] = ("manifest.json", "build-manifest.json")
_SHA256 = re.compile(r"[a-f0-9]{64}")
_ELF_MAGIC: bytes = b"\x7fELF"
_PE_MAGIC: bytes = b"MZ"
_MACHO_MAGICS: frozenset[bytes] = frozenset(
    {b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf", b"\xca\xfe\xba\xbe", b"\xbe\xba\xfe\xca"}
)
_ELF_NEEDED_LIBPYTHON = re.compile(r"\(NEEDED\)\s+Shared library:\s+\[(libpython[^\]]+\.so[^\]]*)\]")
_RUNTIME_SERVER = "bin/vertebra-server"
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


class PackagingPlugin:
    """Drop-in ``vacpack.plugins`` plugin for Vertebra applications and Tauri sidecars.

    Structurally implements ``vacpack.VacpackPlugin`` without importing ``vacpack`` at module
    import time. Supports zero-argument entry-point instantiation as well as explicit overrides
    when invoked programmatically from :class:`~vertebra.build.packaging.OnefileBuilder`.
    """

    __slots__ = (
        "entry_kind",
        "entrypoint",
        "include_agent_skills",
        "profile",
        "project_dir",
        "server_binary",
        "server_sha256",
        "stage_target_python",
    )

    name: str = "vertebra"

    def __init__(
        self,
        *,
        project_dir: Path | None = None,
        entrypoint: str | None = None,
        entry_kind: Literal["auto", "server", "command"] = "auto",
        server_binary: Path | None = None,
        server_sha256: str | None = None,
        include_agent_skills: bool = False,
        profile: str = "release",
        stage_target_python: bool = False,
    ) -> None:
        self.project_dir = project_dir
        self.entrypoint = entrypoint
        self.entry_kind: Literal["auto", "server", "command"] = entry_kind
        self.server_binary = server_binary
        self.server_sha256 = server_sha256
        self.include_agent_skills = include_agent_skills
        self.profile = profile
        self.stage_target_python = stage_target_python

    def configure(self, config: Any) -> Any:
        """Validate packaging safety guards before staging."""
        project = self.project_dir or getattr(config, "project", None)
        if self.include_agent_skills and project is not None and _is_vertebra_repo_root(Path(project).resolve()):
            msg = "Refusing to bundle Vertebra repository's own .agents/skills into an application distribution."
            raise ValueError(msg)
        return config

    def before_stage(self, ctx: Any) -> None:
        """Resolve a per-architecture Python pin when staging a dependency-free universal build."""
        if not self.stage_target_python:
            return
        python_cfg = getattr(ctx.config, "python", None)
        if python_cfg is None or python_cfg.path is not None or python_cfg.url is not None:
            return
        vacpack_mod = ensure_module("vacpack", package="vertebra-server[pack]", extra="pack")
        pin = vacpack_mod.resolve_pbs_pin(ctx.target, str(python_cfg.version))
        ctx.config = ctx.config.with_overrides(
            python=dataclasses.replace(python_cfg, url=pin.url, sha256=pin.sha256),
        )

    def after_stage(self, ctx: Any) -> None:
        """Stage app sources, skills, and ``vertebra-server`` binary, wire env, and render bootstrap."""
        python_version = str(ctx.config.python.version)
        if (
            self.project_dir is None
            and self.entrypoint is None
            and self.server_binary is None
            and python_version not in SUPPORTED_PYTHON_VERSIONS
        ):
            return
        staging_dir = Path(ctx.staging_dir)
        target = BuildTarget.resolve(ctx.target.target_triple, python_version=python_version)
        project = self.project_dir or getattr(ctx.config, "project", None)
        has_bundle_dir = getattr(ctx.config, "bundle_dir", None) is not None

        agent_skills_staged = False
        if project is not None and not has_bundle_dir:
            project_root = Path(project).resolve()
            if getattr(ctx.config, "project", None) is None:
                excluded = self._collect_excluded_paths(ctx, staging_dir)
                agent_skills_staged = _stage_app_tree(
                    project_root,
                    staging_dir / "app",
                    include_agent_skills=self.include_agent_skills,
                    excluded=excluded,
                )
            elif self.include_agent_skills:
                if _is_vertebra_repo_root(project_root):
                    msg = (
                        "Refusing to bundle Vertebra repository's own .agents/skills into an application distribution."
                    )
                    raise ValueError(msg)
                skills_src = project_root / ".agents" / "skills"
                if skills_src.is_dir():
                    skills_dest = staging_dir / "app" / ".agents" / "skills"
                    skills_dest.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copytree(
                        skills_src,
                        skills_dest,
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".DS_Store"),
                    )
                    agent_skills_staged = True

        server_name = "vertebra-server.exe" if target.os_name == "windows" else "vertebra-server"
        server_rel = self._stage_server_binary(ctx, staging_dir, target, server_name)
        has_app_dir = (staging_dir / "app").is_dir()

        if server_rel is not None and "bin" not in ctx.path_prepend:
            ctx.path_prepend.append("bin")
        ctx.extra_env.setdefault("VERTEBRA_APP_ROOT", "${BUNDLE_ROOT}/app" if has_app_dir else "${BUNDLE_ROOT}")
        ctx.extra_env.setdefault("VERTEBRA_PYTHON_BIN", f"${{BUNDLE_ROOT}}/{ctx.target.python_relpath}")
        if self.entrypoint:
            ctx.extra_env.setdefault("VERTEBRA_APP", self.entrypoint)
        if server_rel is not None:
            ctx.extra_env.setdefault("VERTEBRA_SERVER_BINARY", f"${{BUNDLE_ROOT}}/{server_rel}")

        if self.entrypoint and not has_bundle_dir and not (staging_dir / "__main__.py").is_file():
            resolved_kind = self._resolve_entry_kind(ctx, staging_dir, target)
            bootstrap = _render_onefile_bootstrap(
                self.entrypoint,
                entry_kind=resolved_kind,
                target=target,
                has_app_dir=has_app_dir,
                server_binary_rel=server_rel,
            )
            (staging_dir / "__main__.py").write_text(bootstrap, encoding="utf-8")
            manifest: dict[str, object] = {
                "entrypoint": self.entrypoint,
                "entry_kind": resolved_kind,
                "profile": self.profile,
                "target": {
                    "os": target.os_name,
                    "arch": target.arch,
                    "libc": target.libc,
                    "python_version": target.python_version,
                    "rust_triple": target.rust_triple,
                },
            }
            if server_rel is not None:
                manifest["server_binary"] = server_rel
            if agent_skills_staged:
                manifest["agent_skills_staged"] = True
            formatted = format_json(manifest, indent=2) + "\n"
            for filename in _STAGE_MANIFESTS:
                (staging_dir / filename).write_text(formatted, encoding="utf-8")

    def after_pack(self, ctx: Any, result: Any) -> None:
        """Run post-pack hook."""
        _ = (ctx, result)

    def _collect_excluded_paths(self, ctx: Any, staging_dir: Path) -> set[Path]:
        excluded: set[Path] = {staging_dir.resolve()}
        config = getattr(ctx, "config", None)
        if config is not None:
            for attr in ("output", "archive", "directory", "requirements", "lockfile", "cache_dir"):
                value = getattr(config, attr, None)
                if value is not None:
                    excluded.add(Path(value).resolve())
            python_cfg = getattr(config, "python", None)
            if python_cfg is not None:
                for attr in ("path", "cache_dir"):
                    value = getattr(python_cfg, attr, None)
                    if value is not None:
                        excluded.add(Path(value).resolve())
            for wheel_dir in getattr(config, "wheels_dir", ()) or ():
                excluded.add(Path(wheel_dir).resolve())
            for runtime in getattr(config, "runtimes", ()) or ():
                runtime_path = getattr(runtime, "path", None)
                if runtime_path is not None:
                    excluded.add(Path(runtime_path).resolve())
        if self.server_binary is not None:
            excluded.add(self.server_binary.resolve())
        return excluded

    def _stage_server_binary(
        self,
        ctx: Any,
        staging_dir: Path,
        target: BuildTarget,
        server_name: str,
    ) -> str | None:
        candidate = self.server_binary
        if candidate is not None:
            candidate = candidate.resolve()
            if not candidate.is_file():
                msg = f"Server binary does not exist: {candidate}"
                raise FileNotFoundError(msg)
        else:
            scripts_dir = "Scripts" if target.os_name == "windows" else "bin"
            discovered = [
                staging_dir / "python" / scripts_dir / server_name,
                *(
                    [Path(ctx.site_packages) / "bin" / server_name]
                    if getattr(ctx, "site_packages", None) is not None
                    else []
                ),
            ]
            candidate = next((path for path in discovered if path.is_file()), None)

        if candidate is None:
            existing = staging_dir / "bin" / server_name
            return f"bin/{server_name}" if existing.is_file() else None

        dest_dir = staging_dir / "bin"
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / server_name
        shutil.copy2(candidate, dest)
        if target.os_name != "windows":
            dest.chmod(0o755)
        _relocate_server_binary(
            dest,
            staging_dir / "python" / "lib",
            target,
            expected_sha256=self.server_sha256,
            ctx=ctx,
        )
        return f"bin/{server_name}"

    def _resolve_entry_kind(self, ctx: Any, staging_dir: Path, target: BuildTarget) -> EntryKind:
        if self.entry_kind != "auto":
            return self.entry_kind
        module_name, _, attr_name = (self.entrypoint or "app:app").partition(":")
        attribute = attr_name or "app"
        try:
            host = BuildTarget.detect_host(python_version=target.python_version)
        except (RuntimeError, ValueError):
            return "server"
        python_exe = staging_dir / ctx.target.python_relpath
        if host.rust_triple != target.rust_triple or not python_exe.is_file():
            return "server"
        return _probe_entry_kind(
            staging_dir,
            module_name,
            attribute,
            python_exe=python_exe,
            site_packages=getattr(ctx, "site_packages", None),
        )


def _relocate_server_binary(
    server_path: Path,
    python_lib_dir: Path,
    target: BuildTarget,
    *,
    expected_sha256: str | None = None,
    ctx: Any = None,
) -> str | None:
    """Verify optional SHA-256 and validate or relocate bundled ``libpython`` linkage for ``vertebra-server``."""
    if expected_sha256 is not None:
        _require_digest(server_path, expected_sha256, "Vertebra server")
    if not python_lib_dir.parent.is_dir():
        return None
    if target.os_name == "linux":
        return _verify_linux_server_libpython(server_path, python_lib_dir)
    if target.os_name == "windows":
        return _verify_windows_server_libpython(server_path, python_lib_dir.parent, target)
    if target.os_name != "darwin":
        return None
    with server_path.open("rb") as stream:
        magic = stream.read(4)
    if magic not in _MACHO_MAGICS:
        return None
    if shutil.which("otool") is None or shutil.which("install_name_tool") is None:
        _emit_warning(
            ctx,
            "Skipping macOS libpython relocation for vertebra-server because otool/install_name_tool are "
            "unavailable on this host; pre-LC_RPATH binaries need relocation on macOS before Hardened Runtime signing.",
        )
        return None
    inspected = _run_checked(["otool", "-L", str(server_path)], "Unable to inspect the Vertebra server executable")
    dependencies = [line.strip().split(" (", 1)[0] for line in inspected.splitlines()[1:]]
    python_deps = [(entry, Path(entry).name) for entry in dependencies if Path(entry).name.startswith("libpython")]
    if not python_deps:
        return None
    dependency, library = python_deps[0]
    if not (python_lib_dir / library).is_file():
        msg = (
            f"Bundled vertebra-server links {library}, which is missing from {python_lib_dir}; "
            "retain libpython when using python_size='minimal'"
        )
        raise ValueError(msg)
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


def _verify_linux_server_libpython(server_path: Path, python_lib_dir: Path) -> str | None:
    """Verify a bundled ELF ``vertebra-server`` has any linked ``libpython`` present in ``python_lib_dir``."""
    with server_path.open("rb") as stream:
        magic = stream.read(4)
    if magic != _ELF_MAGIC or shutil.which("readelf") is None:
        return None
    inspected = _run_checked(["readelf", "-d", str(server_path)], "Unable to inspect the Vertebra server executable")
    match = _ELF_NEEDED_LIBPYTHON.search(inspected)
    if match is None:
        return None
    library = match.group(1)
    if not (python_lib_dir / library).is_file():
        msg = (
            f"Bundled vertebra-server links {library}, which is missing from {python_lib_dir}; "
            "retain libpython when using python_size='minimal'"
        )
        raise ValueError(msg)
    return library


def _verify_windows_server_libpython(server_path: Path, python_root: Path, target: BuildTarget) -> str | None:
    """Verify a bundled PE ``vertebra-server.exe`` has its target ``python3XX[t].dll`` in ``python_root``."""
    with server_path.open("rb") as stream:
        magic = stream.read(2)
    if magic != _PE_MAGIC:
        return None
    version_digits = target.python_version.removesuffix("t").replace(".", "")
    dll_name = f"python{version_digits}t.dll" if target.is_freethreaded else f"python{version_digits}.dll"
    if not (python_root / dll_name).is_file():
        msg = (
            f"Bundled vertebra-server.exe requires {dll_name}, which is missing from {python_root}; "
            f"retain {dll_name} when using python_size='minimal'"
        )
        raise ValueError(msg)
    return dll_name


def _emit_warning(ctx: Any, message: str) -> None:
    ctx_warnings = getattr(ctx, "warnings", None)
    if isinstance(ctx_warnings, list):
        ctx_warnings.append(message)
        return
    warnings.warn(message, UserWarning, stacklevel=3)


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
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"Unable to classify the sidecar entrypoint {spec}: {exc}. {hint}") from exc
    lines = result.stdout.strip().splitlines()
    kind = lines[-1] if lines else ""
    if result.returncode or kind not in {"server", "command"}:
        details = result.stderr.strip().splitlines()
        tail = details[-1] if details else f"exit status {result.returncode}"
        raise ValueError(f"Unable to classify the sidecar entrypoint {spec}: {tail}. {hint}")
    return "server" if kind == "server" else "command"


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


def _run_checked(command: list[str], label: str) -> str:
    try:
        result = subprocess.run(command, check=False, capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.TimeoutExpired) as exc:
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
