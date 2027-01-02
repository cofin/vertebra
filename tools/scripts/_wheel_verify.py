"""Shared archive, linkage, and isolated virtualenv helpers for wheel isolation verifiers."""

import configparser
import os
import platform
import re
import shutil
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
import tomllib
import venv
import zipfile
from pathlib import Path

__all__ = (
    "NATIVE_SUFFIXES",
    "assert_zero_native_linkage",
    "build_dist",
    "crate_dir_for_package",
    "discover_companion_packages",
    "discover_extension_manifests",
    "extension_binary_prefix",
    "extension_module_name",
    "extension_stub_entry",
    "verify_core_wheel_excludes",
    "verify_extension_wheel_contents",
    "verify_isolated_wheel_pair",
    "verify_sdist_contents",
    "verify_server_wheel",
    "verify_slim_core_wheel",
    "verify_standalone_extension_wheel",
)

_RS_WORKSPACE = Path(__file__).resolve().parents[2] / "crates"

NATIVE_SUFFIXES: tuple[str, ...] = (".so", ".pyd", ".dylib")
_DIST_SPLIT_RE = re.compile(r"[<>=!~;\[\s@]")
_EXTRA_MARKER_RE = re.compile(r"\bextra\s*==")
_SERVER_ONLY_EXTENSION_PREFIXES: tuple[str, ...] = (
    "vertebra/extensions/ords/",
    "vertebra/extensions/django/",
    "vertebra/extensions/fastapi/",
    "vertebra/extensions/flask/",
    "vertebra/extensions/grpc/",
    "vertebra/extensions/litestar/",
    "vertebra/extensions/starlette/",
    "vertebra/extensions/web/",
)
_SERVER_ONLY_EXTENSION_FILES: tuple[str, ...] = (
    "vertebra/extensions/session_helpers.py",
    "vertebra/extensions/alchemy/native.py",
    "vertebra/extensions/alchemy/providers.py",
    "vertebra/extensions/alchemy/exceptions.py",
    "vertebra/extensions/sqlspec/native.py",
    "vertebra/extensions/sqlspec/store.py",
    "vertebra/extensions/sqlalchemy/store.py",
    "vertebra/extensions/broker/plugin.py",
)
_SLIM_CORE_FORBIDDEN_PREFIXES: tuple[str, ...] = (
    "vertebra/framework/",
    "vertebra/server/",
    "vertebra/cli/",
    "vertebra/supervisor/",
    "vertebra/agent/",
    "vertebra/build/",
    "vertebra/testing/",
    *_SERVER_ONLY_EXTENSION_PREFIXES,
    "vertebra/bin/",
    "vertebra/server/_js/bundle/",
)
_SLIM_CORE_FORBIDDEN_EXACT_PATHS: frozenset[str] = frozenset(
    {
        "vertebra/__main__.py",
        *_SERVER_ONLY_EXTENSION_FILES,
    }
)
_CORE_REQUIRED_EXTENSION_FILES: tuple[str, ...] = (
    "vertebra/di/__init__.py",
    "vertebra/extensions/__init__.py",
    "vertebra/extensions/storage_common.py",
    "vertebra/extensions/sqlalchemy/__init__.py",
    "vertebra/extensions/sqlalchemy/dialects/postgresql.py",
    "vertebra/extensions/sqlspec/__init__.py",
    "vertebra/extensions/alchemy/__init__.py",
    "vertebra/extensions/broker/__init__.py",
    "vertebra/extensions/wire/__init__.py",
)
_CORE_ALLOWED_ENTRY_POINT_GROUPS: frozenset[str] = frozenset({"sqlalchemy.dialects"})
_CORE_FORBIDDEN_ENTRY_POINT_GROUPS: frozenset[str] = frozenset(
    {"vertebra.agent.host_adapters", "vertebra.server.lifespan_hooks"}
)
_SERVER_REQUIRED_PREFIXES: tuple[str, ...] = (
    "vertebra/framework/",
    "vertebra/server/",
    "vertebra/cli/",
    "vertebra/supervisor/",
    "vertebra/agent/",
    "vertebra/build/",
    "vertebra/testing/",
    *_SERVER_ONLY_EXTENSION_PREFIXES,
    "vertebra/server/_js/bundle/",
)
_SERVER_REQUIRED_EXACT_PATHS: tuple[str, ...] = _SERVER_ONLY_EXTENSION_FILES
_SERVER_REQUIRED_ENTRY_POINT_GROUPS: frozenset[str] = frozenset(
    {
        "vacpack.plugins",
        "vertebra.agent.host_adapters",
        "vertebra.cli.litestar",
        "vertebra.cli.plugins",
        "vertebra.server.lifespan_hooks",
    }
)


def crate_dir_for_package(package: str) -> str:
    """Return the crate directory name under ``crates`` for a distribution slug."""
    if package == "server":
        return "vertebra-http"
    if package == "core":
        return "vertebra-py"
    return f"vertebra-{package}"


def discover_companion_packages(repo_root: Path) -> tuple[str, ...]:
    """Discover optional companion package slugs from ``crates/vertebra-*/pyproject.toml``."""
    rs_workspace = repo_root / "crates"
    slugs = sorted(
        pyproject.parent.name.removeprefix("vertebra-")
        for pyproject in rs_workspace.glob("vertebra-*/pyproject.toml")
        if pyproject.parent.name != "vertebra-http" and (pyproject.parent / "Cargo.toml").is_file()
    )
    return tuple(slugs)


def discover_extension_manifests(rs_workspace: Path = _RS_WORKSPACE) -> tuple[Path, ...]:
    """Return PyO3 extension manifests: root-configured ``vertebra-py`` plus every companion crate."""
    optional = sorted(
        pyproject.parent / "Cargo.toml"
        for pyproject in rs_workspace.glob("vertebra-*/pyproject.toml")
        if pyproject.parent.name != "vertebra-http" and (pyproject.parent / "Cargo.toml").is_file()
    )
    return (rs_workspace / "vertebra-py" / "Cargo.toml", *optional)


def extension_module_name(manifest_path: Path) -> str:
    """Return the importable Python module declared for a PyO3 crate manifest."""
    crate_dir = manifest_path.parent
    if crate_dir.name == "vertebra-py":
        return "vertebra._vertebra"
    pyproject = crate_dir / "pyproject.toml"
    if pyproject.is_file():
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        module_name = data.get("tool", {}).get("maturin", {}).get("module-name")
        if isinstance(module_name, str) and module_name:
            return module_name
    msg = f"Cannot determine [tool.maturin].module-name for {manifest_path}"
    raise ValueError(msg)


def extension_binary_prefix(module_name: str) -> str:
    """Return the archive path prefix matching a native extension module name."""
    return module_name.replace(".", "/")


def extension_stub_entry(module_name: str) -> str:
    """Return the archive path for a native extension's ``.pyi`` stub."""
    return f"{extension_binary_prefix(module_name)}.pyi"


def build_dist(repo_root: Path, package_dir: Path, out_dir: Path, *, kind: str) -> Path:
    """Build a single wheel or sdist archive without build isolation and return its path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    uv_bin = shutil.which("uv")
    if uv_bin is None:
        msg = "`uv` executable not found on PATH"
        raise RuntimeError(msg)
    flag = "--wheel" if kind == "wheel" else "--sdist"
    cmd = [
        uv_bin,
        "build",
        str(package_dir),
        flag,
        "--no-build-isolation",
        "--python",
        sys.executable,
        "--out-dir",
        str(out_dir),
    ]
    env = os.environ.copy()
    env.setdefault("PYO3_PYTHON", sys.executable)
    proc = subprocess.run(cmd, cwd=repo_root, env=env, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        msg = f"Failed to build {kind} for {package_dir}: exit code {proc.returncode}"
        raise RuntimeError(msg)

    pattern = "*.whl" if kind == "wheel" else "*.tar.gz"
    matches = sorted(out_dir.glob(pattern))
    if len(matches) != 1:
        msg = f"Expected exactly 1 built {pattern} in {out_dir}, found: {matches}"
        raise RuntimeError(msg)
    return matches[0]


def verify_slim_core_wheel(wheel_path: Path) -> None:
    """Assert slim ``vertebra-core`` ships core data extensions, omits server trees, and pins only core deps."""
    with zipfile.ZipFile(wheel_path) as zf:
        names = _wheel_file_names(zf)

    leaked = sorted(
        name
        for name in names
        if name in _SLIM_CORE_FORBIDDEN_EXACT_PATHS or name.startswith(_SLIM_CORE_FORBIDDEN_PREFIXES)
    )
    if leaked:
        msg = f"Core wheel {wheel_path.name} leaked server/framework entries: {leaked}"
        raise RuntimeError(msg)

    name_set = set(names)
    missing_core_extensions = [entry for entry in _CORE_REQUIRED_EXTENSION_FILES if entry not in name_set]
    if missing_core_extensions:
        msg = f"Core wheel {wheel_path.name} is missing required core extension files: {missing_core_extensions}"
        raise RuntimeError(msg)

    entry_point_groups = _read_entry_point_groups(wheel_path)
    if entry_point_groups is None:
        msg = f"Core wheel {wheel_path.name} is missing entry_points.txt"
        raise RuntimeError(msg)
    forbidden_groups = sorted(
        group
        for group in entry_point_groups
        if group in _CORE_FORBIDDEN_ENTRY_POINT_GROUPS or group.startswith("vertebra.cli.")
    )
    if forbidden_groups:
        msg = f"Core wheel {wheel_path.name} leaked server entry-point groups: {forbidden_groups}"
        raise RuntimeError(msg)
    unexpected_groups = sorted(entry_point_groups - _CORE_ALLOWED_ENTRY_POINT_GROUPS)
    if unexpected_groups:
        msg = f"Core wheel {wheel_path.name} has unexpected entry-point groups: {unexpected_groups}"
        raise RuntimeError(msg)
    missing_groups = sorted(_CORE_ALLOWED_ENTRY_POINT_GROUPS - entry_point_groups)
    if missing_groups:
        msg = f"Core wheel {wheel_path.name} is missing core entry-point groups: {missing_groups}"
        raise RuntimeError(msg)

    _, requires = _read_wheel_metadata(wheel_path)
    non_extra, raw_non_extra = _split_requires_dist(requires)
    if non_extra != {"msgspec"}:
        msg = f"Core wheel {wheel_path.name} must require only msgspec (found {sorted(raw_non_extra)})"
        raise RuntimeError(msg)


def verify_server_wheel(server_wheel: Path, core_wheel: Path) -> None:
    """Assert ``vertebra-server`` ships server/CLI/JS assets, pins ``vertebra-core``, and does not overlap core."""
    with zipfile.ZipFile(server_wheel) as zf:
        server_names = _wheel_file_names(zf)
    with zipfile.ZipFile(core_wheel) as zf:
        core_names = _wheel_file_names(zf)

    missing_prefixes = [
        prefix for prefix in _SERVER_REQUIRED_PREFIXES if not any(name.startswith(prefix) for name in server_names)
    ]
    if missing_prefixes:
        msg = f"Server wheel {server_wheel.name} is missing required package trees: {missing_prefixes}"
        raise RuntimeError(msg)

    server_name_set = set(server_names)
    missing_files = [path for path in _SERVER_REQUIRED_EXACT_PATHS if path not in server_name_set]
    if missing_files:
        msg = f"Server wheel {server_wheel.name} is missing required server files: {missing_files}"
        raise RuntimeError(msg)

    has_binary = any(
        name.endswith((".data/scripts/vertebra-server", ".data/scripts/vertebra-server.exe"))
        or name in {"vertebra/bin/vertebra-server", "vertebra/bin/vertebra-server.exe"}
        for name in server_names
    )
    if not has_binary:
        msg = f"Server wheel {server_wheel.name} is missing the vertebra-server binary"
        raise RuntimeError(msg)

    has_vtb = any(name.endswith((".data/scripts/vtb", ".data/scripts/vtb.exe")) for name in server_names)
    if not has_vtb:
        msg = f"Server wheel {server_wheel.name} is missing the vtb CLI launcher binary"
        raise RuntimeError(msg)

    leaked_server_native = sorted(
        name
        for name in server_names
        if name.startswith("vertebra/")
        and (
            name.endswith(NATIVE_SUFFIXES)
            or name.endswith("/_native.pyi")
            or name.startswith(("vertebra/_vertebra.", "vertebra/_testing."))
        )
    )
    if leaked_server_native:
        msg = f"Server wheel {server_wheel.name} leaked native extension artifacts: {leaked_server_native}"
        raise RuntimeError(msg)

    core_vtb = {name for name in core_names if name.startswith("vertebra/")}
    server_vtb = {name for name in server_names if name.startswith("vertebra/")}
    overlap = sorted(core_vtb & server_vtb)
    if overlap:
        msg = f"Overlapping vertebra/ entries between {core_wheel.name} and {server_wheel.name}: {overlap}"
        raise RuntimeError(msg)

    core_version, _ = _read_wheel_metadata(core_wheel)
    if not core_version:
        msg = f"Core wheel {core_wheel.name} METADATA is missing Version"
        raise RuntimeError(msg)

    _, server_requires = _read_wheel_metadata(server_wheel)
    non_extra, raw_non_extra = _split_requires_dist(server_requires)
    expected_pin = f"vertebra-core=={core_version}"
    normalized_pins = {re.sub(r"\s+", "", item.split(";", 1)[0]).lower() for item in raw_non_extra}
    if expected_pin.lower() not in normalized_pins:
        msg = f"Server wheel {server_wheel.name} must require {expected_pin!r} (found {sorted(raw_non_extra)})"
        raise RuntimeError(msg)

    missing_deps = sorted({"click"} - non_extra)
    if missing_deps:
        msg = f"Server wheel {server_wheel.name} is missing required CLI dependencies: {missing_deps}"
        raise RuntimeError(msg)
    unexpected_deps = sorted(non_extra - {"vertebra-core", "click"})
    if unexpected_deps:
        msg = f"Server wheel {server_wheel.name} carries unexpected runtime dependencies: {unexpected_deps}"
        raise RuntimeError(msg)

    entry_point_groups = _read_entry_point_groups(server_wheel)
    if entry_point_groups is None:
        msg = f"Server wheel {server_wheel.name} is missing .dist-info/entry_points.txt"
        raise RuntimeError(msg)
    if "sqlalchemy.dialects" in entry_point_groups:
        msg = f"Server wheel {server_wheel.name} leaked sqlalchemy.dialects entry points"
        raise RuntimeError(msg)
    missing_groups = sorted(_SERVER_REQUIRED_ENTRY_POINT_GROUPS - entry_point_groups)
    if missing_groups:
        msg = f"Server wheel {server_wheel.name} is missing required entry-point groups: {missing_groups}"
        raise RuntimeError(msg)


def _read_entry_point_groups(wheel_path: Path) -> set[str] | None:
    with zipfile.ZipFile(wheel_path) as zf:
        ep_entry = next((name for name in zf.namelist() if name.endswith(".dist-info/entry_points.txt")), None)
        if ep_entry is None:
            return None
        raw_text = zf.read(ep_entry).decode("utf-8")

    parser = configparser.RawConfigParser(delimiters=("=",))
    parser.read_string(raw_text)
    return set(parser.sections())


def _read_wheel_metadata(wheel_path: Path) -> tuple[str | None, tuple[str, ...]]:
    with zipfile.ZipFile(wheel_path) as zf:
        meta_entry = next((name for name in zf.namelist() if name.endswith(".dist-info/METADATA")), None)
        if meta_entry is None:
            msg = f"Wheel {wheel_path.name} is missing .dist-info/METADATA"
            raise RuntimeError(msg)
        raw_text = zf.read(meta_entry).decode("utf-8")

    version: str | None = None
    requires: list[str] = []
    for line in raw_text.splitlines():
        if not line.strip():
            break
        if line.startswith("Version:"):
            version = line.removeprefix("Version:").strip()
        elif line.startswith("Requires-Dist:"):
            requires.append(line.removeprefix("Requires-Dist:").strip())
    return version, tuple(requires)


def _split_requires_dist(requires: tuple[str, ...]) -> tuple[set[str], list[str]]:
    non_extra_dists: set[str] = set()
    raw_non_extra: list[str] = []
    for req in requires:
        if ";" in req:
            marker = req.split(";", 1)[1]
            if _EXTRA_MARKER_RE.search(marker):
                continue
        raw_non_extra.append(req)
        base = _DIST_SPLIT_RE.split(req, maxsplit=1)[0].strip()
        if base:
            non_extra_dists.add(re.sub(r"[-_.]+", "-", base).lower())
    return non_extra_dists, raw_non_extra


def verify_core_wheel_excludes(
    wheel_path: Path,
    *,
    required_entries: tuple[str, ...],
    stub_entry: str,
    binary_prefix: str,
    package_label: str | None = None,
) -> None:
    """Assert a core wheel ships required Python wrappers without optional extension artifacts."""
    with zipfile.ZipFile(wheel_path) as zf:
        names = set(zf.namelist())

    missing = [entry for entry in required_entries if entry not in names]
    if missing:
        msg = f"Core wheel {wheel_path.name} is missing {', '.join(missing)}"
        raise RuntimeError(msg)

    leaked = sorted(
        name
        for name in names
        if name == stub_entry
        or name.startswith(f"{binary_prefix}.")
        or (name.startswith("vertebra/") and name.endswith("/_native.pyi"))
        or (
            name.startswith("vertebra/")
            and name.endswith(NATIVE_SUFFIXES)
            and not name.startswith("vertebra/_vertebra.")
        )
    )
    if leaked:
        suffix = f" for {package_label}" if package_label else ""
        msg = f"Core wheel {wheel_path.name} leaked optional extension artifacts{suffix}: {leaked}"
        raise RuntimeError(msg)


def verify_extension_wheel_contents(
    wheel_path: Path,
    *,
    label: str,
    stub_entry: str,
    binary_prefix: str,
    forbidden_libs: tuple[str, ...] = (),
    link_temp_prefix: str = "vtb-link-",
) -> None:
    """Assert an optional extension wheel ships only its stub, native binary, and clean linkage."""
    with zipfile.ZipFile(wheel_path) as zf:
        vtb_entries = sorted(name for name in _wheel_file_names(zf) if name.startswith("vertebra/"))
        if stub_entry not in vtb_entries:
            msg = f"{label} wheel {wheel_path.name} is missing {stub_entry}: {vtb_entries}"
            raise RuntimeError(msg)

        binaries = [
            name for name in vtb_entries if name.startswith(f"{binary_prefix}.") and name.endswith(NATIVE_SUFFIXES)
        ]
        if len(binaries) != 1:
            msg = f"Expected exactly 1 {binary_prefix} native binary in {wheel_path.name}, found: {binaries}"
            raise RuntimeError(msg)

        unexpected = [name for name in vtb_entries if name not in {stub_entry, binaries[0]}]
        if unexpected:
            msg = f"{label} wheel {wheel_path.name} contains unexpected vertebra/ entries: {unexpected}"
            raise RuntimeError(msg)

        if forbidden_libs:
            with tempfile.TemporaryDirectory(prefix=link_temp_prefix) as tmp:
                extracted_lib = Path(zf.extract(binaries[0], path=tmp))
                assert_zero_native_linkage(extracted_lib, forbidden_libs=forbidden_libs, tech_label=label)


def verify_sdist_contents(
    sdist_path: Path,
    *,
    label: str,
    required_suffixes: tuple[str, ...],
) -> None:
    """Assert a companion sdist contains Cargo metadata, build script, Rust sources, and `.pyi` stub."""
    with tarfile.open(sdist_path, "r:gz") as tf:
        names = tf.getnames()

    missing = [suffix for suffix in required_suffixes if not any(name.endswith(suffix) for name in names)]
    if missing:
        msg = f"{label} sdist {sdist_path.name} is missing required entries {missing}: {names}"
        raise RuntimeError(msg)


def assert_zero_native_linkage(
    shared_lib: Path,
    *,
    forbidden_libs: tuple[str, ...],
    tech_label: str,
) -> None:
    """Verify a compiled native extension references zero forbidden external C libraries.

    The platform linker tool (`readelf`/`ldd` on Linux, `otool -L` on macOS) reports dynamic
    dependencies, and a raw byte scan always runs as well. Tool output alone is not authoritative:
    `otool -L` exits 0 with "is not an object file" for unparseable input, and a raw scan also
    catches `dlopen` targets that never appear in the dynamic section.

    Args:
        shared_lib: Path to the extracted native extension binary.
        forbidden_libs: Library stems (for example `libpq`) the binary must not reference.
        tech_label: Human-readable technology name used in error messages.

    Raises:
        RuntimeError: If the linker tool output or the raw bytes reference a forbidden library.
    """
    inspected_output = ""
    sys_name = platform.system()
    if sys_name == "Linux":
        readelf_bin = shutil.which("readelf")
        ldd_bin = shutil.which("ldd")
        tool_cmd = (
            [readelf_bin, "-d", str(shared_lib)] if readelf_bin else ([ldd_bin, str(shared_lib)] if ldd_bin else None)
        )
        if tool_cmd is not None:
            proc = subprocess.run(tool_cmd, capture_output=True, text=True, check=False)
            if proc.returncode == 0:
                inspected_output = proc.stdout.lower()
    elif sys_name == "Darwin":
        otool_bin = shutil.which("otool")
        if otool_bin is not None:
            proc = subprocess.run([otool_bin, "-L", str(shared_lib)], capture_output=True, text=True, check=False)
            if proc.returncode == 0:
                inspected_output = proc.stdout.lower()

    if inspected_output:
        found = [lib for lib in forbidden_libs if lib in inspected_output]
        if found:
            msg = f"{shared_lib.name} dynamically links forbidden {tech_label} C libraries {found}:\n{inspected_output}"
            raise RuntimeError(msg)

    raw_bytes = shared_lib.read_bytes().lower()
    found_raw = [lib for lib in forbidden_libs if f"{lib}.".encode("ascii") in raw_bytes]
    if found_raw:
        msg = f"{shared_lib.name} references forbidden {tech_label} C libraries: {found_raw}"
        raise RuntimeError(msg)


def verify_isolated_wheel_pair(
    *,
    temp_prefix: str,
    core_wheel: Path,
    ext_wheel: Path,
    preinstall_code: str,
    postinstall_code: str,
    extra_base_wheels: tuple[Path, ...] = (),
) -> None:
    """Create an isolated venv, verify core-only failure contracts, install extension, and run smoke checks."""
    with tempfile.TemporaryDirectory(prefix=temp_prefix) as tmp:
        root = Path(tmp).resolve()
        venv_dir = root / "isolated-venv"
        run_dir = root / "outside-checkout"
        run_dir.mkdir(parents=True, exist_ok=True)

        venv.EnvBuilder(with_pip=False, clear=True, symlinks=True).create(venv_dir)
        venv_python = _venv_python_path(venv_dir)
        venv_purelib = _query_venv_purelib(venv_python, run_dir)
        _seed_third_party_runtime_deps(venv_purelib)

        _install_wheel_no_deps(venv_python, venv_purelib, core_wheel, run_dir)
        for base_wheel in extra_base_wheels:
            _install_wheel_no_deps(venv_python, venv_purelib, base_wheel, run_dir)
        _run_isolated_python(venv_python, run_dir, preinstall_code)

        _install_wheel_no_deps(venv_python, venv_purelib, ext_wheel, run_dir)
        _run_isolated_python(venv_python, run_dir, postinstall_code)


def _venv_python_path(venv_dir: Path) -> Path:
    if platform.system() == "Windows":
        return venv_dir / "Scripts" / "python.exe"
    return venv_dir / "bin" / "python"


def _clean_isolated_env() -> dict[str, str]:
    preserved_keys = ("PATH", "HOME", "TMPDIR", "TEMP", "TMP", "SYSTEMROOT", "LANG", "LC_ALL")
    env = {key: os.environ[key] for key in preserved_keys if key in os.environ}
    env["PYTHONNOUSERSITE"] = "1"
    return env


def _query_venv_purelib(venv_python: Path, cwd: Path) -> Path:
    proc = subprocess.run(
        [str(venv_python), "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
        cwd=cwd,
        env=_clean_isolated_env(),
        capture_output=True,
        text=True,
        check=True,
    )
    return Path(proc.stdout.strip()).resolve()


def _seed_third_party_runtime_deps(dest_site_packages: Path) -> None:
    host_dirs = {
        Path(sysconfig.get_path("purelib")).resolve(),
        Path(sysconfig.get_path("platlib")).resolve(),
    }
    skip_prefixes = ("vertebra", "_vertebra", "__editable__", "_virtualenv")
    for host_dir in host_dirs:
        if not host_dir.is_dir() or host_dir == dest_site_packages:
            continue
        for item in host_dir.iterdir():
            lower_name = item.name.lower()
            if lower_name.startswith(skip_prefixes) or lower_name.endswith(".pth"):
                continue
            target = dest_site_packages / item.name
            if not target.exists():
                target.symlink_to(item, target_is_directory=item.is_dir())


def _install_wheel_no_deps(venv_python: Path, venv_purelib: Path, wheel_path: Path, cwd: Path) -> None:
    uv_bin = shutil.which("uv")
    if uv_bin is not None:
        proc = subprocess.run(
            [
                uv_bin,
                "pip",
                "install",
                "--python",
                str(venv_python),
                "--no-index",
                "--no-deps",
                "--reinstall",
                str(wheel_path),
            ],
            cwd=cwd,
            env=_clean_isolated_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            return
    dest_root = venv_purelib.resolve()
    with zipfile.ZipFile(wheel_path) as zf:
        for member in zf.infolist():
            member_dest = (dest_root / member.filename).resolve()
            if dest_root != member_dest and dest_root not in member_dest.parents:
                msg = f"Wheel {wheel_path.name} contains unsafe member path: {member.filename!r}"
                raise RuntimeError(msg)
        zf.extractall(dest_root)


def _run_isolated_python(venv_python: Path, cwd: Path, code: str) -> None:
    proc = subprocess.run(
        [str(venv_python), "-I", "-c", code],
        cwd=cwd,
        env=_clean_isolated_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        msg = f"Isolated venv check failed with exit code {proc.returncode}"
        raise RuntimeError(msg)


def verify_standalone_extension_wheel(
    wheel_dir: Path,
    *,
    wheel_glob: str,
    extension_prefix: str,
    forbid_python_files: bool = False,
) -> Path:
    """Verify a standalone extension wheel ships its binary without unrelated namespace files."""
    wheels = sorted(wheel_dir.glob(wheel_glob))
    if not wheels:
        msg = f"No wheel matching {wheel_glob!r} produced in {wheel_dir}"
        raise RuntimeError(msg)
    wheel_path = wheels[-1]
    with zipfile.ZipFile(wheel_path) as zf:
        names = _wheel_file_names(zf)
    if not any(name.startswith(extension_prefix) and name.endswith(NATIVE_SUFFIXES) for name in names):
        msg = f"No {extension_prefix} native binary found in {wheel_path.name}: {names}"
        raise RuntimeError(msg)
    unexpected = [
        name
        for name in names
        if (name.startswith("vertebra/") and not name.startswith(extension_prefix))
        or (forbid_python_files and name.endswith(".py"))
    ]
    if unexpected:
        msg = f"Unexpected payload files in {wheel_path.name}: {unexpected}"
        raise RuntimeError(msg)
    return wheel_path


def _wheel_file_names(archive: zipfile.ZipFile) -> list[str]:
    """Return non-directory member names so repacked ZIP directory entries do not trigger false overlaps."""
    return [name for name in archive.namelist() if not name.endswith("/")]
