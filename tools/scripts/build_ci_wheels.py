"""Build, stage, and verify Vertebra wheels and sdists for build-once CI workflows."""

import argparse
import base64
import csv
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING

from tools.scripts import verify_wheels
from tools.scripts._wheel_verify import (
    NATIVE_SUFFIXES,
    build_dist,
    crate_dir_for_package,
    discover_companion_packages,
)
from tools.scripts.build_server_binary import ServerBinaryBuilder, ServerBinaryTarget, retag_server_wheel

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = (
    "ALL_PACKAGES",
    "COMPANION_PACKAGES",
    "SDIST_VERIFIED_PACKAGES",
    "build_ci_distributions",
    "install_prebuilt_wheels",
    "main",
    "parse_packages",
    "repack_python_wheels",
    "stage_wheel_binaries",
    "verify_prebuilt_wheels",
)


_REPO_ROOT = Path(__file__).resolve().parents[2]
COMPANION_PACKAGES: tuple[str, ...] = discover_companion_packages(_REPO_ROOT)
ALL_PACKAGES: tuple[str, ...] = ("core", "server", *COMPANION_PACKAGES)
SDIST_VERIFIED_PACKAGES: tuple[str, ...] = tuple(sorted(verify_wheels.COMPANION_SPECS))


def parse_packages(raw: str | None) -> tuple[str, ...]:
    """Parse a comma-separated package filter into canonical package names.

    Raises:
        ValueError: When an unknown package name is supplied.
    """
    if raw is None or not raw.strip() or raw.strip().lower() == "all":
        return ALL_PACKAGES
    selected: list[str] = []
    known = set(ALL_PACKAGES)
    for token in raw.split(","):
        name = token.strip().lower()
        if not name:
            continue
        if name not in known:
            msg = f"Unknown package {name!r}; expected one of: {', '.join(ALL_PACKAGES)}"
            raise ValueError(msg)
        if name not in selected:
            selected.append(name)
    if not selected:
        return ALL_PACKAGES
    return tuple(selected)


def build_ci_distributions(
    repo_root: Path,
    *,
    wheel_dir: Path,
    packages: "Sequence[str]" = ALL_PACKAGES,
    profile: str = "dev",
    strip: bool = True,
    skip_auditwheel: bool = True,
    with_server: bool = False,
    server_profile: str | None = None,
    sdist_dir: Path | None = None,
    interpreter: Path | None = None,
) -> list[Path]:
    """Compile requested Vertebra wheels and optional companion sdists once per interpreter."""
    resolved_root = repo_root.resolve()
    wheel_dir.mkdir(parents=True, exist_ok=True)
    raw_py = interpreter or Path(sys.executable)
    maturin_bin = _resolve_maturin_executable(raw_py)
    py_bin = raw_py.resolve()

    env = dict(os.environ)
    env["PYO3_PYTHON"] = str(py_bin)
    env["PYTHONNOUSERSITE"] = "1"
    if profile == "dev":
        env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
    env.setdefault("CARGO_INCREMENTAL", "0")

    if with_server and "core" in packages and "server" not in packages:
        target = ServerBinaryTarget.from_host()
        builder = ServerBinaryBuilder(repo_root=resolved_root, target=target)
        builder.build(
            build_python=py_bin,
            target_triple="",
            extra_env=env,
            profile=server_profile or profile,
        )

    built_wheels: list[Path] = []
    for pkg in packages:
        pattern = f"vertebra_{pkg}-*.whl"
        for stale in wheel_dir.glob(pattern):
            stale.unlink()
        cmd = _maturin_build_command(
            maturin_bin=maturin_bin,
            repo_root=resolved_root,
            package=pkg,
            wheel_dir=wheel_dir,
            interpreter=py_bin,
            profile=profile,
            strip=strip,
            skip_auditwheel=skip_auditwheel,
        )
        subprocess.run(cmd, cwd=resolved_root, env=env, check=True)
        matches = sorted(wheel_dir.glob(pattern))
        if not matches:
            msg = f"Expected wheel matching {pattern!r} inside {wheel_dir}"
            raise RuntimeError(msg)
        built_wheel = matches[-1]
        if pkg == "server":
            server_target = _server_abi_target(py_bin)
            built_wheel = retag_server_wheel(
                built_wheel,
                python_tag=server_target.python_tag,
                abi_tag=server_target.abi_tag,
            )
        built_wheels.append(built_wheel)

    if sdist_dir is not None:
        sdist_dir.mkdir(parents=True, exist_ok=True)
        for pkg in packages:
            if pkg not in SDIST_VERIFIED_PACKAGES:
                continue
            crate_dir = resolved_root / "crates" / crate_dir_for_package(pkg)
            pkg_sdist_out = sdist_dir / pkg
            sdist_path = build_dist(resolved_root, crate_dir, pkg_sdist_out, kind="sdist")
            dest = sdist_dir / sdist_path.name
            shutil.copy2(sdist_path, dest)
            shutil.rmtree(pkg_sdist_out, ignore_errors=True)

    return built_wheels


def stage_wheel_binaries(
    wheel_paths: "Sequence[Path]",
    package_dir: Path,
) -> list[Path]:
    """Extract compiled native extensions and bundled server binary into ``python/vertebra``."""
    package_dir.mkdir(parents=True, exist_ok=True)
    staged: list[Path] = []
    for wheel_path in wheel_paths:
        with zipfile.ZipFile(wheel_path) as archive:
            for member in archive.namelist():
                if member.endswith("/"):
                    continue
                destination: Path | None = None
                if member.startswith("vertebra/"):
                    relative = member.removeprefix("vertebra/")
                    if not relative:
                        continue
                    is_native = relative.endswith(NATIVE_SUFFIXES)
                    is_server_bin = relative in {"bin/vertebra-server", "bin/vertebra-server.exe"}
                    if is_native or is_server_bin:
                        destination = package_dir / relative
                elif ".data/scripts/" in member:
                    script_name = Path(member).name
                    if script_name in {"vertebra-server", "vertebra-server.exe"}:
                        destination = package_dir / "bin" / script_name
                if destination is None:
                    continue
                destination.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(member) as src, destination.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                if os.name != "nt":
                    destination.chmod(0o755)
                staged.append(destination)
    return staged


def install_prebuilt_wheels(
    repo_root: Path,
    *,
    wheel_dir: Path,
    packages: "Sequence[str]" = ALL_PACKAGES,
    python_bin: Path | None = None,
    stage_editable: bool = True,
) -> list[Path]:
    """Install selected prebuilt wheels into the active venv and expose live ``python/vertebra``.

    When ``stage_editable`` is enabled, compiled native extensions and the bundled
    server binary are extracted into ``python/vertebra``, the copied ``vertebra``
    package directory is removed from the target environment's site-packages, and
    a ``_vertebra_editable.pth`` entry points imports (including spawned
    subprocesses without ``PYTHONPATH``) directly at ``python``.
    """
    resolved_root = repo_root.resolve()
    target_python = Path(python_bin if python_bin is not None else sys.executable).absolute()
    wheel_paths = [_find_single_archive(wheel_dir, f"vertebra_{pkg}-*.whl") for pkg in packages]

    uv_bin = shutil.which("uv")
    if uv_bin is not None:
        cmd = [
            uv_bin,
            "pip",
            "install",
            "--python",
            str(target_python),
            "--no-index",
            "--no-deps",
            "--reinstall",
            *(str(path) for path in wheel_paths),
        ]
        subprocess.run(cmd, cwd=resolved_root, check=True)
    else:
        subprocess.run(
            [
                str(target_python),
                "-m",
                "pip",
                "install",
                "--no-deps",
                "--force-reinstall",
                *(str(p) for p in wheel_paths),
            ],
            cwd=resolved_root,
            check=True,
        )

    src_py = resolved_root / "python"
    if stage_editable:
        stage_wheel_binaries(wheel_paths, src_py / "vertebra")
    _sync_editable_pth(target_python, src_py, enabled=stage_editable)

    return wheel_paths


def verify_prebuilt_wheels(
    repo_root: Path,
    *,
    wheel_dir: Path,
    sdist_dir: Path,
    smoke_vtb: bool = True,
) -> None:
    """Run archive, linkage, isolation, and ``vtb run`` smoke verification against prebuilt distributions."""
    resolved_root = repo_root.resolve()
    core_wheel = _find_single_archive(wheel_dir, "vertebra_core-*.whl")
    server_wheel = _find_single_archive(wheel_dir, "vertebra_server-*.whl")
    verify_wheels.verify_slim_core_wheel(core_wheel)
    verify_wheels.verify_server_wheel(server_wheel, core_wheel)
    sys.stdout.write("Verified slim vertebra-core and vertebra-server wheel split.\n")

    for companion_pkg in verify_wheels.COMPANION_SPECS:
        verify_wheels.verify_companion_package(
            companion_pkg,
            repo_root=resolved_root,
            core_wheel=core_wheel,
            server_wheel=server_wheel,
            wheel_dir=wheel_dir,
            sdist_dir=sdist_dir,
        )
        sys.stdout.write(
            f"Verified vertebra-core and vertebra-{companion_pkg} wheel isolation and fail-loud contract.\n"
        )

    for standalone_pkg in verify_wheels.STANDALONE_SPECS:
        verify_wheels.verify_standalone_package(
            standalone_pkg,
            repo_root=resolved_root,
            wheel_dir=wheel_dir,
        )
        sys.stdout.write(f"Verified standalone vertebra-{standalone_pkg} wheel layout.\n")

    if smoke_vtb:
        verify_wheels.run_core_cli_smoke(core_wheel)
        verify_wheels.run_vtb_smoke(resolved_root, core_wheel, server_wheel)


def repack_python_wheels(repo_root: Path, *, wheel_dir: Path) -> list[Path]:
    """Refresh pure-Python and TypeScript files inside cached core and server wheels.

    Preserves compiled native extensions, scripts, and ``.dist-info`` metadata while
    rebuilding the ``vertebra/`` tree from ``python/vertebra`` according to each
    manifest's ``[tool.maturin]`` rules and refreshing ``.dist-info/RECORD``.
    """
    resolved_root = repo_root.resolve()
    core_wheel = _find_single_archive(wheel_dir, "vertebra_core-*.whl")
    server_wheel = _find_single_archive(wheel_dir, "vertebra_server-*.whl")
    _repack_single_wheel(
        resolved_root,
        core_wheel,
        resolved_root / "pyproject.toml",
        include_by_default=True,
    )
    _repack_single_wheel(
        resolved_root,
        server_wheel,
        resolved_root / "crates" / "vertebra-http" / "pyproject.toml",
        include_by_default=False,
    )
    return [core_wheel, server_wheel]


def main(argv: "Sequence[str] | None" = None) -> int:
    """CLI entrypoint supporting ``build``, ``install``, and ``verify`` subcommands."""
    args = _parse_args(argv)
    repo_root = args.repo_root.resolve()

    if args.command == "build":
        packages = parse_packages(args.packages)
        sdist_out: Path | None = args.sdist_dir
        built = build_ci_distributions(
            repo_root,
            wheel_dir=args.wheel_dir,
            packages=packages,
            profile=args.profile,
            strip=not args.no_strip,
            skip_auditwheel=not args.auditwheel,
            with_server=args.with_server,
            server_profile=args.server_profile,
            sdist_dir=sdist_out,
            interpreter=args.interpreter,
        )
        sys.stdout.write(f"Built {len(built)} wheel(s) in {args.wheel_dir}.\n")
        return 0

    if args.command == "install":
        packages = parse_packages(args.packages)
        installed = install_prebuilt_wheels(
            repo_root,
            wheel_dir=args.wheel_dir,
            packages=packages,
            python_bin=args.python,
            stage_editable=not args.no_stage_editable,
        )
        sys.stdout.write(f"Installed {len(installed)} prebuilt wheel(s) from {args.wheel_dir}.\n")
        return 0

    if args.command == "repack":
        repacked = repack_python_wheels(repo_root, wheel_dir=args.wheel_dir)
        sys.stdout.write(f"Repacked {len(repacked)} wheel(s) in {args.wheel_dir}.\n")
        return 0

    if args.command == "verify":
        verify_prebuilt_wheels(
            repo_root,
            wheel_dir=args.wheel_dir,
            sdist_dir=args.sdist_dir,
            smoke_vtb=not args.no_smoke_vtb,
        )
        return 0

    return 2


def _server_abi_target(interpreter: Path) -> ServerBinaryTarget:
    current = Path(sys.executable).resolve()
    if interpreter == current:
        return ServerBinaryTarget.from_host()
    probe = subprocess.run(
        [
            str(interpreter),
            "-c",
            (
                "import json, sys, sysconfig; "
                "print(json.dumps({'version': f'{sys.version_info.major}.{sys.version_info.minor}', "
                "'ft': bool(sysconfig.get_config_var('Py_GIL_DISABLED'))}))"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if probe.returncode == 0:
        try:
            payload = json.loads(probe.stdout.strip())
            return ServerBinaryTarget.from_host(
                python_version=str(payload["version"]),
                free_threaded=bool(payload["ft"]),
            )
        except (ValueError, KeyError, TypeError):
            pass
    return ServerBinaryTarget.from_host()


def _resolve_maturin_executable(interpreter: Path) -> str:
    sibling = interpreter.parent / ("maturin.exe" if os.name == "nt" else "maturin")
    if sibling.is_file():
        return str(sibling)
    found = shutil.which("maturin")
    if found is not None:
        return found
    msg = "`maturin` executable not found in active Python environment or PATH"
    raise RuntimeError(msg)


def _maturin_build_command(
    *,
    maturin_bin: str,
    repo_root: Path,
    package: str,
    wheel_dir: Path,
    interpreter: Path,
    profile: str,
    strip: bool,
    skip_auditwheel: bool,
) -> list[str]:
    cmd = [
        maturin_bin,
        "build",
        "--profile",
        profile,
        "--interpreter",
        str(interpreter),
        "--out",
        str(wheel_dir),
    ]
    if strip:
        cmd.append("--strip")
    if skip_auditwheel and sys.platform.startswith("linux"):
        cmd.extend(["--auditwheel", "skip"])
    if package != "core":
        manifest = repo_root / "crates" / crate_dir_for_package(package) / "Cargo.toml"
        cmd.extend(["--manifest-path", str(manifest)])
    if package == "mysql" and profile == "dev":
        cmd.extend(["--features", "test-server"])
    return cmd


def _find_single_archive(directory: Path, pattern: str) -> Path:
    matches = sorted(directory.glob(pattern))
    if not matches:
        msg = f"No archive matching {pattern!r} found in {directory}"
        raise FileNotFoundError(msg)
    return matches[-1]


def _sync_editable_pth(target_python: Path, src_py: Path, *, enabled: bool) -> None:
    """Point ``target_python`` site-packages at ``src_py`` via ``_vertebra_editable.pth`` when enabled."""
    probe = subprocess.run(
        [
            str(target_python),
            "-c",
            "import json, sysconfig; print(json.dumps([sysconfig.get_path('purelib'), sysconfig.get_path('platlib')]))",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    raw_dirs = json.loads(probe.stdout)
    resolved_src = src_py.resolve()
    site_dirs: list[Path] = []
    seen: set[Path] = set()
    for raw in raw_dirs:
        if not raw:
            continue
        candidate = Path(raw).resolve()
        if candidate == resolved_src or candidate in seen:
            continue
        seen.add(candidate)
        site_dirs.append(candidate)

    pth_name = "_vertebra_editable.pth"
    for index, site_dir in enumerate(site_dirs):
        pth_path = site_dir / pth_name
        if not enabled:
            if pth_path.exists() or pth_path.is_symlink():
                pth_path.unlink()
            continue
        installed_pkg = site_dir / "vertebra"
        if installed_pkg.is_symlink() or installed_pkg.is_file():
            installed_pkg.unlink()
        elif installed_pkg.is_dir():
            shutil.rmtree(installed_pkg)
        if index == 0:
            site_dir.mkdir(parents=True, exist_ok=True)
            pth_path.write_text(f"{resolved_src}\n", encoding="utf-8")
        elif pth_path.exists() or pth_path.is_symlink():
            pth_path.unlink()


def _maturin_wheel_patterns(entries: "Sequence[object]") -> tuple[re.Pattern[str], ...]:
    compiled: list[re.Pattern[str]] = []
    for entry in entries:
        if isinstance(entry, str):
            raw = entry
        elif isinstance(entry, dict):
            fmt = entry.get("format")
            if fmt is not None:
                formats = {fmt} if isinstance(fmt, str) else set(fmt)
                if "wheel" not in formats:
                    continue
            path_val = entry.get("path")
            if not isinstance(path_val, str):
                continue
            raw = path_val
        else:
            continue
        compiled.append(_compile_maturin_glob(raw))
    return tuple(compiled)


def _compile_maturin_glob(pattern: str) -> re.Pattern[str]:
    normalized = pattern.replace("\\", "/")
    parts: list[str] = ["^"]
    idx = 0
    length = len(normalized)
    while idx < length:
        if normalized.startswith("/**/", idx):
            parts.append("/(?:.*/)?")
            idx += 4
        elif normalized.startswith("**/", idx):
            parts.append("(?:.*/)?")
            idx += 3
        elif normalized.startswith("/**", idx):
            parts.append("/.*")
            idx += 3
        elif normalized.startswith("**", idx):
            parts.append(".*")
            idx += 2
        elif normalized[idx] == "*":
            parts.append("[^/]*")
            idx += 1
        elif normalized[idx] == "?":
            parts.append("[^/]")
            idx += 1
        else:
            parts.append(re.escape(normalized[idx]))
            idx += 1
    parts.append("$")
    return re.compile("".join(parts))


def _matches_any_glob(patterns: tuple[re.Pattern[str], ...], *candidates: str) -> bool:
    return any(pattern.match(candidate) is not None for pattern in patterns for candidate in candidates)


def _collect_live_wheel_files(
    repo_root: Path,
    manifest_path: Path,
    *,
    include_by_default: bool,
) -> dict[str, Path]:
    manifest = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    maturin_cfg = manifest.get("tool", {}).get("maturin", {})
    includes = _maturin_wheel_patterns(maturin_cfg.get("include", ()))
    excludes = _maturin_wheel_patterns(maturin_cfg.get("exclude", ()))
    python_root = repo_root / "python"
    pkg_root = python_root / "vertebra"
    selected: dict[str, Path] = {}
    for file_path in sorted(pkg_root.rglob("*")):
        if not file_path.is_file():
            continue
        if "__pycache__" in file_path.parts or file_path.suffix == ".pyc":
            continue
        if file_path.name.endswith(NATIVE_SUFFIXES):
            continue
        rel_pkg = file_path.relative_to(python_root).as_posix()
        rel_repo = file_path.relative_to(repo_root).as_posix()
        if not include_by_default and not _matches_any_glob(includes, rel_pkg, rel_repo):
            continue
        if _matches_any_glob(excludes, rel_pkg, rel_repo):
            continue
        selected[rel_pkg] = file_path
    return selected


def _repack_single_wheel(
    repo_root: Path,
    wheel_path: Path,
    manifest_path: Path,
    *,
    include_by_default: bool,
) -> None:
    preserved: list[tuple[zipfile.ZipInfo, bytes]] = []
    record_name: str | None = None
    record_info: zipfile.ZipInfo | None = None
    with zipfile.ZipFile(wheel_path) as archive:
        for info in archive.infolist():
            if info.is_dir():
                continue
            if info.filename.endswith(".dist-info/RECORD"):
                record_name = info.filename
                record_info = info
                continue
            if (
                info.filename.startswith("vertebra/")
                and not info.filename.endswith(NATIVE_SUFFIXES)
                and info.filename not in {"vertebra/bin/vertebra-server", "vertebra/bin/vertebra-server.exe"}
            ):
                continue
            preserved.append((info, archive.read(info.filename)))

    live_files = _collect_live_wheel_files(repo_root, manifest_path, include_by_default=include_by_default)
    preserved_names = {info.filename for info, _ in preserved}
    record_rows: list[list[str]] = []

    fd, tmp_name = tempfile.mkstemp(prefix=".repack-", suffix=".whl", dir=wheel_path.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        with zipfile.ZipFile(tmp_path, "w", compression=zipfile.ZIP_DEFLATED) as out:
            for info, payload in preserved:
                out_info = zipfile.ZipInfo(filename=info.filename, date_time=info.date_time)
                out_info.compress_type = info.compress_type
                out_info.external_attr = info.external_attr
                out_info.create_system = info.create_system
                out_info.flag_bits = info.flag_bits
                out.writestr(out_info, payload)
                digest = base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).rstrip(b"=").decode("ascii")
                record_rows.append([info.filename, f"sha256={digest}", str(len(payload))])
            for arcname, disk_path in live_files.items():
                if arcname in preserved_names:
                    continue
                payload = disk_path.read_bytes()
                out_info = zipfile.ZipInfo(filename=arcname, date_time=(1980, 1, 1, 0, 0, 0))
                out_info.compress_type = zipfile.ZIP_DEFLATED
                out_info.external_attr = 0o100644 << 16
                out.writestr(out_info, payload)
                digest = base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).rstrip(b"=").decode("ascii")
                record_rows.append([arcname, f"sha256={digest}", str(len(payload))])
            if record_name is not None:
                record_rows.append([record_name, "", ""])
                buf = io.StringIO()
                csv.writer(buf, lineterminator="\n").writerows(record_rows)
                rec_info = zipfile.ZipInfo(
                    filename=record_name,
                    date_time=record_info.date_time if record_info is not None else (1980, 1, 1, 0, 0, 0),
                )
                rec_info.compress_type = zipfile.ZIP_DEFLATED
                rec_info.external_attr = 0o100644 << 16
                out.writestr(rec_info, buf.getvalue().encode("utf-8"))
        tmp_path.replace(wheel_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def _parse_args(argv: "Sequence[str] | None" = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build, install, and verify Vertebra CI wheel distributions.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    build_parser = subparsers.add_parser("build", help="Compile requested wheels and optional companion sdists.")
    build_parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    build_parser.add_argument("--wheel-dir", type=Path, required=True)
    build_parser.add_argument("--sdist-dir", type=Path, default=None)
    build_parser.add_argument("--packages", default="all", help="Comma-separated packages or 'all'.")
    build_parser.add_argument("--profile", default="dev", help="Cargo profile for maturin build (default: dev).")
    build_parser.add_argument("--server-profile", default=None, help="Override Cargo profile for vertebra-server.")
    build_parser.add_argument("--with-server", action="store_true", help="Compile and bundle vertebra-server.")
    build_parser.add_argument("--no-strip", action="store_true", help="Skip stripping compiled binaries.")
    build_parser.add_argument("--auditwheel", action="store_true", help="Enable auditwheel repair/check on Linux.")
    build_parser.add_argument("--interpreter", type=Path, default=None)

    install_parser = subparsers.add_parser("install", help="Install prebuilt wheels and stage native binaries.")
    install_parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    install_parser.add_argument("--wheel-dir", type=Path, required=True)
    install_parser.add_argument("--packages", default="all", help="Comma-separated packages or 'all'.")
    install_parser.add_argument("--python", type=Path, default=None)
    install_parser.add_argument("--no-stage-editable", action="store_true")

    repack_parser = subparsers.add_parser(
        "repack",
        help="Refresh pure-Python and TypeScript files inside cached core and server wheels.",
    )
    repack_parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    repack_parser.add_argument("--wheel-dir", type=Path, required=True)

    verify_parser = subparsers.add_parser("verify", help="Verify all 18 prebuilt wheels and isolation contracts.")
    verify_parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    verify_parser.add_argument("--wheel-dir", type=Path, required=True)
    verify_parser.add_argument("--sdist-dir", type=Path, required=True)
    verify_parser.add_argument("--no-smoke-vtb", action="store_true")

    return parser.parse_args(argv)


if __name__ == "__main__":
    raise SystemExit(main())
