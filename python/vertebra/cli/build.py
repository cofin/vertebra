"""Build command for frontend assets, standalone directories, and onefile binaries."""

import tomllib
from pathlib import Path
from typing import Literal

import click

from vertebra.build import BuildOrchestrator
from vertebra.build.packaging import (
    BuildTarget,
    OnefileBuilder,
    OnefileConfig,
    OnefileResult,
    StandaloneBuilder,
)
from vertebra.build.packaging.standalone import detect_freethreaded_sdist_packages, format_freethreaded_sdist_warning
from vertebra.build.tauri import TauriConfig, export_tauri_spa
from vertebra.cli.errors import CLIError
from vertebra.cli.theme import console
from vertebra.typing import MissingDependencyError

__all__ = ("build",)

_SCOPE_TARGETS: frozenset[str] = frozenset({"frontend", "static", "tauri", "backend", "all"})


@click.command()
@click.option(
    "--target",
    "targets",
    multiple=True,
    help="Build target: frontend, static, tauri, backend, all, or platform triple (repeatable for onefile, Tauri sidecar, or prefetch builds; default: frontend)",
)
@click.option("--entry", help="Select a configured frontend entry for --target static or --target tauri.")
@click.option("--api-base-url", help="Set the static or Tauri SPA API endpoint.")
@click.option("--asset-base-url", help="Set the static SPA asset base path (defaults to ./).")
@click.option("--profile", default="release", help="Build profile: debug, release")
@click.option(
    "--standalone",
    is_flag=True,
    default=False,
    help="Assemble a relocatable standalone distribution directory",
)
@click.option(
    "--onefile",
    is_flag=True,
    default=False,
    help="Package application into a self-extracting single-file executable via vacpack",
)
@click.option(
    "--tauri-sidecar",
    is_flag=True,
    default=False,
    help="Emit a native Tauri sidecar binary using target-triple naming (requires --onefile)",
)
@click.option(
    "--archive",
    type=click.Path(path_type=Path),
    default=None,
    help="Emit a reproducible .tar.gz or .tar.zst runtime archive alongside or instead of a single-file binary",
)
@click.option(
    "--runtime-archive",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Local target Python archive for onefile or Tauri sidecar packaging",
)
@click.option("--runtime-sha256", default=None, help="Pinned SHA-256 checksum of --runtime-archive.")
@click.option(
    "--wheels-dir",
    multiple=True,
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="Local directory of wheels for offline or air-gapped packaging (repeatable)",
)
@click.option(
    "--requirements-lock",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Requirements lock file with pinned versions and optional SHA-256 hashes",
)
@click.option("--server-sha256", default=None, help="Pinned SHA-256 checksum of --server-binary.")
@click.option(
    "--server-binary",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Compiled vertebra-server executable to bundle under bin/ in the staged distribution",
)
@click.option(
    "--entrypoint",
    default="app:app",
    help="Application entrypoint module:attribute (default: app:app)",
)
@click.option(
    "--python-version",
    default="3.12",
    help="Target Python runtime version (3.12, 3.13, 3.14, 3.14t, 3.15, 3.15t)",
)
@click.option(
    "--output",
    type=click.Path(path_type=Path),
    default=None,
    help="Output directory for --standalone or --tauri-sidecar, or binary path for --onefile",
)
@click.option(
    "--project-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default=Path(),
    help="Project directory containing pyproject.toml and any frontend workspace",
)
@click.option(
    "--include-agent-skills",
    is_flag=True,
    default=False,
    help="Stage .agents/skills into the standalone bundle (application repositories only)",
)
@click.option(
    "--entry-kind",
    type=click.Choice(["auto", "server", "command"]),
    default=None,
    help="Onefile or Tauri sidecar entry kind (default: auto, resolved by probing the entrypoint)",
)
@click.option(
    "--offline",
    is_flag=True,
    default=False,
    help="Disable network access during onefile Python and dependency staging",
)
@click.option(
    "--no-pypi",
    is_flag=True,
    default=False,
    help="Disable PyPI index lookups during dependency installation",
)
@click.option(
    "--sign-mode",
    type=click.Choice(["auto", "adhoc", "sign", "none"]),
    default="auto",
    help="Code-signing mode for onefile binaries (auto, adhoc, sign, none)",
)
@click.option(
    "--sign-identity",
    default=None,
    help="Signing identity or certificate reference for --sign-mode sign",
)
@click.option(
    "--compile-bytecode",
    type=click.Choice(["none", "checked-hash", "unchecked-hash"]),
    default="none",
    help="Bytecode precompilation mode for onefile bundles",
)
@click.option(
    "--skip-compat-check",
    is_flag=True,
    default=False,
    help="Skip ELF/Mach-O/PE binary compatibility checks during onefile packaging",
)
@click.option(
    "--compression",
    type=click.Choice(["gzip", "zstd"]),
    default=None,
    help="Compression algorithm for onefile payloads and archives (gzip or zstd)",
)
@click.option(
    "--compression-level",
    type=int,
    default=None,
    help="Compression level for onefile payloads (gzip: 1-9, zstd: 1-19)",
)
@click.option(
    "--python-size",
    type=click.Choice(["full", "standard", "minimal"]),
    default=None,
    help="Python runtime footprint for onefile bundles (full, standard, or minimal)",
)
@click.option(
    "--min-macos",
    default=None,
    help="Minimum macOS deployment target version for Mach-O compatibility checks (for example 13.0)",
)
@click.option(
    "--lockfile",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Project lockfile (uv.lock or pylock.toml) for locked onefile dependency installation",
)
@click.option(
    "--no-lock",
    is_flag=True,
    default=False,
    help="Disable automatic uv.lock or pylock.toml discovery during onefile packaging",
)
@click.option(
    "--extra",
    multiple=True,
    help="Optional project dependency extra to include during onefile packaging (repeatable)",
)
@click.option(
    "--all-extras",
    is_flag=True,
    default=False,
    help="Include all optional project dependency extras during onefile packaging",
)
@click.option(
    "--group",
    multiple=True,
    help="PEP 735 dependency group to include during onefile packaging (repeatable)",
)
@click.option(
    "--cache-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=None,
    help="Directory for caching downloaded Python runtimes and vacpack launchers",
)
@click.option(
    "--runtime",
    multiple=True,
    help="Companion runtime to bundle or prefetch, such as bun or node (repeatable)",
)
@click.option(
    "--runtime-path",
    multiple=True,
    help="Local companion runtime archive, binary, or directory in NAME=PATH form (repeatable)",
)
@click.option(
    "--assets-cmd",
    multiple=True,
    help="Build-time asset command to run before staging (repeatable)",
)
@click.option(
    "--assets-mount",
    multiple=True,
    help="Static asset or .wasm mount in SRC:DEST form (repeatable)",
)
@click.option(
    "--prefetch",
    is_flag=True,
    default=False,
    help="Prefetch Python runtimes, companion runtimes, and vacpack launchers into the cache without building",
)
def build(
    targets: tuple[str, ...],
    entry: str | None,
    api_base_url: str | None,
    asset_base_url: str | None,
    profile: str,
    standalone: bool,
    onefile: bool,
    tauri_sidecar: bool,
    archive: Path | None,
    runtime_archive: Path | None,
    runtime_sha256: str | None,
    wheels_dir: tuple[Path, ...],
    requirements_lock: Path | None,
    server_sha256: str | None,
    server_binary: Path | None,
    entrypoint: str,
    python_version: str,
    output: Path | None,
    project_dir: Path,
    include_agent_skills: bool,
    entry_kind: Literal["auto", "server", "command"] | None,
    offline: bool,
    no_pypi: bool,
    sign_mode: Literal["auto", "adhoc", "sign", "none"],
    sign_identity: str | None,
    compile_bytecode: Literal["none", "checked-hash", "unchecked-hash"],
    skip_compat_check: bool,
    compression: Literal["gzip", "zstd"] | None,
    compression_level: int | None,
    python_size: Literal["full", "standard", "minimal"] | None,
    min_macos: str | None,
    lockfile: Path | None,
    no_lock: bool,
    extra: tuple[str, ...],
    all_extras: bool,
    group: tuple[str, ...],
    cache_dir: Path | None,
    runtime: tuple[str, ...],
    runtime_path: tuple[str, ...],
    assets_cmd: tuple[str, ...],
    assets_mount: tuple[str, ...],
    prefetch: bool,
) -> None:
    """Build Vertebra application assets, standalone distributions, or onefile binaries."""
    resolved_project = project_dir.resolve()
    packaging_onefile = onefile or tauri_sidecar or archive is not None
    selected_targets: tuple[str, ...] = tuple(targets) if targets else ("frontend",)
    scope_selected = [item for item in selected_targets if item in _SCOPE_TARGETS]
    platform_selected = [item for item in selected_targets if item not in _SCOPE_TARGETS]

    if prefetch and (packaging_onefile or standalone):
        raise click.ClickException(
            "--prefetch cannot be combined with --onefile, --tauri-sidecar, --archive, or --standalone"
        )
    if entry_kind is not None and not (onefile or tauri_sidecar):
        raise click.ClickException("--entry-kind requires --onefile or --tauri-sidecar")
    _validate_onefile_cli_options(
        packaging_onefile=packaging_onefile,
        prefetch=prefetch,
        compression=compression,
        compression_level=compression_level,
        python_size=python_size,
        min_macos=min_macos,
        lockfile=lockfile,
        no_lock=no_lock,
        extra=extra,
        all_extras=all_extras,
        group=group,
        cache_dir=cache_dir,
        wheels_dir=wheels_dir,
        runtime=runtime,
        runtime_path=runtime_path,
        assets_cmd=assets_cmd,
        assets_mount=assets_mount,
    )
    if scope_selected and platform_selected:
        raise CLIError("Cannot mix scope targets (frontend, static, tauri, backend, all) with platform targets")
    if len(selected_targets) > 1:
        if not (onefile or tauri_sidecar or prefetch):
            raise CLIError("Multiple --target values require --onefile, --tauri-sidecar, or --prefetch")
        if scope_selected:
            raise CLIError("Multiple --target values must be platform targets")
    target = targets[0] if targets else "frontend"
    if any(item in {"static", "tauri"} for item in selected_targets) and (standalone or packaging_onefile or prefetch):
        raise CLIError(
            "--target static and --target tauri cannot be combined with --standalone, --onefile, --tauri-sidecar, --archive, or --prefetch"
        )
    if any(value is not None for value in (entry, api_base_url, asset_base_url)) and (
        target not in {"static", "tauri"} or standalone or packaging_onefile or prefetch
    ):
        raise CLIError("--entry, --api-base-url, and --asset-base-url require --target static or --target tauri")
    if target == "tauri" and asset_base_url is not None:
        raise CLIError("--asset-base-url cannot be overridden with --target tauri (Tauri requires './')")
    if tauri_sidecar and not onefile:
        raise click.ClickException("--tauri-sidecar requires --onefile")

    if prefetch:
        _run_prefetch_build(
            selected_targets,
            python_version=python_version,
            python_size=python_size,
            cache_dir=cache_dir,
            runtime=runtime,
        )
        return

    if packaging_onefile:
        _run_onefile_build(
            resolved_project=resolved_project,
            selected_targets=selected_targets,
            python_version=python_version,
            standalone=standalone,
            onefile=onefile,
            tauri_sidecar=tauri_sidecar,
            output=output,
            archive=archive,
            entrypoint=entrypoint,
            entry_kind=entry_kind,
            server_binary=server_binary,
            server_sha256=server_sha256,
            include_agent_skills=include_agent_skills,
            profile=profile,
            runtime_archive=runtime_archive,
            runtime_sha256=runtime_sha256,
            wheels_dir=wheels_dir,
            requirements_lock=requirements_lock,
            runtime=runtime,
            runtime_path=runtime_path,
            assets_cmd=assets_cmd,
            assets_mount=assets_mount,
            offline=offline,
            no_pypi=no_pypi,
            sign_mode=sign_mode,
            sign_identity=sign_identity,
            compile_bytecode=compile_bytecode,
            skip_compat_check=skip_compat_check,
            compression=compression,
            compression_level=compression_level,
            python_size=python_size,
            lockfile=lockfile,
            no_lock=no_lock,
            extra=extra,
            all_extras=all_extras,
            group=group,
            cache_dir=cache_dir,
            min_macos=min_macos,
        )
        return

    if target == "tauri":
        try:
            tauri_cfg = TauriConfig.load(resolved_project) or TauriConfig()
            with console.status("Exporting Tauri SPA…"):
                plan = export_tauri_spa(
                    resolved_project,
                    tauri_config=tauri_cfg,
                    entry=entry,
                    api_base_url=api_base_url,
                )
        except Exception as exc:
            raise CLIError(f"Build failed: {exc}") from exc
        console.success(f"Tauri SPA exported to {plan.frontend_dist}")
        return

    if target == "static":
        try:
            orchestrator = BuildOrchestrator(resolved_project)
            with console.status("Exporting static SPA…"):
                out = orchestrator.build_static(
                    entry=entry,
                    api_base_url=api_base_url,
                    asset_base_url=asset_base_url,
                )
        except Exception as exc:
            raise CLIError(f"Build failed: {exc}") from exc
        console.success(f"Static SPA exported to {out}")
        return

    if standalone or target not in _SCOPE_TARGETS:
        platform_spec = None if target in _SCOPE_TARGETS else target
        try:
            target_tuple = BuildTarget.resolve(platform_spec, python_version=python_version)
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc

        dist_dir = (
            output if output is not None else (resolved_project / "dist" / f"standalone-{target_tuple.rust_triple}")
        )
        staged_dir = _stage_standalone_distribution(
            project_dir=resolved_project,
            target_tuple=target_tuple,
            entrypoint=entrypoint,
            server_binary=server_binary,
            profile=profile,
            include_agent_skills=include_agent_skills,
            dist_dir=dist_dir,
        )
        console.success(f"Standalone build staged -> {staged_dir}")
        return

    if target in {"frontend", "all"}:
        orchestrator = BuildOrchestrator(resolved_project)
        with console.status("Building frontend…"):
            built = orchestrator.build()
        if built:
            console.success("Frontend build complete")
        else:
            console.info("No frontend project detected — skipped frontend build")

    if target in {"backend", "all"}:
        try:
            target_tuple = BuildTarget.resolve(None, python_version=python_version)
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc
        dist_dir = output or (resolved_project / "dist" / "backend")
        staged = _stage_standalone_distribution(
            project_dir=resolved_project,
            target_tuple=target_tuple,
            entrypoint=entrypoint,
            server_binary=server_binary,
            profile=profile,
            include_agent_skills=include_agent_skills,
            dist_dir=dist_dir,
        )
        console.success(f"Backend build complete -> {staged}")


def _run_prefetch_build(
    selected_targets: tuple[str, ...],
    *,
    python_version: str,
    python_size: Literal["full", "standard", "minimal"] | None,
    cache_dir: Path | None,
    runtime: tuple[str, ...],
) -> None:
    try:
        resolved_targets = _resolve_unique_targets(selected_targets, python_version=python_version)
        with console.status("Prefetching runtimes and launchers…"):
            prefetched = OnefileBuilder.download(
                resolved_targets,
                python_version=python_version,
                python_size=python_size,
                cache_dir=cache_dir,
                runtimes=runtime,
            )
    except MissingDependencyError as exc:
        raise click.ClickException(f"{exc}. Install packaging support with: uv add 'vertebra-server[pack]'") from exc
    except (ValueError, OSError) as exc:
        raise click.ClickException(str(exc)) from exc
    cache_label = str(cache_dir) if cache_dir is not None else "default cache"
    console.success(f"Prefetched {len(prefetched)} target(s) -> {cache_label}")


def _run_onefile_build(
    *,
    resolved_project: Path,
    selected_targets: tuple[str, ...],
    python_version: str,
    standalone: bool,
    onefile: bool,
    tauri_sidecar: bool,
    output: Path | None,
    archive: Path | None,
    entrypoint: str,
    entry_kind: Literal["auto", "server", "command"] | None,
    server_binary: Path | None,
    server_sha256: str | None,
    include_agent_skills: bool,
    profile: str,
    runtime_archive: Path | None,
    runtime_sha256: str | None,
    wheels_dir: tuple[Path, ...],
    requirements_lock: Path | None,
    runtime: tuple[str, ...],
    runtime_path: tuple[str, ...],
    assets_cmd: tuple[str, ...],
    assets_mount: tuple[str, ...],
    offline: bool,
    no_pypi: bool,
    sign_mode: Literal["auto", "adhoc", "sign", "none"],
    sign_identity: str | None,
    compile_bytecode: Literal["none", "checked-hash", "unchecked-hash"],
    skip_compat_check: bool,
    compression: Literal["gzip", "zstd"] | None,
    compression_level: int | None,
    python_size: Literal["full", "standard", "minimal"] | None,
    lockfile: Path | None,
    no_lock: bool,
    extra: tuple[str, ...],
    all_extras: bool,
    group: tuple[str, ...],
    cache_dir: Path | None,
    min_macos: str | None,
) -> None:
    try:
        resolved_targets = _resolve_unique_targets(selected_targets, python_version=python_version)
        parsed_runtime_paths = _parse_runtime_paths(runtime_path)
        parsed_asset_mounts = _parse_asset_mounts(assets_mount)
        require_hashes = _lockfile_has_hashes(requirements_lock)
    except (ValueError, OSError) as exc:
        raise click.ClickException(str(exc)) from exc
    is_single = len(resolved_targets) == 1
    if not is_single and standalone:
        raise click.ClickException("Cannot combine multiple --target values with --standalone")
    if standalone and any(item.is_universal for item in resolved_targets):
        raise click.ClickException("Cannot combine universal macOS target with --standalone")
    try:
        resolved_target = resolved_targets[0]
        directory_out = (
            resolved_project / "dist" / f"standalone-{resolved_target.rust_triple}"
            if standalone and is_single
            else None
        )
        cfg = OnefileConfig(
            project_dir=resolved_project,
            target=resolved_target,
            entrypoint=entrypoint,
            entry_kind=entry_kind or "auto",
            server_binary=server_binary,
            server_sha256=server_sha256,
            include_agent_skills=include_agent_skills,
            profile=profile,
            tauri_sidecar=tauri_sidecar,
            runtime_archive=runtime_archive,
            runtime_sha256=runtime_sha256,
            wheels_dir=tuple(wheels_dir),
            requirements_lock=requirements_lock,
            runtimes=tuple(runtime),
            runtime_paths=parsed_runtime_paths,
            assets_cmd=tuple(assets_cmd),
            assets_mount=parsed_asset_mounts,
            offline=offline,
            no_pypi=no_pypi,
            require_hashes=require_hashes,
            archive=archive,
            directory=directory_out,
            sign_mode=sign_mode,
            sign_identity=sign_identity,
            compile_bytecode=compile_bytecode,
            verify_compat=not skip_compat_check,
            compression=compression,
            compression_level=compression_level,
            python_size=python_size,
            lockfile=lockfile,
            no_lock=no_lock,
            extras=tuple(extra),
            all_extras=all_extras,
            groups=tuple(group),
            cache_dir=cache_dir,
            min_macos_version=min_macos,
        )
        results: tuple[OnefileResult, ...]
        if is_single:
            output_path = _resolve_onefile_output(
                resolved_project,
                resolved_target,
                output=output,
                tauri_sidecar=tauri_sidecar,
                onefile=onefile,
            )
            builder = OnefileBuilder.from_config(cfg)
            _warn_freethreaded_sdist_packages(resolved_project, resolved_target)
            label = "Building native Tauri sidecar…" if tauri_sidecar else "Building onefile distribution…"
            with console.status(label):
                results = (builder.pack(output_path),)
        else:
            for unique_target in dict.fromkeys(resolved_targets):
                _warn_freethreaded_sdist_packages(resolved_project, unique_target)
            label = "Building native Tauri sidecars…" if tauri_sidecar else "Building onefile distributions…"
            with console.status(label):
                results = OnefileBuilder.pack_targets(resolved_targets, cfg, output_dir=output)
    except MissingDependencyError as exc:
        raise click.ClickException(f"{exc}. Install packaging support with: uv add 'vertebra-server[pack]'") from exc
    except (ValueError, OSError) as exc:
        raise click.ClickException(str(exc)) from exc

    for result in results:
        for warning in result.warnings:
            console.warning(warning)
        if result.directory_path is not None:
            console.success(f"Standalone build staged -> {result.directory_path}")
        if result.archive_path is not None:
            console.success(f"Archive created -> {result.archive_path}")
        if result.output_path is not None:
            prefix = "Native Tauri sidecar created" if tauri_sidecar else "Onefile executable created"
            console.success(f"{prefix} -> {result.output_path}")


def _validate_onefile_cli_options(
    *,
    packaging_onefile: bool,
    prefetch: bool,
    compression: Literal["gzip", "zstd"] | None,
    compression_level: int | None,
    python_size: Literal["full", "standard", "minimal"] | None,
    min_macos: str | None,
    lockfile: Path | None,
    no_lock: bool,
    extra: tuple[str, ...],
    all_extras: bool,
    group: tuple[str, ...],
    cache_dir: Path | None,
    wheels_dir: tuple[Path, ...],
    runtime: tuple[str, ...],
    runtime_path: tuple[str, ...],
    assets_cmd: tuple[str, ...],
    assets_mount: tuple[str, ...],
) -> None:
    has_onefile_only = (
        any(value is not None for value in (compression, compression_level, min_macos, lockfile))
        or no_lock
        or bool(extra)
        or all_extras
        or bool(group)
        or bool(wheels_dir)
        or bool(runtime_path)
        or bool(assets_cmd)
        or bool(assets_mount)
    )
    has_prefetch_or_onefile = any(value is not None for value in (python_size, cache_dir)) or bool(runtime)
    if prefetch and has_onefile_only:
        raise click.ClickException("Onefile build options require --onefile, --tauri-sidecar, or --archive")
    if has_onefile_only and not packaging_onefile:
        raise click.ClickException("Onefile packaging options require --onefile, --tauri-sidecar, or --archive")
    if has_prefetch_or_onefile and not (packaging_onefile or prefetch):
        raise click.ClickException(
            "Onefile packaging options require --onefile, --tauri-sidecar, --archive, or --prefetch"
        )


def _resolve_unique_targets(selected_targets: tuple[str, ...], *, python_version: str) -> tuple[BuildTarget, ...]:
    resolved: dict[BuildTarget, None] = {}
    for item in selected_targets:
        spec = None if item in _SCOPE_TARGETS else item
        resolved[BuildTarget.resolve(spec, python_version=python_version)] = None
    return tuple(resolved)


def _parse_runtime_paths(entries: tuple[str, ...]) -> tuple[tuple[str, Path], ...]:
    parsed: list[tuple[str, Path]] = []
    for item in entries:
        if "=" not in item:
            msg = f"Invalid --runtime-path value {item!r} (expected NAME=PATH)"
            raise ValueError(msg)
        name, raw_path = item.split("=", 1)
        cleaned_name = name.strip()
        cleaned_path = raw_path.strip()
        if not cleaned_name or not cleaned_path:
            msg = f"Invalid --runtime-path value {item!r} (expected NAME=PATH)"
            raise ValueError(msg)
        parsed.append((cleaned_name, Path(cleaned_path)))
    return tuple(parsed)


def _parse_asset_mounts(entries: tuple[str, ...]) -> tuple[tuple[Path, str], ...]:
    parsed: list[tuple[Path, str]] = []
    for item in entries:
        if ":" not in item:
            msg = f"Invalid --assets-mount value {item!r} (expected SRC:DEST)"
            raise ValueError(msg)
        raw_src, raw_dest = item.rsplit(":", 1)
        cleaned_src = raw_src.strip()
        cleaned_dest = raw_dest.strip()
        if not cleaned_src or not cleaned_dest:
            msg = f"Invalid --assets-mount value {item!r} (expected SRC:DEST)"
            raise ValueError(msg)
        parsed.append((Path(cleaned_src), cleaned_dest))
    return tuple(parsed)


def _resolve_onefile_output(
    project_dir: Path,
    target: BuildTarget,
    *,
    output: Path | None,
    tauri_sidecar: bool,
    onefile: bool,
) -> Path | None:
    if tauri_sidecar:
        artifact_dir = (output or (project_dir / "src-tauri" / "binaries")).absolute()
        if artifact_dir.is_symlink() or (artifact_dir.exists() and not artifact_dir.is_dir()):
            raise ValueError("--output for a Tauri sidecar must be a directory")
        filename = OnefileBuilder.tauri_sidecar_filename(_project_name(project_dir), target)
        return artifact_dir / filename
    if not onefile:
        return output
    if output is not None:
        return output
    suffix = ".exe" if target.os_name == "windows" else ""
    return project_dir / "dist" / f"{_project_name(project_dir)}-{target.rust_triple}{suffix}"


def _lockfile_has_hashes(requirements_lock: Path | None) -> bool:
    if requirements_lock is None or not requirements_lock.is_file():
        return False
    return "--hash=sha256:" in requirements_lock.read_text(encoding="utf-8")


def _project_name(directory: Path) -> str:
    pyproject = directory / "pyproject.toml"
    if pyproject.is_file():
        with pyproject.open("rb") as stream:
            project = tomllib.load(stream).get("project", {})
        if not isinstance(project, dict):
            raise ValueError("Expected a [project] table in pyproject.toml")
        if "name" in project:
            name = project["name"]
            if not isinstance(name, str):
                raise ValueError("Tauri sidecar project name must be a safe single basename")
            return name
    return directory.name


def _warn_freethreaded_sdist_packages(project_dir: Path, target: BuildTarget) -> tuple[str, ...]:
    if not target.is_freethreaded:
        return ()
    sdist_packages = detect_freethreaded_sdist_packages(project_dir, target)
    if sdist_packages:
        console.warning(format_freethreaded_sdist_warning(sdist_packages, target))
    return sdist_packages


def _stage_standalone_distribution(
    *,
    project_dir: Path,
    target_tuple: BuildTarget,
    entrypoint: str,
    server_binary: Path | None,
    profile: str,
    include_agent_skills: bool,
    dist_dir: Path,
) -> Path:
    """Build a standalone distribution directory, mapping validation failures to ClickException."""
    sdist_packages = _warn_freethreaded_sdist_packages(project_dir, target_tuple)
    try:
        builder = StandaloneBuilder(
            project_dir=project_dir,
            target=target_tuple,
            entrypoint=entrypoint,
            server_binary=server_binary,
            profile=profile,
            include_agent_skills=include_agent_skills,
        )
        if target_tuple.is_freethreaded:
            return builder.build(
                dist_dir,
                emit_warnings=False,
                freethreaded_sdist_packages=sdist_packages,
            )
        return builder.build(dist_dir)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
