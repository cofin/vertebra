"""Build command for frontend assets, standalone directories, and onefile binaries."""

import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

import click

from vertebra.build import BuildOrchestrator
from vertebra.build.packaging import (
    BuildTarget,
    OnefileBuilder,
    StandaloneBuilder,
)
from vertebra.build.packaging.standalone import (
    _format_freethreaded_sdist_warning,
    detect_freethreaded_sdist_packages,
)
from vertebra.build.tauri import TauriConfig, export_tauri_spa
from vertebra.cli.errors import CLIError
from vertebra.cli.theme import console
from vertebra.typing import MissingDependencyError

__all__ = ("build",)

_SCOPE_TARGETS: frozenset[str] = frozenset({"frontend", "static", "tauri", "backend", "all"})


@click.command()
@click.option(
    "--target",
    default="frontend",
    help="Build target: frontend, static, tauri, backend, all, or platform triple (e.g. linux-x86_64, darwin-aarch64)",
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
    help="Package application into a self-extracting single-file executable",
)
@click.option("--tauri-sidecar", is_flag=True, help="Emit a native Tauri binary. Requires --standalone --onefile.")
@click.option(
    "--runtime-archive",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Local target Python archive for the native Tauri sidecar.",
)
@click.option("--runtime-sha256", help="Pinned SHA-256 checksum of --runtime-archive.")
@click.option(
    "--wheelhouse",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="Local directory of offline wheels for the native Tauri sidecar.",
)
@click.option(
    "--requirements-lock",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Requirements lock with exact versions and SHA-256 wheel hashes.",
)
@click.option("--server-sha256", help="Pinned SHA-256 checksum of --server-binary for the native Tauri sidecar.")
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
    help="Output directory for --standalone or --tauri-sidecar, or binary path for ordinary --onefile",
)
@click.option(
    "--project-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default=Path("."),
    help="Project directory containing pyproject.toml and any frontend workspace",
)
@click.option(
    "--include-agent-skills",
    is_flag=True,
    default=False,
    help="Stage .agents/skills into the standalone bundle (application repositories only)",
)
@click.option(
    "--compression",
    type=click.Choice(["zlib", "zstd"]),
    default=None,
    show_default=False,
    help="Compression for --onefile payloads (default: zstd with --tauri-sidecar, zlib otherwise)",
)
@click.option(
    "--entry-kind",
    type=click.Choice(["auto", "server", "command"]),
    default=None,
    help="Tauri sidecar entry kind (default: auto, resolved by importing the entry once at build time).",
)
def build(
    target: str,
    entry: str | None,
    api_base_url: str | None,
    asset_base_url: str | None,
    profile: str,
    standalone: bool,
    onefile: bool,
    tauri_sidecar: bool,
    runtime_archive: Path | None,
    runtime_sha256: str | None,
    wheelhouse: Path | None,
    requirements_lock: Path | None,
    server_sha256: str | None,
    server_binary: Path | None,
    entrypoint: str,
    python_version: str,
    output: Path | None,
    project_dir: Path,
    include_agent_skills: bool,
    compression: Literal["zlib", "zstd"] | None,
    entry_kind: Literal["auto", "server", "command"] | None,
) -> None:
    """Build Vertebra application assets, standalone distributions, or onefile binaries."""
    resolved_project = project_dir.resolve()
    payload_compression: Literal["zlib", "zstd"] = compression or ("zstd" if tauri_sidecar else "zlib")
    sidecar_inputs = (runtime_archive, runtime_sha256, wheelhouse, requirements_lock, server_sha256)
    if entry_kind is not None and not tauri_sidecar:
        raise click.ClickException("--entry-kind requires --tauri-sidecar")
    if target in {"static", "tauri"} and (standalone or onefile or tauri_sidecar):
        raise CLIError(
            "--target static and --target tauri cannot be combined with --standalone, --onefile, or --tauri-sidecar"
        )
    if any(value is not None for value in (entry, api_base_url, asset_base_url)) and (
        target not in {"static", "tauri"} or standalone or onefile or tauri_sidecar
    ):
        raise CLIError("--entry, --api-base-url, and --asset-base-url require --target static or --target tauri")
    if target == "tauri" and asset_base_url is not None:
        raise CLIError("--asset-base-url cannot be overridden with --target tauri (Tauri requires './')")
    if tauri_sidecar:
        if not standalone or not onefile:
            raise click.ClickException("--tauri-sidecar requires --standalone --onefile")
        if (
            runtime_archive is None
            or not runtime_sha256
            or wheelhouse is None
            or requirements_lock is None
            or server_binary is None
            or not server_sha256
        ):
            raise click.ClickException(
                "--tauri-sidecar requires --runtime-archive, --runtime-sha256, --wheelhouse, "
                "--requirements-lock, --server-binary, and --server-sha256"
            )
        artifact_dir = (output or (resolved_project / "src-tauri" / "binaries")).absolute()
        if artifact_dir.is_symlink() or (artifact_dir.exists() and not artifact_dir.is_dir()):
            raise click.ClickException("--output for a Tauri sidecar must be a directory")
        try:
            platform_spec = None if target in _SCOPE_TARGETS else target
            native_target = BuildTarget.resolve(platform_spec, python_version=python_version)
            native_target.require_native_sidecar_staging()
            sdist_packages = _warn_freethreaded_sdist_packages(resolved_project, native_target)
            builder = StandaloneBuilder(
                resolved_project,
                native_target,
                entrypoint,
                server_binary=server_binary,
                profile=profile,
                include_agent_skills=include_agent_skills,
            )
            filename = OnefileBuilder.tauri_sidecar_filename(_project_name(resolved_project), native_target)
            with TemporaryDirectory(prefix="vertebra-tauri-") as workspace, console.status("Building native sidecar…"):
                staged = builder.build_sidecar(
                    Path(workspace) / "distribution",
                    runtime_archive=runtime_archive,
                    runtime_sha256=runtime_sha256,
                    wheelhouse=wheelhouse,
                    requirements_lock=requirements_lock,
                    server_sha256=server_sha256,
                    excluded_paths=(artifact_dir, resolved_project / "src-tauri"),
                    entry_kind=entry_kind or "auto",
                    emit_warnings=False,
                    freethreaded_sdist_packages=sdist_packages,
                )
                created = OnefileBuilder(staged, native_target, compression=payload_compression).build_native_sidecar(
                    artifact_dir / filename
                )
        except (ValueError, OSError, MissingDependencyError) as exc:
            raise click.ClickException(str(exc)) from exc
        console.success(f"Native Tauri sidecar created -> {created}")
        return
    if any(value is not None for value in sidecar_inputs):
        raise click.ClickException("Offline runtime inputs require --tauri-sidecar")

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

    if standalone or onefile or target not in _SCOPE_TARGETS:
        platform_spec = None if target in _SCOPE_TARGETS else target
        try:
            target_tuple = BuildTarget.resolve(platform_spec, python_version=python_version)
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc

        dist_dir = (
            output
            if (standalone and not onefile and output is not None)
            else (resolved_project / "dist" / f"standalone-{target_tuple.rust_triple}")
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

        if onefile:
            binary_out = output or (resolved_project / "dist" / f"{resolved_project.name}-{target_tuple.rust_triple}")
            onefile_builder = OnefileBuilder(dist_dir=staged_dir, target=target_tuple, compression=payload_compression)
            created = onefile_builder.build(binary_out)
            console.success(f"Onefile executable created -> {created}")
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
        console.warning(_format_freethreaded_sdist_warning(sdist_packages, target))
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
    builder = StandaloneBuilder(
        project_dir=project_dir,
        target=target_tuple,
        entrypoint=entrypoint,
        server_binary=server_binary,
        profile=profile,
        include_agent_skills=include_agent_skills,
    )
    try:
        if target_tuple.is_freethreaded:
            return builder.build(
                dist_dir,
                emit_warnings=False,
                freethreaded_sdist_packages=sdist_packages,
            )
        return builder.build(dist_dir)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
