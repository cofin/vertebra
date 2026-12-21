"""Vacpack plugin integrating Vertebra application staging, server relocation, and bootstrap generation."""

import shutil
from pathlib import Path
from typing import Any, Literal

from vertebra.build.packaging.standalone import (
    EntryKind,
    _is_vertebra_repo_root,
    _probe_entry_kind,
    _relocate_server_binary,
    _render_onefile_bootstrap,
    _stage_app_tree,
)
from vertebra.build.packaging.targets import BuildTarget
from vertebra.utils.serializers import format_json

__all__ = ("PackagingPlugin",)

_STAGE_MANIFESTS: tuple[str, str] = ("manifest.json", "build-manifest.json")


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
    ) -> None:
        self.project_dir = project_dir
        self.entrypoint = entrypoint
        self.entry_kind: Literal["auto", "server", "command"] = entry_kind
        self.server_binary = server_binary
        self.server_sha256 = server_sha256
        self.include_agent_skills = include_agent_skills
        self.profile = profile

    def configure(self, config: Any) -> Any:
        """Validate safety guards and ensure ``app`` is on ``python_path`` when staging loose sources."""
        project = self.project_dir or getattr(config, "project", None)
        if self.include_agent_skills and project is not None and _is_vertebra_repo_root(Path(project).resolve()):
            msg = "Refusing to bundle Vertebra repository's own .agents/skills into an application distribution."
            raise ValueError(msg)
        return config

    def before_stage(self, ctx: Any) -> None:
        """Run pre-staging hook."""
        _ = ctx

    def after_stage(self, ctx: Any) -> None:
        """Stage app sources, skills, and ``vertebra-server`` binary, wire env, and render bootstrap."""
        staging_dir = Path(ctx.staging_dir)
        target = BuildTarget.resolve(ctx.target.target_triple, python_version=ctx.config.python.version)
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
            for attr in ("output", "archive", "directory", "requirements"):
                value = getattr(config, attr, None)
                if value is not None:
                    excluded.add(Path(value).resolve())
            python_cfg = getattr(config, "python", None)
            python_path = getattr(python_cfg, "path", None) if python_cfg is not None else None
            if python_path is not None:
                excluded.add(Path(python_path).resolve())
            for wheel_dir in getattr(config, "wheels_dir", ()) or ():
                excluded.add(Path(wheel_dir).resolve())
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
