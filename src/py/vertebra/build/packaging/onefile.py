"""Programmatic single-file executable and Tauri sidecar builder backed by ``vacpack``."""

import contextlib
import dataclasses
import re
import shlex
import shutil
import tempfile
import tomllib
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal

import msgspec

from vertebra.build.packaging.plugin import PackagingPlugin
from vertebra.build.packaging.targets import BuildTarget
from vertebra.utils.module_loader import ensure_module, import_optional

__all__ = (
    "ONEFILE_MAGIC",
    "ONEFILE_TRAILER_SIZE",
    "OnefileBuilder",
    "OnefileConfig",
    "OnefileResult",
)

ONEFILE_MAGIC: bytes = b"VACPCK01"
ONEFILE_TRAILER_SIZE: int = 48
_ZSTD_MAGIC: bytes = b"\x28\xb5\x2f\xfd"

_TAURI_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_WINDOWS_RESERVED = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{n}" for n in range(1, 10)), *(f"LPT{n}" for n in range(1, 10))}
)


class OnefileConfig(msgspec.Struct, frozen=True, gc=False):
    """Declarative configuration for programmatic ``vacpack`` single-file and Tauri sidecar builds."""

    project_dir: Path | None = None
    dist_dir: Path | None = None
    target: BuildTarget | None = None
    entrypoint: str = "app:app"
    entry_kind: Literal["auto", "server", "command"] = "auto"
    server_binary: Path | None = None
    server_sha256: str | None = None
    include_agent_skills: bool = False
    profile: str = "release"
    tauri_sidecar: bool = False
    runtime_archive: Path | None = None
    runtime_sha256: str | None = None
    wheels_dir: tuple[Path, ...] = ()
    requirements_lock: Path | None = None
    runtimes: tuple[str, ...] = ()
    runtime_paths: tuple[tuple[str, Path], ...] = ()
    assets_cmd: tuple[str, ...] = ()
    assets_mount: tuple[tuple[Path, str], ...] = ()
    offline: bool = False
    no_pypi: bool = False
    require_hashes: bool = False
    archive: Path | None = None
    directory: Path | None = None
    sign_mode: Literal["auto", "adhoc", "sign", "none"] = "auto"
    sign_identity: str | None = None
    compile_bytecode: Literal["none", "checked-hash", "unchecked-hash"] = "none"
    verify_compat: bool = True
    custom_launcher: Path | None = None
    load_pyproject_vacpack: bool = True
    compression: Literal["gzip", "zstd"] | None = None
    compression_level: int | None = None
    python_size: Literal["full", "standard", "minimal"] | None = None
    lockfile: Path | None = None
    no_lock: bool = False
    extras: tuple[str, ...] = ()
    all_extras: bool = False
    groups: tuple[str, ...] = ()
    cache_dir: Path | None = None
    min_macos_version: str | None = None


class OnefileResult(msgspec.Struct, frozen=True, gc=False):
    """Artifacts, digests, signing status, and warnings produced by :class:`OnefileBuilder`."""

    name: str
    target: BuildTarget
    output_path: Path | None
    output_sha256: str | None
    archive_path: Path | None
    archive_sha256: str | None
    directory_path: Path | None
    signature_path: Path | None
    signed: bool
    warnings: tuple[str, ...]


class OnefileBuilder:
    """Package a Vertebra application or staged distribution into a ``VACPCK01`` native executable."""

    __slots__ = ("_config", "dist_dir", "project_dir", "target")

    def __init__(
        self,
        dist_dir: Path | None = None,
        target: BuildTarget | None = None,
        *,
        project_dir: Path | None = None,
        config: OnefileConfig | None = None,
    ) -> None:
        if config is not None:
            resolved_dist = dist_dir if dist_dir is not None else config.dist_dir
            resolved_project = project_dir if project_dir is not None else config.project_dir
            resolved_target = target or config.target or BuildTarget.detect_host()
            base_cfg = config
        else:
            resolved_dist = dist_dir
            resolved_project = project_dir
            resolved_target = target or BuildTarget.detect_host()
            base_cfg = OnefileConfig(
                project_dir=resolved_project,
                dist_dir=resolved_dist,
                target=resolved_target,
            )

        if resolved_dist is not None and resolved_project is not None:
            msg = "Specify either dist_dir or project_dir, not both"
            raise ValueError(msg)
        if resolved_dist is None and resolved_project is None:
            msg = "OnefileBuilder requires either dist_dir or project_dir"
            raise ValueError(msg)
        if resolved_dist is not None and not resolved_dist.is_dir():
            msg = f"Standalone distribution folder not found: {resolved_dist}"
            raise ValueError(msg)
        if resolved_project is not None and not resolved_project.is_dir():
            msg = f"Project directory not found: {resolved_project}"
            raise ValueError(msg)

        self.dist_dir = resolved_dist
        self.project_dir = resolved_project
        self.target = resolved_target
        self._config = msgspec.structs.replace(
            base_cfg,
            project_dir=resolved_project,
            dist_dir=resolved_dist,
            target=resolved_target,
        )
        _validate_config(self._config)

    @classmethod
    def from_config(cls, config: OnefileConfig) -> "OnefileBuilder":
        """Construct a builder from a :class:`OnefileConfig`."""
        return cls(config=config)

    @classmethod
    def pack_targets(
        cls,
        targets: Sequence[BuildTarget | str],
        config: OnefileConfig,
        *,
        output_dir: Path | None = None,
    ) -> tuple[OnefileResult, ...]:
        """Build standalone executables for multiple targets while sharing ``config.cache_dir``."""
        if not targets:
            msg = "At least one target is required"
            raise ValueError(msg)
        default_py = config.target.python_version if config.target is not None else "3.12"
        unique_targets: list[BuildTarget] = []
        seen: set[BuildTarget] = set()
        for item in targets:
            resolved = item if isinstance(item, BuildTarget) else BuildTarget.resolve(item, python_version=default_py)
            if resolved not in seen:
                seen.add(resolved)
                unique_targets.append(resolved)

        if len(unique_targets) > 1:
            for field_name in ("runtime_archive", "server_binary", "archive", "directory", "custom_launcher"):
                if getattr(config, field_name) is not None:
                    msg = f"Cannot combine multiple targets with {field_name}"
                    raise ValueError(msg)

        if output_dir is not None and (
            (output_dir.is_symlink() and not output_dir.is_dir()) or (output_dir.exists() and not output_dir.is_dir())
        ):
            msg = f"Output path for multi-target builds must be a directory: {output_dir}"
            raise ValueError(msg)

        if config.project_dir is not None and config.dist_dir is not None:
            msg = "Specify either dist_dir or project_dir, not both"
            raise ValueError(msg)
        if config.project_dir is None and config.dist_dir is None:
            msg = "OnefileBuilder requires either dist_dir or project_dir"
            raise ValueError(msg)

        if config.project_dir is not None:
            project_root = config.project_dir.resolve()
            pyproject_data = _read_pyproject(project_root) if project_root.is_dir() else {}
            project_table = pyproject_data.get("project", {}) if isinstance(pyproject_data.get("project"), dict) else {}
            tool_table = pyproject_data.get("tool", {}) if isinstance(pyproject_data.get("tool"), dict) else {}
            raw_vacpack = tool_table.get("vacpack") if config.load_pyproject_vacpack else None
            app_name = _resolve_app_name(
                project_root,
                project_table,
                raw_vacpack if isinstance(raw_vacpack, dict) else {},
            )
            default_dir = project_root / "src-tauri" / "binaries" if config.tauri_sidecar else project_root / "dist"
        else:
            if config.dist_dir is None:
                msg = "OnefileConfig requires either project_dir or dist_dir"
                raise ValueError(msg)
            dist_root = config.dist_dir.resolve()
            app_name = _sanitize_app_name(dist_root.name)
            default_dir = dist_root.parent

        dest_dir = output_dir.resolve() if output_dir is not None else default_dir
        build_plan: list[tuple[OnefileBuilder, Path]] = []
        for target in unique_targets:
            if config.tauri_sidecar:
                filename = cls.tauri_sidecar_filename(app_name, target)
            else:
                suffix = ".exe" if target.os_name == "windows" else ""
                filename = f"{app_name}-{target.rust_triple}{suffix}"
            target_cfg = msgspec.structs.replace(config, target=target)
            build_plan.append((cls.from_config(target_cfg), dest_dir / filename))
        return tuple(builder.pack(dest_path) for builder, dest_path in build_plan)

    def pack(self, output_path: Path | None = None) -> OnefileResult:
        """Assemble a ``VACPCK01`` executable, archive, and/or directory via ``vacpack.Packer``."""
        vacpack_mod = self._load_vacpack()
        cfg = self._config
        vac_target = _resolve_vacpack_target(vacpack_mod, self.target)
        sign_cfg = vacpack_mod.SignConfig(mode=cfg.sign_mode, identity=cfg.sign_identity)
        resolved_output = output_path.resolve() if output_path is not None else None
        resolved_archive = cfg.archive.resolve() if cfg.archive is not None else None
        resolved_directory = cfg.directory.resolve() if cfg.directory is not None else None
        resolved_launcher = cfg.custom_launcher.resolve() if cfg.custom_launcher is not None else None

        try:
            if self.dist_dir is not None:
                dist_root = self.dist_dir.resolve()
                app_name = _sanitize_app_name(dist_root.name)
                merged_runtimes = _merge_runtimes(vacpack_mod, (), cfg.runtimes, cfg.runtime_paths)
                merged_assets = _merge_assets(vacpack_mod, None, cfg.assets_cmd, cfg.assets_mount, dist_root)
                pack_cfg = vacpack_mod.PackConfig(
                    name=app_name,
                    script="__main__.py",
                    target=vac_target,
                    bundle_dir=dist_root,
                    python=vacpack_mod.PythonConfig(version=self.target.python_version),
                    directory=resolved_directory,
                    archive=resolved_archive,
                    output=resolved_output,
                    custom_launcher=resolved_launcher,
                    sign=sign_cfg,
                    verify_compat=cfg.verify_compat,
                    tauri_sidecar=cfg.tauri_sidecar,
                    discover_plugins=False,
                    compile_bytecode=cfg.compile_bytecode,
                    runtimes=merged_runtimes,
                    assets=merged_assets,
                )
                dist_overrides: dict[str, Any] = {}
                if cfg.compression is not None:
                    dist_overrides["compression"] = cfg.compression
                elif resolved_archive is not None and _archive_implies_zstd(resolved_archive):
                    dist_overrides["compression"] = "zstd"
                if cfg.compression_level is not None:
                    dist_overrides["compression_level"] = cfg.compression_level
                if cfg.cache_dir is not None:
                    dist_overrides["cache_dir"] = cfg.cache_dir.resolve()
                if cfg.min_macos_version is not None:
                    dist_overrides["min_macos_version"] = _parse_macos_version(cfg.min_macos_version)
                if dist_overrides:
                    pack_cfg = pack_cfg.with_overrides(**dist_overrides)
                assets_root = dist_root if pack_cfg.assets is not None and pack_cfg.project is None else None
                result = _run_packer(vacpack_mod.Packer(pack_cfg), chdir_root=assets_root)
            else:
                if self.project_dir is None:
                    msg = "OnefileBuilder requires either project_dir or dist_dir"
                    raise ValueError(msg)
                project_root = self.project_dir.resolve()
                pack_cfg, plugin = self._build_project_pack_config(vacpack_mod, vac_target, output_path)
                assets_root = project_root if pack_cfg.assets is not None and pack_cfg.project is None else None
                if assets_root is not None:
                    pack_cfg = _resolve_pack_output_paths(pack_cfg)
                result = _run_packer(vacpack_mod.Packer(pack_cfg, plugins=[plugin]), chdir_root=assets_root)
        except (vacpack_mod.VacpackError, vacpack_mod.VacpackIntegrityError) as exc:
            raise ValueError(str(exc)) from exc

        return OnefileResult(
            name=str(result.name),
            target=self.target,
            output_path=result.output_path,
            output_sha256=result.output_sha256,
            archive_path=result.archive_path,
            archive_sha256=result.archive_sha256,
            directory_path=result.directory_path,
            signature_path=result.signature_path,
            signed=bool(result.signed),
            warnings=tuple(result.warnings),
        )

    def build(self, output_path: Path) -> Path:
        """Build a single-file executable at ``output_path`` and return its resolved path."""
        result = self.pack(output_path)
        built = result.output_path or result.archive_path
        if built is None:
            msg = "Onefile build produced neither an executable nor an archive"
            raise ValueError(msg)
        return built

    @staticmethod
    def tauri_sidecar_filename(project_name: str, target: BuildTarget) -> str:
        """Return Tauri's external binary filename for a safe project basename and canonical target."""
        vacpack_mod = import_optional("vacpack")
        if vacpack_mod is not None:
            vac_target = _resolve_vacpack_target(vacpack_mod, target)
            try:
                return str(vacpack_mod.format_tauri_sidecar_name(project_name, vac_target))
            except vacpack_mod.VacpackError as exc:
                raise ValueError(str(exc)) from exc
        if (
            not _TAURI_NAME.fullmatch(project_name)
            or project_name.endswith(".")
            or project_name.split(".", 1)[0].upper() in _WINDOWS_RESERVED
        ):
            raise ValueError(f"Invalid Tauri sidecar project name: {project_name!r}")
        suffix = ".exe" if target.os_name == "windows" else ""
        return f"{project_name}-{target.rust_triple}{suffix}"

    @classmethod
    def inspect_trailer(cls, binary_path: Path, *, arch: str | None = None) -> dict[str, Any]:
        """Read and verify the ``VACPCK01`` trailer of a onefile executable without buffering it in memory."""
        vacpack_mod = cls._load_vacpack()
        try:
            info = vacpack_mod.TrailerCodec.verify(binary_path, arch=arch)
        except (vacpack_mod.VacpackError, vacpack_mod.VacpackIntegrityError) as exc:
            raise ValueError(str(exc)) from exc
        return {
            "payload_size": info.payload_size,
            "payload_offset": info.payload_offset,
            "sha256": info.sha256,
            "launcher_size": info.launcher_size,
            "config": info.config,
        }

    @classmethod
    def download(
        cls,
        targets: BuildTarget | str | Sequence[BuildTarget | str] | None = None,
        *,
        python_version: str = "3.12",
        python_size: Literal["full", "standard", "minimal"] | None = None,
        cache_dir: Path | None = None,
        include_launchers: bool = True,
        include_python: bool = True,
        refresh: bool = False,
        runtimes: Sequence[str] = (),
    ) -> tuple[Any, ...]:
        """Prefetch Python runtimes, companion runtimes, and native launchers for one or more targets."""
        if targets is None:
            resolved_targets: tuple[BuildTarget, ...] = (BuildTarget.detect_host(python_version=python_version),)
        elif isinstance(targets, BuildTarget):
            resolved_targets = (targets,)
        elif isinstance(targets, str):
            resolved_targets = (BuildTarget.resolve(targets, python_version=python_version),)
        else:
            if not targets:
                msg = "At least one target is required"
                raise ValueError(msg)
            resolved_targets = tuple(
                item if isinstance(item, BuildTarget) else BuildTarget.resolve(item, python_version=python_version)
                for item in targets
            )

        expanded_targets: dict[BuildTarget, None] = {}
        for target in resolved_targets:
            for component in target.expand():
                expanded_targets[component] = None

        _validate_runtime_names(tuple(runtimes), ())
        vacpack_mod = cls._load_vacpack()
        runtime_configs = tuple(vacpack_mod.RuntimeConfig(name=name.strip()) for name in runtimes)
        resolved_cache = cache_dir.resolve() if cache_dir is not None else None
        results: list[Any] = []
        try:
            for target in expanded_targets:
                pack_cfg = vacpack_mod.PackConfig(
                    name="vertebra-prefetch",
                    script="__main__.py",
                    target=vacpack_mod.resolve_target(target.rust_triple),
                    output=Path("vertebra-prefetch") if include_launchers else None,
                    directory=None if include_launchers else Path("vertebra-prefetch"),
                    python=vacpack_mod.PythonConfig(
                        version=target.python_version,
                        size=python_size or "standard",
                        refresh=refresh,
                    ),
                    runtimes=runtime_configs,
                    cache_dir=resolved_cache,
                    discover_plugins=False,
                )
                results.append(vacpack_mod.Packer(pack_cfg).download(include_python=include_python))
        except (vacpack_mod.VacpackError, vacpack_mod.VacpackIntegrityError) as exc:
            raise ValueError(str(exc)) from exc
        return tuple(results)

    @classmethod
    def extract_to(cls, binary_path: Path, destination: Path, *, arch: str | None = None) -> Path:
        """Verify the ``VACPCK01`` trailer and extract the embedded bundle safely into ``destination``."""
        vacpack_mod = cls._load_vacpack()
        dest_root = destination.resolve()
        dest_root.mkdir(parents=True, exist_ok=True)
        try:
            with tempfile.TemporaryDirectory(prefix="vertebra-extract-") as tmp:
                raw_payload = Path(tmp) / "payload.bin"
                info = vacpack_mod.TrailerCodec.extract_archive(binary_path, raw_payload, arch=arch)
                with raw_payload.open("rb") as stream:
                    magic = stream.read(4)
                archive_tmp = Path(tmp) / ("payload.tar.zst" if magic == _ZSTD_MAGIC else "payload.tar.gz")
                raw_payload.replace(archive_tmp)
                raw_dir = Path(tmp) / "unpacked"
                vacpack_mod.ArchiveExtractor.extract(archive_tmp, raw_dir)
                app_root = raw_dir / info.config.app_name
                source_root = app_root if app_root.is_dir() else raw_dir
                _copy_extracted_tree(source_root, dest_root)
        except (vacpack_mod.VacpackError, vacpack_mod.VacpackIntegrityError) as exc:
            raise ValueError(str(exc)) from exc
        return dest_root

    @classmethod
    def verify_signature(cls, binary_path: Path, target: BuildTarget | None = None) -> Any:
        """Verify the native or detached signature attached to ``binary_path``."""
        vacpack_mod = cls._load_vacpack()
        vac_target = _resolve_vacpack_target(vacpack_mod, target) if target is not None else None
        try:
            return vacpack_mod.ArtifactSigner.verify(binary_path, target=vac_target)
        except (vacpack_mod.VacpackError, vacpack_mod.VacpackIntegrityError) as exc:
            raise ValueError(str(exc)) from exc

    @staticmethod
    def _load_vacpack() -> Any:
        return ensure_module("vacpack", package="vertebra-server[pack]", extra="pack")

    def _build_project_pack_config(
        self,
        vacpack_mod: Any,
        vac_target: Any,
        output_path: Path | None,
    ) -> tuple[Any, PackagingPlugin]:
        if self.project_dir is None:
            msg = "OnefileBuilder requires project_dir to build a project pack config"
            raise ValueError(msg)
        project_root = self.project_dir.resolve()
        cfg = self._config
        pyproject_data = _read_pyproject(project_root)
        project_table = pyproject_data.get("project", {}) if isinstance(pyproject_data.get("project"), dict) else {}
        tool_table = pyproject_data.get("tool", {}) if isinstance(pyproject_data.get("tool"), dict) else {}
        raw_vacpack = tool_table.get("vacpack") if cfg.load_pyproject_vacpack else None

        app_name = _resolve_app_name(project_root, project_table, raw_vacpack if isinstance(raw_vacpack, dict) else {})
        has_build_system = isinstance(pyproject_data.get("build-system"), dict)

        if isinstance(raw_vacpack, dict) and raw_vacpack:
            merged_raw = dict(raw_vacpack)
            if not any(merged_raw.get(key) for key in ("entry_point", "module", "script", "command")):
                merged_raw["script"] = "__main__.py"
            base_cfg = vacpack_mod.PackConfig.from_mapping(
                merged_raw,
                base_dir=project_root,
                project=project_table,
            )
        else:
            base_cfg = vacpack_mod.PackConfig(
                name=app_name,
                script="__main__.py",
                target=vac_target,
                python=vacpack_mod.PythonConfig(version=self.target.python_version),
                discover_plugins=False,
            )

        wheels_dir = tuple(path.resolve() for path in cfg.wheels_dir) if cfg.wheels_dir else base_cfg.wheels_dir
        requirements = cfg.requirements_lock.resolve() if cfg.requirements_lock is not None else base_cfg.requirements
        effective_lockfile = (
            cfg.lockfile.resolve() if cfg.lockfile is not None else (None if cfg.no_lock else base_cfg.lockfile)
        )
        packages: tuple[str, ...] = base_cfg.packages
        project_arg: Path | None = project_root if has_build_system else None
        if (
            base_cfg.bundle_dir is None
            and not has_build_system
            and requirements is None
            and effective_lockfile is None
            and not packages
        ):
            raw_deps = project_table.get("dependencies", [])
            if isinstance(raw_deps, list):
                packages = tuple(str(dep).strip() for dep in raw_deps if isinstance(dep, str) and dep.strip())

        python_cfg = self._resolve_python_config(base_cfg)
        needs_default_python = (
            base_cfg.bundle_dir is None
            and python_cfg.path is None
            and python_cfg.url is None
            and project_arg is None
            and base_cfg.project is None
            and base_cfg.wheel is None
            and requirements is None
            and effective_lockfile is None
            and not packages
        )
        if needs_default_python and not self.target.is_universal:
            pin = vacpack_mod.resolve_pbs_pin(vac_target, self.target.python_version)
            python_cfg = dataclasses.replace(python_cfg, url=pin.url, sha256=pin.sha256)

        sign_updates: dict[str, Any] = {}
        if cfg.sign_mode != "auto":
            sign_updates["mode"] = cfg.sign_mode
        if cfg.sign_identity is not None:
            sign_updates["identity"] = cfg.sign_identity
        effective_sign = dataclasses.replace(base_cfg.sign, **sign_updates) if sign_updates else base_cfg.sign

        python_path = list(base_cfg.python_path)
        if not has_build_system and "app" not in python_path:
            python_path.append("app")

        merged_runtimes = _merge_runtimes(vacpack_mod, base_cfg.runtimes, cfg.runtimes, cfg.runtime_paths)
        merged_assets = _merge_assets(vacpack_mod, base_cfg.assets, cfg.assets_cmd, cfg.assets_mount, project_root)

        overrides: dict[str, Any] = {
            "name": app_name,
            "target": vac_target,
            "requirements": requirements,
            "packages": packages,
            "python": python_cfg,
            "runtimes": merged_runtimes,
            "assets": merged_assets,
            "directory": cfg.directory or base_cfg.directory,
            "archive": cfg.archive or base_cfg.archive,
            "output": output_path or base_cfg.output,
            "custom_launcher": cfg.custom_launcher or base_cfg.custom_launcher,
            "python_path": tuple(python_path),
            "sign": effective_sign,
            "verify_compat": False if not cfg.verify_compat else base_cfg.verify_compat,
            "tauri_sidecar": cfg.tauri_sidecar or bool(base_cfg.tauri_sidecar),
            "discover_plugins": False,
            "wheels_dir": wheels_dir,
            "offline": cfg.offline or bool(base_cfg.offline),
            "no_pypi": cfg.no_pypi or bool(base_cfg.no_pypi),
            "require_hashes": cfg.require_hashes or bool(base_cfg.require_hashes),
            "compile_bytecode": base_cfg.compile_bytecode if cfg.compile_bytecode == "none" else cfg.compile_bytecode,
        }
        if base_cfg.bundle_dir is None and (project_arg is not None or base_cfg.project is None):
            overrides["project"] = project_arg
        if cfg.lockfile is not None:
            overrides["lockfile"] = cfg.lockfile.resolve()
            overrides["no_lock"] = False
        elif cfg.no_lock:
            overrides["no_lock"] = True
            overrides["lockfile"] = None
        if cfg.extras:
            overrides["extras"] = cfg.extras
            overrides["all_extras"] = False
        elif cfg.all_extras:
            overrides["all_extras"] = True
            overrides["extras"] = ()
        if cfg.groups:
            overrides["groups"] = cfg.groups
        effective_archive = cfg.archive or base_cfg.archive
        if cfg.compression is not None:
            overrides["compression"] = cfg.compression
            if cfg.compression_level is None and cfg.compression != base_cfg.compression:
                overrides["compression_level"] = None
        elif (
            effective_archive is not None
            and _archive_implies_zstd(effective_archive)
            and not (isinstance(raw_vacpack, dict) and "compression" in raw_vacpack)
        ):
            overrides["compression"] = "zstd"
            if cfg.compression_level is None and base_cfg.compression != "zstd":
                overrides["compression_level"] = None
        if cfg.compression_level is not None:
            overrides["compression_level"] = cfg.compression_level
        if cfg.cache_dir is not None:
            overrides["cache_dir"] = cfg.cache_dir.resolve()
        if cfg.min_macos_version is not None:
            overrides["min_macos_version"] = _parse_macos_version(cfg.min_macos_version)

        pack_cfg = base_cfg.with_overrides(**overrides)
        plugin = PackagingPlugin(
            project_dir=project_root,
            entrypoint=cfg.entrypoint,
            entry_kind=cfg.entry_kind,
            server_binary=cfg.server_binary.resolve() if cfg.server_binary is not None else None,
            server_sha256=cfg.server_sha256,
            include_agent_skills=cfg.include_agent_skills,
            profile=cfg.profile,
            stage_target_python=needs_default_python and self.target.is_universal,
        )
        return pack_cfg, plugin

    def _resolve_python_config(self, base_cfg: Any) -> Any:
        cfg = self._config
        updates: dict[str, Any] = {"version": self.target.python_version}
        if cfg.runtime_archive is not None:
            updates["path"] = cfg.runtime_archive.resolve()
            updates["sha256"] = cfg.runtime_sha256
            updates["url"] = None
        if cfg.python_size is not None:
            updates["size"] = cfg.python_size
        return dataclasses.replace(base_cfg.python, **updates)


def _archive_implies_zstd(path: Path) -> bool:
    lower = path.name.lower()
    return lower.endswith((".tar.zst", ".tzst"))


def _validate_config(cfg: OnefileConfig) -> None:
    if cfg.lockfile is not None and cfg.no_lock:
        msg = "Cannot combine lockfile and no_lock"
        raise ValueError(msg)
    if bool(cfg.extras) and cfg.all_extras:
        msg = "Cannot combine extras and all_extras"
        raise ValueError(msg)
    if cfg.compression_level is not None:
        if isinstance(cfg.compression_level, bool):
            msg = "compression_level must be an integer, not bool"
            raise ValueError(msg)
        if cfg.compression == "gzip":
            if not 1 <= cfg.compression_level <= 9:
                msg = "gzip compression_level must be between 1 and 9"
                raise ValueError(msg)
        elif not 1 <= cfg.compression_level <= 19:
            msg = "compression_level must be between 1 and 19"
            raise ValueError(msg)
    if cfg.min_macos_version is not None:
        _parse_macos_version(cfg.min_macos_version)
    if cfg.target is not None and cfg.target.is_universal:
        _validate_universal_config(cfg)
    for wheel_dir in cfg.wheels_dir:
        if not wheel_dir.is_dir():
            msg = f"Wheels directory not found: {wheel_dir}"
            raise ValueError(msg)
    _validate_runtime_names(cfg.runtimes, cfg.runtime_paths)
    for name, runtime_path in cfg.runtime_paths:
        if not runtime_path.exists():
            msg = f"Runtime path not found for {name.strip()!r}: {runtime_path}"
            raise ValueError(msg)
    for command in cfg.assets_cmd:
        if not command.strip():
            msg = "Asset build command must not be empty"
            raise ValueError(msg)
        parts = shlex.split(command)
        if not parts or not parts[0].strip():
            msg = "Asset build command must not be empty"
            raise ValueError(msg)
    for _src, dest in cfg.assets_mount:
        _validate_asset_mount_dest(dest)


def _resolve_vacpack_target(vacpack_mod: Any, target: BuildTarget) -> Any:
    if target.is_universal:
        return vacpack_mod.TargetSpec.universal_darwin()
    return vacpack_mod.resolve_target(target.rust_triple)


def _validate_universal_config(cfg: OnefileConfig) -> None:
    if cfg.entry_kind == "auto":
        msg = (
            "Universal macOS target requires an explicit entry_kind ('server' or 'command') "
            "so both architectures use the same bootstrap"
        )
        raise ValueError(msg)
    if cfg.dist_dir is not None:
        msg = "Universal macOS target does not support dist_dir; package from project_dir"
        raise ValueError(msg)
    for field_name in ("runtime_archive", "server_binary", "archive", "directory", "custom_launcher"):
        if getattr(cfg, field_name) is not None:
            msg = f"Universal macOS target does not support {field_name}; build darwin-arm64 and darwin-x64 separately"
            raise ValueError(msg)


def _validate_runtime_names(
    runtimes: tuple[str, ...],
    runtime_paths: tuple[tuple[str, Path], ...],
) -> None:
    seen: set[str] = set()
    for name in runtimes:
        cleaned = name.strip()
        if not cleaned:
            msg = "Runtime name must not be empty"
            raise ValueError(msg)
        key = cleaned.lower()
        if key in seen:
            msg = f"Duplicate runtime specification: {cleaned!r}"
            raise ValueError(msg)
        seen.add(key)
    for name, _path in runtime_paths:
        cleaned = name.strip()
        if not cleaned:
            msg = "Runtime name must not be empty"
            raise ValueError(msg)
        key = cleaned.lower()
        if key in seen:
            msg = f"Duplicate runtime specification: {cleaned!r}"
            raise ValueError(msg)
        seen.add(key)


def _validate_asset_mount_dest(dest: str) -> None:
    normalized = dest.strip().replace("\\", "/")
    if not normalized or normalized.startswith("/") or "\x00" in normalized:
        msg = f"Invalid asset mount destination: {dest!r}"
        raise ValueError(msg)
    parts = [part for part in normalized.split("/") if part not in {"", "."}]
    if not parts or any(part == ".." or ":" in part for part in parts):
        msg = f"Asset mount destination escapes bundle directory: {dest!r}"
        raise ValueError(msg)


def _merge_runtimes(
    vacpack_mod: Any,
    base_runtimes: Sequence[Any],
    runtimes: tuple[str, ...],
    runtime_paths: tuple[tuple[str, Path], ...],
) -> tuple[Any, ...]:
    merged: dict[str, Any] = {str(item.name).strip().lower(): item for item in base_runtimes}
    for name in runtimes:
        cleaned = name.strip()
        merged[cleaned.lower()] = vacpack_mod.RuntimeConfig(name=cleaned)
    for name, path in runtime_paths:
        cleaned = name.strip()
        merged[cleaned.lower()] = vacpack_mod.RuntimeConfig(name=cleaned, path=path.resolve())
    return tuple(merged.values())


def _merge_assets(
    vacpack_mod: Any,
    base_assets: Any,
    assets_cmd: tuple[str, ...],
    assets_mount: tuple[tuple[Path, str], ...],
    assets_root: Path,
) -> Any:
    if base_assets is None and not assets_cmd and not assets_mount:
        return None
    base_cmds = tuple(base_assets.build_commands) if base_assets is not None else ()
    extra_cmds = tuple(tuple(shlex.split(cmd)) for cmd in assets_cmd)
    base_mounts = tuple(base_assets.mounts) if base_assets is not None else ()
    extra_mounts = tuple(
        (src if src.is_absolute() else (assets_root / src), dest.strip()) for src, dest in assets_mount
    )
    cwd = base_assets.cwd if base_assets is not None and base_assets.cwd is not None else assets_root
    exclude_patterns = tuple(base_assets.exclude_patterns) if base_assets is not None else ("*.map", "hot", ".vite/hot")
    return vacpack_mod.AssetConfig(
        build_commands=base_cmds + extra_cmds,
        cwd=cwd,
        mounts=base_mounts + extra_mounts,
        exclude_patterns=exclude_patterns,
    )


def _resolve_pack_output_paths(pack_cfg: Any) -> Any:
    updates: dict[str, Any] = {}
    for attr in ("output", "archive", "directory", "custom_launcher"):
        value = getattr(pack_cfg, attr, None)
        if value is not None:
            path = Path(value)
            if not path.is_absolute():
                updates[attr] = path.resolve()
    return pack_cfg.with_overrides(**updates) if updates else pack_cfg


def _run_packer(packer: Any, *, chdir_root: Path | None) -> Any:
    if chdir_root is None or Path.cwd().resolve() == chdir_root:
        return packer.run()
    with contextlib.chdir(chdir_root):
        return packer.run()


def _parse_macos_version(value: str) -> tuple[int, int]:
    parts = value.strip().split(".")
    if len(parts) == 2 and all(part.isascii() and part.isdigit() for part in parts):
        return (int(parts[0]), int(parts[1]))
    msg = f"Invalid min_macos_version: {value!r} (expected 'MAJOR.MINOR' such as '13.0')"
    raise ValueError(msg)


def _read_pyproject(project_root: Path) -> dict[str, Any]:
    pyproject = project_root / "pyproject.toml"
    if not pyproject.is_file():
        return {}
    with pyproject.open("rb") as stream:
        return tomllib.load(stream)


def _resolve_app_name(
    project_root: Path,
    project_table: dict[str, Any],
    vacpack_table: dict[str, Any],
) -> str:
    for candidate in (vacpack_table.get("name"), project_table.get("name")):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return _sanitize_app_name(project_root.name)


def _sanitize_app_name(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip("-")
    return cleaned or "app"


def _copy_extracted_tree(source: Path, destination: Path) -> None:
    for item in sorted(source.iterdir()):
        dest = destination / item.name
        if item.is_symlink():
            if dest.exists() or dest.is_symlink():
                dest.unlink()
            dest.symlink_to(item.readlink())
        elif item.is_dir():
            shutil.copytree(item, dest, symlinks=True, dirs_exist_ok=True)
        else:
            shutil.copy2(item, dest)
