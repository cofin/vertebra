"""Programmatic single-file executable and Tauri sidecar builder backed by ``vacpack``."""

import re
import shutil
import tempfile
import tomllib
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
    wheelhouse: Path | None = None
    requirements_lock: Path | None = None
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
        self._config = OnefileConfig(
            project_dir=resolved_project,
            dist_dir=resolved_dist,
            target=resolved_target,
            entrypoint=base_cfg.entrypoint,
            entry_kind=base_cfg.entry_kind,
            server_binary=base_cfg.server_binary,
            server_sha256=base_cfg.server_sha256,
            include_agent_skills=base_cfg.include_agent_skills,
            profile=base_cfg.profile,
            tauri_sidecar=base_cfg.tauri_sidecar,
            runtime_archive=base_cfg.runtime_archive,
            runtime_sha256=base_cfg.runtime_sha256,
            wheelhouse=base_cfg.wheelhouse,
            requirements_lock=base_cfg.requirements_lock,
            offline=base_cfg.offline,
            no_pypi=base_cfg.no_pypi,
            require_hashes=base_cfg.require_hashes,
            archive=base_cfg.archive,
            directory=base_cfg.directory,
            sign_mode=base_cfg.sign_mode,
            sign_identity=base_cfg.sign_identity,
            compile_bytecode=base_cfg.compile_bytecode,
            verify_compat=base_cfg.verify_compat,
            custom_launcher=base_cfg.custom_launcher,
            load_pyproject_vacpack=base_cfg.load_pyproject_vacpack,
        )

    @classmethod
    def from_config(cls, config: OnefileConfig) -> "OnefileBuilder":
        """Construct a builder from a :class:`OnefileConfig`."""
        return cls(config=config)

    @staticmethod
    def _load_vacpack() -> Any:
        return ensure_module("vacpack", package="vertebra-server[pack]", extra="pack")

    def pack(self, output_path: Path | None = None) -> OnefileResult:
        """Assemble a ``VACPCK01`` executable, archive, and/or directory via ``vacpack.Packer``."""
        vacpack_mod = self._load_vacpack()
        cfg = self._config
        vac_target = vacpack_mod.resolve_target(self.target.rust_triple)
        sign_cfg = vacpack_mod.SignConfig(mode=cfg.sign_mode, identity=cfg.sign_identity)

        try:
            if self.dist_dir is not None:
                app_name = _sanitize_app_name(self.dist_dir.resolve().name)
                pack_cfg = vacpack_mod.PackConfig(
                    name=app_name,
                    script="__main__.py",
                    target=vac_target,
                    bundle_dir=self.dist_dir.resolve(),
                    python=vacpack_mod.PythonConfig(version=self.target.python_version),
                    directory=cfg.directory,
                    archive=cfg.archive,
                    output=output_path,
                    custom_launcher=cfg.custom_launcher,
                    sign=sign_cfg,
                    verify_compat=cfg.verify_compat,
                    tauri_sidecar=cfg.tauri_sidecar,
                    discover_plugins=False,
                    compile_bytecode=cfg.compile_bytecode,
                )
                result = vacpack_mod.Packer(pack_cfg).run()
            else:
                assert self.project_dir is not None
                pack_cfg, plugin = self._build_project_pack_config(vacpack_mod, vac_target, sign_cfg, output_path)
                result = vacpack_mod.Packer(pack_cfg, plugins=[plugin]).run()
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
            vac_target = vacpack_mod.resolve_target(target.rust_triple)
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
    def inspect_trailer(cls, binary_path: Path) -> dict[str, Any]:
        """Read and verify the ``VACPCK01`` trailer of a onefile executable without buffering it in memory."""
        vacpack_mod = cls._load_vacpack()
        try:
            info = vacpack_mod.TrailerCodec.verify(binary_path)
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
    def extract_to(cls, binary_path: Path, destination: Path) -> Path:
        """Verify the ``VACPCK01`` trailer and extract the embedded bundle safely into ``destination``."""
        vacpack_mod = cls._load_vacpack()
        dest_root = destination.resolve()
        dest_root.mkdir(parents=True, exist_ok=True)
        try:
            with tempfile.TemporaryDirectory(prefix="vertebra-extract-") as tmp:
                archive_tmp = Path(tmp) / "payload.tar.gz"
                info = vacpack_mod.TrailerCodec.extract_archive(binary_path, archive_tmp)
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
        vac_target = vacpack_mod.resolve_target(target.rust_triple) if target is not None else None
        try:
            return vacpack_mod.ArtifactSigner.verify(binary_path, target=vac_target)
        except (vacpack_mod.VacpackError, vacpack_mod.VacpackIntegrityError) as exc:
            raise ValueError(str(exc)) from exc

    def _build_project_pack_config(
        self,
        vacpack_mod: Any,
        vac_target: Any,
        sign_cfg: Any,
        output_path: Path | None,
    ) -> tuple[Any, PackagingPlugin]:
        assert self.project_dir is not None
        project_root = self.project_dir.resolve()
        cfg = self._config
        pyproject_data = _read_pyproject(project_root)
        project_table = pyproject_data.get("project", {}) if isinstance(pyproject_data.get("project"), dict) else {}
        tool_table = pyproject_data.get("tool", {}) if isinstance(pyproject_data.get("tool"), dict) else {}
        raw_vacpack = tool_table.get("vacpack") if cfg.load_pyproject_vacpack else None

        app_name = _resolve_app_name(project_root, project_table, raw_vacpack if isinstance(raw_vacpack, dict) else {})
        has_build_system = isinstance(pyproject_data.get("build-system"), dict)

        base_cfg: Any = None
        if isinstance(raw_vacpack, dict) and raw_vacpack:
            merged_raw = dict(raw_vacpack)
            if not any(merged_raw.get(key) for key in ("entry_point", "module", "script", "command")):
                merged_raw["script"] = "__main__.py"
            base_cfg = vacpack_mod.PackConfig.from_mapping(
                merged_raw,
                base_dir=project_root,
                project=project_table,
            )

        python_cfg = self._resolve_python_config(vacpack_mod, vac_target, base_cfg)
        wheels_dir = (
            (cfg.wheelhouse.resolve(),)
            if cfg.wheelhouse is not None
            else (base_cfg.wheels_dir if base_cfg is not None else ())
        )
        requirements = (
            cfg.requirements_lock.resolve()
            if cfg.requirements_lock is not None
            else (base_cfg.requirements if base_cfg is not None else None)
        )
        packages: tuple[str, ...] = base_cfg.packages if base_cfg is not None else ()
        project_arg: Path | None = project_root if has_build_system else None
        if not has_build_system and requirements is None and not packages:
            raw_deps = project_table.get("dependencies", [])
            if isinstance(raw_deps, list):
                packages = tuple(str(dep).strip() for dep in raw_deps if isinstance(dep, str) and dep.strip())

        if (
            python_cfg.path is None
            and python_cfg.url is None
            and project_arg is None
            and requirements is None
            and not packages
        ):
            pin = vacpack_mod.resolve_pbs_pin(vac_target, self.target.python_version)
            python_cfg = vacpack_mod.PythonConfig(
                version=self.target.python_version,
                url=pin.url,
                sha256=pin.sha256,
                cache_dir=python_cfg.cache_dir,
                refresh=python_cfg.refresh,
            )

        effective_sign = sign_cfg
        if base_cfg is not None and cfg.sign_mode == "auto" and cfg.sign_identity is None:
            effective_sign = base_cfg.sign
        effective_bytecode = (
            base_cfg.compile_bytecode
            if base_cfg is not None and cfg.compile_bytecode == "none"
            else cfg.compile_bytecode
        )
        effective_offline = cfg.offline or (bool(base_cfg.offline) if base_cfg is not None else False)
        effective_no_pypi = cfg.no_pypi or (bool(base_cfg.no_pypi) if base_cfg is not None else False)
        effective_require_hashes = cfg.require_hashes or (
            bool(base_cfg.require_hashes) if base_cfg is not None else False
        )
        effective_verify_compat = (
            cfg.verify_compat if not cfg.verify_compat else (base_cfg.verify_compat if base_cfg is not None else True)
        )

        entry_kwargs: dict[str, Any] = {}
        if base_cfg is not None and (base_cfg.entry_point or base_cfg.module or base_cfg.command):
            if base_cfg.entry_point:
                entry_kwargs["entry_point"] = base_cfg.entry_point
            elif base_cfg.module:
                entry_kwargs["module"] = base_cfg.module
            else:
                entry_kwargs["command"] = base_cfg.command
        else:
            entry_kwargs["script"] = base_cfg.script if (base_cfg is not None and base_cfg.script) else "__main__.py"

        python_path = list(base_cfg.python_path) if base_cfg is not None else []
        if not has_build_system and "app" not in python_path:
            python_path.append("app")

        pack_cfg = vacpack_mod.PackConfig(
            name=app_name,
            **entry_kwargs,
            target=vac_target,
            project=project_arg,
            wheel=base_cfg.wheel if base_cfg is not None else None,
            requirements=requirements,
            packages=packages,
            python=python_cfg,
            assets=base_cfg.assets if base_cfg is not None else None,
            runtimes=base_cfg.runtimes if base_cfg is not None else (),
            directory=cfg.directory or (base_cfg.directory if base_cfg is not None else None),
            archive=cfg.archive or (base_cfg.archive if base_cfg is not None else None),
            output=output_path or (base_cfg.output if base_cfg is not None else None),
            custom_launcher=cfg.custom_launcher or (base_cfg.custom_launcher if base_cfg is not None else None),
            env_prefix=base_cfg.env_prefix if base_cfg is not None else "",
            extra_env=base_cfg.extra_env if base_cfg is not None else (),
            path_prepend=base_cfg.path_prepend if base_cfg is not None else (),
            working_dir=base_cfg.working_dir if base_cfg is not None else "",
            python_path=tuple(python_path),
            sign=effective_sign,
            verify_compat=effective_verify_compat,
            tauri_sidecar=cfg.tauri_sidecar or (bool(base_cfg.tauri_sidecar) if base_cfg is not None else False),
            discover_plugins=False,
            allow_source=base_cfg.allow_source if base_cfg is not None else False,
            wheels_dir=wheels_dir,
            offline=effective_offline,
            no_pypi=effective_no_pypi,
            require_hashes=effective_require_hashes,
            compile_bytecode=effective_bytecode,
            index_url=base_cfg.index_url if base_cfg is not None else None,
            extra_index_urls=base_cfg.extra_index_urls if base_cfg is not None else (),
            wheel_platform=base_cfg.wheel_platform if base_cfg is not None else None,
            max_glibc=base_cfg.max_glibc if base_cfg is not None else None,
            target_overrides=base_cfg.target_overrides if base_cfg is not None else (),
        )
        plugin = PackagingPlugin(
            project_dir=project_root,
            entrypoint=cfg.entrypoint,
            entry_kind=cfg.entry_kind,
            server_binary=cfg.server_binary,
            server_sha256=cfg.server_sha256,
            include_agent_skills=cfg.include_agent_skills,
            profile=cfg.profile,
        )
        return pack_cfg, plugin

    def _resolve_python_config(self, vacpack_mod: Any, vac_target: Any, base_cfg: Any) -> Any:
        _ = vac_target
        cfg = self._config
        if cfg.runtime_archive is not None:
            return vacpack_mod.PythonConfig(
                version=self.target.python_version,
                path=cfg.runtime_archive.resolve(),
                sha256=cfg.runtime_sha256,
            )
        if base_cfg is not None:
            return vacpack_mod.PythonConfig(
                version=self.target.python_version,
                path=base_cfg.python.path,
                url=base_cfg.python.url,
                sha256=base_cfg.python.sha256,
                cache_dir=base_cfg.python.cache_dir,
                refresh=base_cfg.python.refresh,
            )
        return vacpack_mod.PythonConfig(version=self.target.python_version)


def _read_pyproject(project_root: Path) -> dict[str, Any]:
    pyproject = project_root / "pyproject.toml"
    if not pyproject.is_file():
        return {}
    with pyproject.open("rb") as stream:
        parsed = tomllib.load(stream)
    return parsed if isinstance(parsed, dict) else {}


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
