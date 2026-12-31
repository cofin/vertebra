"""Native npm dependency installation orchestration and import-map synchronization."""

from pathlib import Path
from typing import TYPE_CHECKING

from vertebra.build.config import BuildConfig, JsConfig
from vertebra.build.import_map import ImportMapGenerator
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.build._native import NpmInstallResult

__all__ = (
    "collect_js_dependencies",
    "install_js_dependencies",
)

_DEFAULT_NPM_REGISTRY = "https://registry.npmjs.org"


def collect_js_dependencies(
    project_dir: Path,
    *,
    js_config: JsConfig | None = None,
    build_config: BuildConfig | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Collect production and dev npm dependency maps from ``package.json`` and ``[tool.vertebra.js]``.

    Specifiers declared in ``[tool.vertebra.js]`` / ``[tool.vtb.js]`` override matching entries in
    ``package.json``. Local wheel-managed ``@vertebra/client`` references are excluded from registry
    resolution.

    Args:
        project_dir: Project root directory.
        js_config: Optional pre-loaded ``JsConfig`` avoiding a second ``pyproject.toml`` read.
        build_config: Optional pre-loaded ``BuildConfig`` avoiding a second ``pyproject.toml`` read.

    Returns:
        Tuple of ``(dependencies, dev_dependencies)`` dictionaries mapping package name to semver range.
    """
    root = project_dir.resolve()
    build_cfg = build_config if build_config is not None else BuildConfig.load(root)
    frontend_root = build_cfg.resolve_frontend_root(root)
    deps: dict[str, str] = {}
    dev_deps: dict[str, str] = {}

    package_json = frontend_root / "package.json"
    if package_json.is_file():
        raw = decode_json(package_json.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            _merge_package_json_section(raw.get("dependencies"), deps)
            _merge_package_json_section(raw.get("devDependencies"), dev_deps)

    cfg = js_config if js_config is not None else build_cfg.js
    for spec in cfg.dependencies:
        name, version = ImportMapGenerator.parse_spec(spec.strip())
        if name and not _is_local_client_spec(name, version):
            deps[name] = version or "*"
    for spec in cfg.dev_dependencies:
        name, version = ImportMapGenerator.parse_spec(spec.strip())
        if name and not _is_local_client_spec(name, version):
            dev_deps[name] = version or "*"

    return deps, dev_deps


def install_js_dependencies(
    project_dir: Path,
    *,
    frozen: bool = False,
    offline: bool = False,
    registry_url: str | None = None,
    include_dev: bool = True,
    lockfile_path: Path | None = None,
    cache_dir: Path | None = None,
) -> "NpmInstallResult | None":
    """Install declared JavaScript dependencies natively, update import map, and sync ``@vertebra/client``.

    Projects with no declared npm dependencies take a zero-dependency fast path that syncs the
    wheel-bundled ``@vertebra/client`` SDK and writes ``.vertebra/import_map.json`` without
    touching the network or requiring a lockfile.

    Args:
        project_dir: Project root directory.
        frozen: Require an existing lockfile that satisfies all declared dependencies.
        offline: Disallow network access and resolve exclusively from lockfile and local cache.
        registry_url: Optional npm registry base URL override.
        include_dev: Whether to install ``dev_dependencies`` alongside ``dependencies``.
        lockfile_path: Optional explicit lockfile path override.
        cache_dir: Optional content-addressed tarball cache directory override.

    Returns:
        ``NpmInstallResult`` from ``vertebra.build._native.install_npm_packages``, or ``None`` on the
        zero-dependency fast path.
    """
    root = project_dir.resolve()
    config = BuildConfig.load(root)
    frontend_root = config.resolve_frontend_root(root)
    deps, dev_deps = collect_js_dependencies(root, js_config=config.js, build_config=config)
    vertebra_dir = root / ".vertebra"

    has_npm_deps = bool(deps) or (include_dev and bool(dev_deps))
    if not has_npm_deps:
        ImportMapGenerator.write(config.js, vertebra_dir, include_dev=include_dev, include_client=True)
        ImportMapGenerator.sync_wheel_client(vertebra_dir)
        return None

    bundler_mod = ensure_module("vertebra.build._native", package="vertebra-core[bundler]", extra="bundler")
    npm_config = bundler_mod.NpmInstallConfig(
        project_dir=str(frontend_root),
        dependencies=deps,
        dev_dependencies=dev_deps,
        registry_url=registry_url or _DEFAULT_NPM_REGISTRY,
        cache_dir=str(cache_dir) if cache_dir is not None else None,
        lockfile_path=str(lockfile_path) if lockfile_path is not None else None,
        frozen=frozen,
        offline=offline,
        include_dev=include_dev,
    )
    result: NpmInstallResult = bundler_mod.install_npm_packages(npm_config)

    merged_js = JsConfig(
        dependencies=tuple(f"{name}@{version}" for name, version in sorted(deps.items())),
        dev_dependencies=tuple(f"{name}@{version}" for name, version in sorted(dev_deps.items())),
        tsconfig=config.js.tsconfig,
        tsgo_version=config.js.tsgo_version,
    )
    ImportMapGenerator.write(merged_js, vertebra_dir, include_dev=include_dev, include_client=True)
    ImportMapGenerator.sync_wheel_client(vertebra_dir)
    return result


def _merge_package_json_section(raw_section: object, target: dict[str, str]) -> None:
    """Merge a ``package.json`` dependency mapping into *target*."""
    if not isinstance(raw_section, dict):
        return
    for name, version in raw_section.items():
        if not isinstance(name, str) or not isinstance(version, str):
            continue
        clean_name = name.strip()
        clean_version = version.strip()
        if not clean_name or _is_local_client_spec(clean_name, clean_version):
            continue
        target[clean_name] = clean_version or "*"


def _is_local_client_spec(name: str, version: str) -> bool:
    """Return True when *name* refers to the local wheel-bundled ``@vertebra/client`` package."""
    return name == "@vertebra/client" and (not version or version.startswith(("file:", "workspace:", "link:")))
