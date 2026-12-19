"""Import map generation and wheel-native @vertebra/client synchronization."""

import importlib.metadata
import shutil
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from vertebra import __version__
from vertebra.build.config import JsConfig
from vertebra.framework.frontend.assets import (
    _FALLBACK_CLIENT_SUBPATHS as _FALLBACK_CLIENT_SUBPATHS,
)
from vertebra.framework.frontend.assets import (
    _client_package_json_candidates,
    load_client_subpaths,
)
from vertebra.utils.serializers import decode_json, format_json

__all__ = ("ImportMapGenerator", "load_client_subpaths")


class ImportMapGenerator:
    """Generate V8-compatible JavaScript import maps and extract the wheel-bundled @vertebra/client SDK."""

    @staticmethod
    def parse_spec(spec: str) -> tuple[str, str]:
        """Parse a package specifier into ``(name, version)``."""
        if spec.startswith("@"):
            rest = spec[1:]
            after_slash = rest.split("/", 1)[-1]
            if "@" in after_slash:
                idx = spec.rindex("@")
                return spec[:idx], spec[idx + 1 :]
            return spec, ""

        name, _, version = spec.partition("@")
        return name, version

    @staticmethod
    def generate(
        js_config: JsConfig | Sequence[str],
        *,
        include_dev: bool = False,
        include_client: bool = False,
    ) -> dict[str, dict[str, str]]:
        """Generate a V8-compatible import map from *js_config* or package specifiers."""
        imports: dict[str, str] = {}

        if include_client:
            for subpath, js_rel, _ in _CLIENT_SUBPATHS:
                specifier = "@vertebra/client" + subpath.removeprefix(".")
                imports[specifier] = "/__vertebra/client/" + js_rel.removeprefix("./")
            imports["@vertebra/client/"] = "/__vertebra/client/"

        if isinstance(js_config, JsConfig):
            all_specs = list(js_config.dependencies)
            if include_dev:
                all_specs.extend(js_config.dev_dependencies)
        else:
            all_specs = list(js_config)

        for spec in all_specs:
            name, version = ImportMapGenerator.parse_spec(spec)
            if version:
                imports[name] = f"npm:{name}@{version}"
            else:
                imports[name] = f"npm:{name}"

        return {"imports": imports}

    @staticmethod
    def write(
        js_config: JsConfig | Sequence[str],
        output_dir: Path,
        *,
        include_dev: bool = False,
        include_client: bool = False,
    ) -> Path:
        """Generate and write ``import_map.json`` to *output_dir*."""
        import_map = ImportMapGenerator.generate(
            js_config,
            include_dev=include_dev,
            include_client=include_client,
        )

        if output_dir.suffix == ".json":
            output_dir.parent.mkdir(parents=True, exist_ok=True)
            output_path = output_dir
        else:
            output_dir.mkdir(parents=True, exist_ok=True)
            output_path = output_dir / "import_map.json"
        formatted = format_json(import_map, indent=2)
        output_path.write_text(formatted + "\n", encoding="utf-8")
        return output_path

    @staticmethod
    def sync_wheel_client(output_dir: Path) -> Path | None:
        """Copy the wheel-packaged ``@vertebra/client`` ESM bundle and ``.d.ts`` declarations into *output_dir*."""
        bundle_dir = Path(__file__).resolve().parents[1] / "server" / "_js" / "bundle"
        ts_src_dir = Path(__file__).resolve().parents[3] / "ts" / "vertebra-client" / "src"
        if not bundle_dir.is_dir() and not ts_src_dir.is_dir():
            return None

        target_dir = output_dir / "client"
        if target_dir.exists():
            shutil.rmtree(target_dir)
        target_dir.parent.mkdir(parents=True, exist_ok=True)
        if bundle_dir.is_dir():
            shutil.copytree(bundle_dir, target_dir)
        else:
            target_dir.mkdir(parents=True, exist_ok=True)
            for _subpath, js_rel, types_rel in _CLIENT_SUBPATHS:
                rel_clean = js_rel.removeprefix("./")
                stem = rel_clean.removesuffix(".js")
                src_candidates = (
                    ts_src_dir / f"{stem}.ts",
                    ts_src_dir / f"{stem}.tsx",
                    ts_src_dir / stem / "index.ts",
                    ts_src_dir / stem / "index.tsx",
                )
                source_text = next(
                    (c.read_text(encoding="utf-8") for c in src_candidates if c.is_file()), "export {};\n"
                )
                js_target = target_dir / rel_clean
                dts_target = target_dir / types_rel.removeprefix("./")
                js_target.parent.mkdir(parents=True, exist_ok=True)
                dts_target.parent.mkdir(parents=True, exist_ok=True)
                js_target.write_text(source_text, encoding="utf-8")
                dts_target.write_text(source_text, encoding="utf-8")

        exports_map: dict[str, dict[str, str]] = {
            subpath: {"types": types_rel, "import": js_rel} for subpath, js_rel, types_rel in _CLIENT_SUBPATHS
        }
        pkg_manifest: dict[str, Any] = {
            "name": "@vertebra/client",
            "version": _resolve_client_version(),
            "private": True,
            "description": "Wheel-packaged TypeScript client SDK for Vertebra",
            "type": "module",
            "sideEffects": False,
            "main": "./index.js",
            "module": "./index.js",
            "types": "./index.d.ts",
            "exports": exports_map,
        }
        (target_dir / "package.json").write_text(format_json(pkg_manifest, indent=2) + "\n", encoding="utf-8")
        return target_dir


def _resolve_client_version(package_json_path: Path | None = None) -> str:
    """Resolve the ``@vertebra/client`` version from ``package.json`` or package metadata."""
    candidates = (package_json_path,) if package_json_path is not None else _client_package_json_candidates()
    for pkg_file in candidates:
        if not pkg_file.is_file():
            continue
        try:
            raw = decode_json(pkg_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(raw, dict):
            version = raw.get("version")
            if isinstance(version, str) and version.strip():
                return version.strip()
    try:
        return importlib.metadata.version("vertebra-core")
    except importlib.metadata.PackageNotFoundError:
        return __version__


_CLIENT_SUBPATHS: tuple[tuple[str, str, str], ...] = load_client_subpaths()
