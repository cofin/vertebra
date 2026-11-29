"""Codegen extension plugin for Vertebra and Litestar applications."""

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import msgspec

from vertebra.build._config import (
    CODEGEN_SCHEMA_TARGETS,
    DEFAULT_CODEGEN_TARGETS,
    BuildConfig,
    normalize_codegen_targets,
)
from vertebra.build.codegen._manifest import ManifestGenerator
from vertebra.build.codegen._metadata import RouteMetadata
from vertebra.build.codegen._typescript import TypeScriptGenerator, render_routes_ts
from vertebra.build.codegen.openapi import OpenAPIGenerator
from vertebra.build.codegen.procedures import (
    ProcedureClientGenerator,
    ProcedureRegistry,
    get_procedure_registry,
)
from vertebra.build.codegen.protobuf import ProtobufGenerator
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.build.codegen.zod import ZodGenerator

__all__ = (
    "CODEGEN_SCHEMA_TARGETS",
    "CODEGEN_STATE_KEY",
    "DEFAULT_CODEGEN_TARGETS",
    "CodegenConfig",
    "CodegenPlugin",
    "normalize_codegen_targets",
)

CODEGEN_STATE_KEY: str = "codegen"


class CodegenConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration controlling multi-target schema and RPC client emission."""

    output_dir: Path = Path("src/generated")
    enable_valibot: bool = True
    enable_zod: bool = True
    enable_openapi: bool = True
    enable_protobuf: bool = False
    enable_procedures: bool = True
    openapi_title: str = "Vertebra API"
    openapi_version: str = "1.0.0"
    protobuf_package: str = "vertebra.v1"
    protobuf_service: str = "VertebraService"
    enable_typescript: bool = False
    enable_routes: bool = False
    enable_manifest: bool = False

    @classmethod
    def from_targets(
        cls,
        targets: str | Sequence[str],
        *,
        output_dir: Path = Path(".vertebra/generated"),
        enable_typescript: bool = True,
        enable_routes: bool = True,
        enable_manifest: bool = True,
        enable_procedures: bool = False,
        openapi_title: str = "Vertebra API",
        openapi_version: str = "1.0.0",
        protobuf_package: str = "vertebra.v1",
        protobuf_service: str = "VertebraService",
    ) -> "CodegenConfig":
        """Build a CodegenConfig from canonical schema target names."""
        selected = set(normalize_codegen_targets(targets))
        return cls(
            output_dir=output_dir,
            enable_valibot="valibot" in selected,
            enable_zod="zod" in selected,
            enable_openapi="openapi" in selected,
            enable_protobuf="protobuf" in selected,
            enable_procedures=enable_procedures,
            openapi_title=openapi_title,
            openapi_version=openapi_version,
            protobuf_package=protobuf_package,
            protobuf_service=protobuf_service,
            enable_typescript=enable_typescript,
            enable_routes=enable_routes,
            enable_manifest=enable_manifest,
        )

    @classmethod
    def load(cls, pyproject_path: Path | str) -> "CodegenConfig":
        """Load codegen configuration from ``[tool.vertebra]`` in *pyproject.toml*."""
        path = Path(pyproject_path)
        project_dir = path.parent if path.is_file() else path
        build_cfg = BuildConfig.load(path)
        return cls.from_targets(
            build_cfg.codegen_targets,
            output_dir=project_dir / build_cfg.codegen_output,
        )


class CodegenPlugin:
    """Plugin orchestrating TypeScript, routes, manifest, Valibot, Zod, OpenAPI 3.1.0, Protobuf v3, and @procedure output."""

    __slots__ = ("config", "registry")

    def __init__(
        self,
        config: CodegenConfig | None = None,
        registry: ProcedureRegistry | None = None,
    ) -> None:
        self.config = config if config is not None else CodegenConfig()
        self.registry = registry if registry is not None else get_procedure_registry()

    def install_state(self, state_mapping: dict[str, Any]) -> CodegenConfig:
        """Register the CodegenConfig in application state."""
        state_mapping[CODEGEN_STATE_KEY] = self.config
        return self.config

    def on_app_init(self, app_config: Any) -> Any:
        """Litestar InitPluginProtocol hook registering codegen state."""
        target_state = getattr(app_config, "state", None)
        if isinstance(target_state, dict):
            self.install_state(target_state)
        elif target_state is not None and hasattr(target_state, "update"):
            holder: dict[str, Any] = {}
            self.install_state(holder)
            target_state.update(holder)
        return app_config

    def emit_all(self, routes: Sequence[RouteMetadata], *, output_dir: Path | None = None) -> dict[str, Path]:
        """Write all enabled targets to output_dir and return a map of target to file path."""
        out = output_dir or self.config.output_dir
        out.mkdir(parents=True, exist_ok=True)
        written: dict[str, Path] = {}

        if self.config.enable_typescript:
            ts_path = out / "types.d.ts"
            ts_path.write_text(TypeScriptGenerator().generate(routes), encoding="utf-8")
            written["typescript"] = ts_path

        if self.config.enable_routes:
            routes_path = out / "routes.ts"
            routes_path.write_text(render_routes_ts(routes), encoding="utf-8")
            written["routes"] = routes_path

        if self.config.enable_manifest:
            manifest_path = out / "manifest.json"
            manifest_path.write_text(ManifestGenerator().generate(routes), encoding="utf-8")
            written["manifest"] = manifest_path

        if self.config.enable_valibot:
            valibot_path = out / "schemas.valibot.ts"
            valibot_path.write_text(ValibotGenerator().generate(routes), encoding="utf-8")
            written["valibot"] = valibot_path

        if self.config.enable_zod:
            zod_path = out / "schemas.zod.ts"
            zod_path.write_text(ZodGenerator().generate(routes), encoding="utf-8")
            written["zod"] = zod_path

        if self.config.enable_openapi:
            openapi_path = out / "openapi.json"
            openapi_path.write_text(
                OpenAPIGenerator().generate_json(
                    routes,
                    title=self.config.openapi_title,
                    version=self.config.openapi_version,
                ),
                encoding="utf-8",
            )
            written["openapi"] = openapi_path

        if self.config.enable_protobuf:
            proto_path = out / "service.proto"
            proto_path.write_text(
                ProtobufGenerator(
                    package=self.config.protobuf_package,
                    service_name=self.config.protobuf_service,
                ).generate(routes),
                encoding="utf-8",
            )
            written["protobuf"] = proto_path

        if self.config.enable_procedures:
            proc_path = out / "procedures.client.ts"
            proc_path.write_text(
                ProcedureClientGenerator(self.registry).generate_typescript_client(),
                encoding="utf-8",
            )
            written["procedures"] = proc_path

        return written
