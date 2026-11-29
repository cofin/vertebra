"""Build configuration from ``[tool.vertebra]`` in *pyproject.toml*."""

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import msgspec

from vertebra.utils.config_tools import read_pyproject_section

__all__ = (
    "CODEGEN_SCHEMA_TARGETS",
    "DEFAULT_CODEGEN_TARGETS",
    "BuildConfig",
    "JsConfig",
    "normalize_codegen_targets",
)

CODEGEN_SCHEMA_TARGETS: tuple[str, ...] = ("zod", "valibot", "openapi", "protobuf")
"""Supported schema codegen target identifiers."""

DEFAULT_CODEGEN_TARGETS: tuple[str, ...] = ("zod",)
"""Default schema codegen targets emitted when ``codegen_targets`` is omitted."""

_VALID_CODEGEN_TARGET_SET: frozenset[str] = frozenset(CODEGEN_SCHEMA_TARGETS)


def normalize_codegen_targets(raw: str | Sequence[str]) -> tuple[str, ...]:
    """Validate and deduplicate schema codegen target names in declaration order.

    Args:
        raw: A single target name or sequence of target names from configuration or CLI flags.

    Returns:
        Tuple of canonical lowercase target names in first-seen order.

    Raises:
        ValueError: If ``raw`` is not a string or sequence of valid target identifiers.
    """
    items: Sequence[object]
    if isinstance(raw, str):
        items = (raw,)
    elif isinstance(raw, (bytes, bytearray)) or not isinstance(raw, Sequence):
        valid = ", ".join(CODEGEN_SCHEMA_TARGETS)
        msg = f"codegen_targets must be a string or list of target names ({valid})"
        raise ValueError(msg)
    else:
        items = raw

    normalized: list[str] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, str) or not item.strip():
            valid = ", ".join(CODEGEN_SCHEMA_TARGETS)
            msg = f"codegen_targets entries must be target names ({valid})"
            raise ValueError(msg)
        target = item.strip().lower()
        if target not in _VALID_CODEGEN_TARGET_SET:
            valid = ", ".join(CODEGEN_SCHEMA_TARGETS)
            msg = f"Unknown codegen target {item!r}; expected one of: {valid}"
            raise ValueError(msg)
        if target not in seen:
            seen.add(target)
            normalized.append(target)
    return tuple(normalized)


class JsConfig(msgspec.Struct, frozen=True, gc=False):
    """JavaScript dependency configuration from ``[tool.vertebra.js]``."""

    dependencies: tuple[str, ...] = ()
    dev_dependencies: tuple[str, ...] = ()


class BuildConfig(msgspec.Struct, frozen=True, gc=False):
    """Build configuration loaded from ``[tool.vertebra]`` in *pyproject.toml*."""

    entry: str = ""
    outdir: str = "dist"
    bundler: str = "native"
    dev_port: int | None = None
    codegen: bool = False
    codegen_output: str = ".vertebra/generated"
    app: str = ""
    js: JsConfig = msgspec.field(default_factory=JsConfig)
    entries: tuple[str, ...] = ()
    api_base_url: str = ""
    asset_base_url: str = "./"
    precompress: bool = True
    codegen_targets: tuple[str, ...] = DEFAULT_CODEGEN_TARGETS

    @property
    def has_frontend(self) -> bool:
        """Return True if a frontend entrypoint is configured."""
        return bool(self.entry or self.entries)

    @classmethod
    def load(cls, pyproject_path: Path | str) -> "BuildConfig":
        """Load build configuration from a project directory or *pyproject.toml* file."""
        pyproject_path = Path(pyproject_path)
        if pyproject_path.is_dir():
            pyproject_path = pyproject_path / "pyproject.toml"

        if not pyproject_path.is_file():
            return cls()

        vertebra_cfg = read_pyproject_section(start_path=pyproject_path)
        if not vertebra_cfg:
            return cls()

        raw_entry = vertebra_cfg.get("entry", "")
        entry = raw_entry if isinstance(raw_entry, str) else ""
        entries = tuple(raw_entry) if isinstance(raw_entry, list) else ()
        if not isinstance(raw_entry, (str, list)) or any(not isinstance(item, str) or not item for item in entries):
            raise ValueError("Frontend entry must be a path or an array of paths")
        outdir: str = vertebra_cfg.get("outdir", "dist")
        bundler: str = vertebra_cfg.get("bundler", "native")
        dev_port_raw = vertebra_cfg.get("dev-port") or vertebra_cfg.get("dev_port")
        dev_port: int | None = int(dev_port_raw) if dev_port_raw is not None else None
        codegen: bool = bool(vertebra_cfg.get("codegen", False))
        codegen_output: str = str(
            vertebra_cfg.get("codegen-output") or vertebra_cfg.get("codegen_output") or ".vertebra/generated"
        )
        if "codegen-targets" in vertebra_cfg:
            codegen_targets = normalize_codegen_targets(vertebra_cfg["codegen-targets"])
        elif "codegen_targets" in vertebra_cfg:
            codegen_targets = normalize_codegen_targets(vertebra_cfg["codegen_targets"])
        else:
            codegen_targets = DEFAULT_CODEGEN_TARGETS
        app_path: str = vertebra_cfg.get("app", "")

        js_section: dict[str, Any] = vertebra_cfg.get("js", {})
        dependencies = tuple(js_section.get("dependencies", ()))
        dev_deps_raw = js_section.get("dev-dependencies") or js_section.get("dev_dependencies", ())
        dev_dependencies = tuple(dev_deps_raw)

        js = JsConfig(dependencies=dependencies, dev_dependencies=dev_dependencies)
        precompress = vertebra_cfg.get("precompress", True)
        if not isinstance(precompress, bool):
            raise ValueError("precompress must be true or false")

        return cls(
            entry=entry,
            outdir=outdir,
            bundler=bundler,
            dev_port=dev_port,
            codegen=codegen,
            codegen_output=codegen_output,
            app=app_path,
            js=js,
            entries=entries,
            api_base_url=vertebra_cfg.get("api_base_url", vertebra_cfg.get("api-base-url", "")),
            asset_base_url=vertebra_cfg.get("asset_base_url", vertebra_cfg.get("asset-base-url", "./")),
            precompress=precompress,
            codegen_targets=codegen_targets,
        )
