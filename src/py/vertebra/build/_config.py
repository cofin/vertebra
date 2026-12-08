"""Build configuration from ``[tool.vertebra]`` in *pyproject.toml*."""

from collections.abc import Sequence
from pathlib import Path, PurePosixPath
from typing import Any, Literal

import msgspec

from vertebra.utils.config_tools import read_pyproject_section

__all__ = (
    "CODEGEN_SCHEMA_TARGETS",
    "DEFAULT_CODEGEN_TARGETS",
    "BuildConfig",
    "BuildEntryConfig",
    "EntryTarget",
    "JsConfig",
    "normalize_codegen_targets",
)

type EntryTarget = Literal["browser", "service-worker"]

CODEGEN_SCHEMA_TARGETS: tuple[str, ...] = ("zod", "valibot", "openapi", "protobuf", "asyncapi", "inertia")
"""Supported schema codegen target identifiers."""

DEFAULT_CODEGEN_TARGETS: tuple[str, ...] = ("zod",)
"""Default schema codegen targets emitted when ``codegen_targets`` is omitted."""

_VALID_CODEGEN_TARGET_SET: frozenset[str] = frozenset(CODEGEN_SCHEMA_TARGETS)
_VALID_ENTRY_TARGETS: frozenset[str] = frozenset({"browser", "service-worker"})


def normalize_codegen_targets(raw: object) -> tuple[str, ...]:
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


class BuildEntryConfig(msgspec.Struct, frozen=True, gc=False):
    """Single frontend bundle entry point from ``[[tool.vertebra.entries]]``."""

    src: str
    """Relative path to the entry module within the project directory."""

    target: EntryTarget = "browser"
    """Runtime target for this entry (``"browser"`` or ``"service-worker"``)."""

    output: str | None = None
    """Optional relative output filename inside the build output directory."""

    hash: bool | None = None
    """Optional content-hash toggle; ``None`` defers to the target default."""

    hmr: bool | None = None
    """Optional HMR toggle; ``None`` defers to the target default and is always off for service workers."""

    @property
    def resolved_output(self) -> str:
        """Return the normalized relative POSIX output filename for this entry."""
        if self.output is not None:
            normalized = _normalize_relative_posix(self.output, field_name="entry output")
            path = PurePosixPath(normalized)
            return normalized if path.suffix else f"{normalized}.js"
        normalized_src = _normalize_relative_posix(self.src, field_name="entry src")
        stem = PurePosixPath(normalized_src).stem or "bundle"
        return f"{stem}.js"


class JsConfig(msgspec.Struct, frozen=True, gc=False):
    """JavaScript dependency and toolchain configuration from ``[tool.vertebra.js]``."""

    dependencies: tuple[str, ...] = ()
    """Production JavaScript package specifiers."""

    dev_dependencies: tuple[str, ...] = ()
    """Development JavaScript package specifiers."""

    tsconfig: str = ""
    """Optional path to ``tsconfig.json`` for managed typechecking."""

    tsgo_version: str = ""
    """Optional pinned ``tsgo`` version override for managed typechecking."""


class BuildConfig(msgspec.Struct, frozen=True, gc=False):
    """Build configuration loaded from ``[tool.vertebra]`` in *pyproject.toml*."""

    entry: str = ""
    """Single frontend entrypoint path."""

    outdir: str = "dist"
    """Build output directory relative to the project root."""

    bundler: str = "native"
    """Bundler backend identifier (``"native"`` or ``"vite"``)."""

    dev_port: int | None = None
    """Optional explicit development server port."""

    codegen: bool = False
    """Whether to run TypeScript and schema codegen before bundling."""

    codegen_output: str = ".vertebra/generated"
    """Output directory for generated TypeScript and schema artifacts."""

    app: str = ""
    """Dotted ``module:attribute`` path to the Python application."""

    js: JsConfig = msgspec.field(default_factory=JsConfig)
    """JavaScript dependency and typecheck configuration."""

    entries: tuple[str, ...] = ()
    """Multiple browser entrypoint paths from ``entry = [...]``."""

    api_base_url: str = ""
    """Default API base URL injected into static SPA builds."""

    asset_base_url: str = "./"
    """Public base URL prefix for static SPA assets."""

    precompress: bool = True
    """Whether production static exports emit zstd, brotli, and gzip siblings."""

    codegen_targets: tuple[str, ...] = DEFAULT_CODEGEN_TARGETS
    """Schema codegen target identifiers to emit."""

    entry_configs: tuple[BuildEntryConfig, ...] = ()
    """Structured multi-entry definitions from ``[[tool.vertebra.entries]]``."""

    @property
    def has_frontend(self) -> bool:
        """Return True if any frontend entrypoint is configured."""
        return bool(self.entry or self.entries or self.entry_configs)

    @property
    def resolved_entries(self) -> tuple[BuildEntryConfig, ...]:
        """Return validated, normalized entry specifications across ``entry``, ``entries``, and ``entry_configs``."""
        raw_items: list[BuildEntryConfig] = []
        if self.entry:
            raw_items.append(BuildEntryConfig(src=self.entry, target="browser"))
        raw_items.extend(BuildEntryConfig(src=item, target="browser") for item in self.entries)
        raw_items.extend(self.entry_configs)

        validated: list[BuildEntryConfig] = []
        seen_outputs: set[str] = set()
        for cfg in raw_items:
            normalized = _validate_entry_config(cfg)
            out_path = normalized.resolved_output
            if out_path in seen_outputs:
                msg = f"Duplicate build entry output path: {out_path!r}"
                raise ValueError(msg)
            seen_outputs.add(out_path)
            validated.append(normalized)
        return tuple(validated)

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

        entry_configs = _parse_entry_configs(vertebra_cfg.get("entries"))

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

        js_section_raw: object = vertebra_cfg.get("js", {})
        if not isinstance(js_section_raw, dict):
            raise ValueError("[tool.vertebra.js] must be a TOML table")
        js_section: dict[str, Any] = js_section_raw
        dependencies = tuple(js_section.get("dependencies", ()))
        dev_deps_raw = js_section.get("dev-dependencies") or js_section.get("dev_dependencies", ())
        dev_dependencies = tuple(dev_deps_raw)
        tsconfig_raw = js_section.get("tsconfig", "")
        if not isinstance(tsconfig_raw, str):
            raise ValueError("[tool.vertebra.js].tsconfig must be a string")
        tsgo_version_raw = js_section.get("tsgo-version", js_section.get("tsgo_version", ""))
        if not isinstance(tsgo_version_raw, str):
            raise ValueError("[tool.vertebra.js].tsgo_version must be a string")

        js = JsConfig(
            dependencies=dependencies,
            dev_dependencies=dev_dependencies,
            tsconfig=tsconfig_raw.strip(),
            tsgo_version=tsgo_version_raw.strip(),
        )
        precompress = vertebra_cfg.get("precompress", True)
        if not isinstance(precompress, bool):
            raise ValueError("precompress must be true or false")

        config = cls(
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
            entry_configs=entry_configs,
        )
        _ = config.resolved_entries
        return config


def _normalize_relative_posix(raw: str, *, field_name: str) -> str:
    """Validate and normalize a relative POSIX path, rejecting traversal and absolute paths."""
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{field_name} must be a non-empty relative path"
        raise ValueError(msg)
    if cleaned.startswith(("/", "\\")) or "\\" in cleaned:
        msg = f"{field_name} {raw!r} must be a relative POSIX path"
        raise ValueError(msg)
    path = PurePosixPath(cleaned)
    if path.is_absolute() or any(part == ".." for part in path.parts):
        msg = f"{field_name} {raw!r} must not escape the project or output directory"
        raise ValueError(msg)
    parts = [part for part in path.parts if part not in ("", ".")]
    if not parts:
        msg = f"{field_name} {raw!r} must name a file path"
        raise ValueError(msg)
    return "/".join(parts)


def _validate_entry_config(entry: BuildEntryConfig) -> BuildEntryConfig:
    """Validate a BuildEntryConfig and return a normalized instance."""
    normalized_src = _normalize_relative_posix(entry.src, field_name="entry src")
    if entry.target not in _VALID_ENTRY_TARGETS:
        valid = ", ".join(sorted(_VALID_ENTRY_TARGETS))
        msg = f"Invalid build entry target {entry.target!r}; expected one of: {valid}"
        raise ValueError(msg)
    normalized_output: str | None = None
    if entry.output is not None:
        normalized_output = _normalize_relative_posix(entry.output, field_name="entry output")
    return BuildEntryConfig(
        src=normalized_src,
        target=entry.target,
        output=normalized_output,
        hash=entry.hash,
        hmr=entry.hmr,
    )


def _parse_entry_configs(raw: object) -> tuple[BuildEntryConfig, ...]:
    """Parse ``[[tool.vertebra.entries]]`` array-of-tables definitions."""
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ValueError("[[tool.vertebra.entries]] must be a list of entry tables")
    parsed: list[BuildEntryConfig] = []
    for item in raw:
        if isinstance(item, str):
            parsed.append(_validate_entry_config(BuildEntryConfig(src=item, target="browser")))
            continue
        if not isinstance(item, dict):
            raise ValueError("Each [[tool.vertebra.entries]] item must be a table with a 'src' field")
        raw_src = item.get("src")
        if not isinstance(raw_src, str):
            raise ValueError("Each [[tool.vertebra.entries]] item requires a string 'src' field")
        raw_target = item.get("target", "browser")
        if not isinstance(raw_target, str) or raw_target not in _VALID_ENTRY_TARGETS:
            valid = ", ".join(sorted(_VALID_ENTRY_TARGETS))
            msg = f"Invalid build entry target {raw_target!r}; expected one of: {valid}"
            raise ValueError(msg)
        raw_output = item.get("output")
        if raw_output is not None and not isinstance(raw_output, str):
            raise ValueError("[[tool.vertebra.entries]].output must be a string")
        raw_hash = item.get("hash")
        if raw_hash is not None and not isinstance(raw_hash, bool):
            raise ValueError("[[tool.vertebra.entries]].hash must be a boolean")
        raw_hmr = item.get("hmr")
        if raw_hmr is not None and not isinstance(raw_hmr, bool):
            raise ValueError("[[tool.vertebra.entries]].hmr must be a boolean")
        target: EntryTarget = "service-worker" if raw_target == "service-worker" else "browser"
        parsed.append(
            _validate_entry_config(
                BuildEntryConfig(
                    src=raw_src,
                    target=target,
                    output=raw_output,
                    hash=raw_hash,
                    hmr=raw_hmr,
                )
            )
        )
    return tuple(parsed)
