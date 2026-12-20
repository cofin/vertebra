"""Build configuration from ``[tool.vertebra]`` in *pyproject.toml*."""

import re
from collections.abc import Callable, Sequence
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

type EntryTarget = Literal["browser", "service-worker", "worker"]

CODEGEN_SCHEMA_TARGETS: tuple[str, ...] = ("zod", "valibot", "openapi", "protobuf", "asyncapi", "inertia")
"""Supported schema codegen target identifiers."""

DEFAULT_CODEGEN_TARGETS: tuple[str, ...] = ("zod",)
"""Default schema codegen targets emitted when ``codegen_targets`` is omitted."""

_VALID_CODEGEN_TARGET_SET: frozenset[str] = frozenset(CODEGEN_SCHEMA_TARGETS)
_VALID_ENTRY_TARGETS: frozenset[str] = frozenset({"browser", "service-worker", "worker"})
_ROOT_ID_RE: re.Pattern[str] = re.compile(r"^[A-Za-z][A-Za-z0-9:._-]*$")
_PROTOBUF_PACKAGE_RE: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$")
_PROTOBUF_SERVICE_RE: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_CODEGEN_ENABLE_FIELDS: tuple[str, ...] = (
    "codegen_enable_typescript",
    "codegen_enable_routes",
    "codegen_enable_manifest",
    "codegen_enable_procedures",
    "codegen_enable_inertia_types",
    "codegen_enable_asyncapi",
    "codegen_enable_channels",
    "codegen_enable_zod",
    "codegen_enable_valibot",
    "codegen_enable_openapi",
    "codegen_enable_protobuf",
)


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
    """Runtime target for this entry (``"browser"``, ``"service-worker"``, or ``"worker"``)."""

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
            normalized = _normalize_relative_path(self.output, field_name="entry output")
            path = PurePosixPath(normalized)
            return normalized if path.suffix else f"{normalized}.js"
        normalized_src = _normalize_relative_path(self.src, field_name="entry src")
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

    frontend_root: str = "."
    """Relative POSIX directory containing frontend source files."""

    title: str = "Vertebra"
    """Document title injected into generated HTML shells."""

    root_id: str = "app"
    """DOM element identifier used as the mount root in generated HTML shells."""

    html_template: str | None = None
    """Optional relative POSIX path to a custom HTML shell template."""

    codegen_enable_typescript: bool | None = None
    """Optional explicit override for TypeScript declaration emission."""

    codegen_enable_routes: bool | None = None
    """Optional explicit override for typed route helper emission."""

    codegen_enable_manifest: bool | None = None
    """Optional explicit override for route manifest emission."""

    codegen_enable_procedures: bool | None = None
    """Optional explicit override for procedure client emission."""

    codegen_enable_inertia_types: bool | None = None
    """Optional explicit override for Inertia type emission."""

    codegen_enable_asyncapi: bool | None = None
    """Optional explicit override for AsyncAPI document emission."""

    codegen_enable_channels: bool | None = None
    """Optional explicit override for AsyncAPI channel client emission."""

    codegen_enable_zod: bool | None = None
    """Optional explicit override for Zod validator emission."""

    codegen_enable_valibot: bool | None = None
    """Optional explicit override for Valibot validator emission."""

    codegen_enable_openapi: bool | None = None
    """Optional explicit override for OpenAPI specification emission."""

    codegen_enable_protobuf: bool | None = None
    """Optional explicit override for Protobuf schema emission."""

    codegen_only_routes: tuple[str, ...] = ()
    """Optional route filter patterns restricting emitted routes."""

    codegen_exclude_routes: tuple[str, ...] = ()
    """Optional route filter patterns excluding matching routes."""

    codegen_openapi_title: str = "Vertebra API"
    """Document title placed in generated OpenAPI and fallback AsyncAPI metadata."""

    codegen_openapi_version: str = "1.0.0"
    """Document version placed in generated OpenAPI and fallback AsyncAPI metadata."""

    codegen_protobuf_package: str = "vertebra.v1"
    """Protobuf package identifier used when Protobuf emission is enabled."""

    codegen_protobuf_service: str = "VertebraService"
    """Protobuf service identifier used when Protobuf emission is enabled."""

    codegen_csrf_cookie_name: str = "vtb_csrf"
    """Default CSRF cookie name emitted into ``routes.ts`` when app CSRF config is absent."""

    codegen_csrf_header_name: str = "x-csrf-token"
    """Default CSRF header name emitted into ``routes.ts`` when app CSRF config is absent."""

    def __post_init__(self) -> None:
        """Normalize and validate frontend root, HTML shell metadata, template path, and codegen settings."""
        if not _ROOT_ID_RE.fullmatch(self.root_id):
            msg = f"root_id {self.root_id!r} must be a valid HTML element identifier"
            raise ValueError(msg)

        normalized_fields: dict[str, Any] = {
            "frontend_root": _normalize_relative_path(self.frontend_root, field_name="frontend_root", allow_dot=True),
            "title": validate_nonblank_str(self.title, field_name="title"),
            "codegen_output": validate_nonblank_str(self.codegen_output, field_name="codegen_output"),
            "codegen_targets": normalize_codegen_targets(self.codegen_targets),
            "codegen_only_routes": validate_route_patterns(self.codegen_only_routes, field_name="codegen_only_routes"),
            "codegen_exclude_routes": validate_route_patterns(
                self.codegen_exclude_routes, field_name="codegen_exclude_routes"
            ),
            "codegen_openapi_title": validate_nonblank_str(
                self.codegen_openapi_title, field_name="codegen_openapi_title"
            ),
            "codegen_openapi_version": validate_nonblank_str(
                self.codegen_openapi_version, field_name="codegen_openapi_version"
            ),
            "codegen_protobuf_package": validate_protobuf_package(
                self.codegen_protobuf_package, field_name="codegen_protobuf_package"
            ),
            "codegen_protobuf_service": validate_protobuf_service(
                self.codegen_protobuf_service, field_name="codegen_protobuf_service"
            ),
            "codegen_csrf_cookie_name": validate_nonblank_str(
                self.codegen_csrf_cookie_name, field_name="codegen_csrf_cookie_name"
            ),
            "codegen_csrf_header_name": validate_nonblank_str(
                self.codegen_csrf_header_name, field_name="codegen_csrf_header_name"
            ),
        }
        if self.html_template is not None:
            normalized_fields["html_template"] = _normalize_relative_path(
                self.html_template, field_name="html_template"
            )
        for attr, value in normalized_fields.items():
            msgspec.structs.force_setattr(self, attr, value)

    def resolve_frontend_root(self, project_dir: Path | str) -> Path:
        """Resolve the configured ``frontend_root`` directory within *project_dir*.

        Args:
            project_dir: Project root directory containing *pyproject.toml*.

        Returns:
            Resolved absolute path to the frontend root directory.

        Raises:
            ValueError: If any segment is a symbolic link, escapes *project_dir*, or resolves to a non-directory.
        """
        root = Path(project_dir).resolve()
        if self.frontend_root == ".":
            return root
        _reject_symlink_segments(root, self.frontend_root, field_name="frontend_root", require_dir=True)
        candidate = (root / self.frontend_root).resolve()
        if not candidate.is_relative_to(root):
            msg = f"frontend_root {self.frontend_root!r} must stay within {root}"
            raise ValueError(msg)
        if candidate.exists() and not candidate.is_dir():
            msg = f"frontend_root {self.frontend_root!r} must resolve to a directory"
            raise ValueError(msg)
        return candidate

    def resolve_frontend_path(self, project_dir: Path | str, relative_path: str, *, field_name: str) -> Path:
        """Resolve a frontend-relative path with fallback to *project_dir* for project-prefixed paths.

        Args:
            project_dir: Project root directory containing *pyproject.toml*.
            relative_path: Relative POSIX path to an entry, template, or asset file.
            field_name: Configuration field name used in error messages.

        Returns:
            Resolved absolute path within ``frontend_root`` (or *project_dir* when only the project-prefixed path
            exists).

        Raises:
            ValueError: If *relative_path* is invalid, traverses symbolic links, or escapes the allowed root.
        """
        rel = _normalize_relative_path(relative_path, field_name=field_name)
        root = Path(project_dir).resolve()
        fe_root = self.resolve_frontend_root(root)
        _reject_symlink_segments(fe_root, rel, field_name=field_name)
        fe_candidate = (fe_root / rel).resolve()
        if not fe_candidate.is_relative_to(fe_root):
            msg = f"{field_name} {relative_path!r} must stay within {fe_root}"
            raise ValueError(msg)
        fe_target = fe_root / rel
        if fe_root != root and not fe_target.exists():
            root_target = root / rel
            if root_target.exists() or root_target.is_symlink():
                _reject_symlink_segments(root, rel, field_name=field_name)
                root_candidate = root_target.resolve()
                if not root_candidate.is_relative_to(root):
                    msg = f"{field_name} {relative_path!r} must stay within {root}"
                    raise ValueError(msg)
                return root_candidate
        return fe_candidate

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

        dev_port_raw = vertebra_cfg.get("dev-port") or vertebra_cfg.get("dev_port")
        dev_port: int | None = int(dev_port_raw) if dev_port_raw is not None else None
        raw_codegen_targets = _read_conflicting_option(
            vertebra_cfg,
            ("codegen_targets", "codegen-targets"),
            field_name="codegen_targets",
            parser=lambda raw, _key: normalize_codegen_targets(raw),
        )
        codegen_targets = DEFAULT_CODEGEN_TARGETS if raw_codegen_targets is None else raw_codegen_targets
        codegen_enables: dict[str, bool | None] = {
            field: _read_conflicting_option(
                vertebra_cfg,
                (field, field.replace("_", "-")),
                field_name=field,
                parser=_parse_bool_option(field),
            )
            for field in _CODEGEN_ENABLE_FIELDS
        }
        codegen_only_routes = (
            _read_conflicting_option(
                vertebra_cfg,
                ("codegen_only_routes", "codegen-only-routes"),
                field_name="codegen_only_routes",
                parser=lambda raw, _key: validate_route_patterns(raw, field_name="codegen_only_routes"),
            )
            or ()
        )
        codegen_exclude_routes = (
            _read_conflicting_option(
                vertebra_cfg,
                ("codegen_exclude_routes", "codegen-exclude-routes"),
                field_name="codegen_exclude_routes",
                parser=lambda raw, _key: validate_route_patterns(raw, field_name="codegen_exclude_routes"),
            )
            or ()
        )
        string_specs: tuple[tuple[str, tuple[str, ...], str, Callable[[str], str] | None], ...] = (
            (
                "codegen_output",
                ("codegen_output", "codegen-output"),
                ".vertebra/generated",
                lambda v: validate_nonblank_str(v, field_name="codegen_output"),
            ),
            (
                "codegen_openapi_title",
                ("codegen_openapi_title", "codegen-openapi-title"),
                "Vertebra API",
                lambda v: validate_nonblank_str(v, field_name="codegen_openapi_title"),
            ),
            (
                "codegen_openapi_version",
                ("codegen_openapi_version", "codegen-openapi-version"),
                "1.0.0",
                lambda v: validate_nonblank_str(v, field_name="codegen_openapi_version"),
            ),
            (
                "codegen_protobuf_package",
                ("codegen_protobuf_package", "codegen-protobuf-package"),
                "vertebra.v1",
                lambda v: validate_protobuf_package(v, field_name="codegen_protobuf_package"),
            ),
            (
                "codegen_protobuf_service",
                ("codegen_protobuf_service", "codegen-protobuf-service"),
                "VertebraService",
                lambda v: validate_protobuf_service(v, field_name="codegen_protobuf_service"),
            ),
            (
                "codegen_csrf_cookie_name",
                ("codegen_csrf_cookie_name", "codegen-csrf-cookie-name"),
                "vtb_csrf",
                lambda v: validate_nonblank_str(v, field_name="codegen_csrf_cookie_name"),
            ),
            (
                "codegen_csrf_header_name",
                ("codegen_csrf_header_name", "codegen-csrf-header-name"),
                "x-csrf-token",
                lambda v: validate_nonblank_str(v, field_name="codegen_csrf_header_name"),
            ),
            (
                "frontend_root",
                ("frontend_root", "frontend-root", "js_dir", "js-dir"),
                ".",
                lambda v: _normalize_relative_path(v, field_name="frontend_root", allow_dot=True),
            ),
            ("title", ("title",), "Vertebra", None),
            ("root_id", ("root_id", "root-id"), "app", None),
        )
        string_values: dict[str, str] = {}
        for field_name, keys, default, normalizer in string_specs:
            val = _read_conflicting_string(vertebra_cfg, keys, field_name=field_name, normalizer=normalizer)
            string_values[field_name] = val if val is not None else default
        html_template = _read_conflicting_string(
            vertebra_cfg,
            ("html_template", "html-template"),
            field_name="html_template",
            normalizer=lambda v: _normalize_relative_path(v, field_name="html_template"),
        )

        js_section_raw: object = vertebra_cfg.get("js", {})
        if not isinstance(js_section_raw, dict):
            raise ValueError("[tool.vertebra.js] must be a TOML table")
        js_section: dict[str, Any] = js_section_raw
        tsconfig_raw = js_section.get("tsconfig", "")
        if not isinstance(tsconfig_raw, str):
            raise ValueError("[tool.vertebra.js].tsconfig must be a string")
        tsgo_version_raw = js_section.get("tsgo-version", js_section.get("tsgo_version", ""))
        if not isinstance(tsgo_version_raw, str):
            raise ValueError("[tool.vertebra.js].tsgo_version must be a string")

        js = JsConfig(
            dependencies=tuple(js_section.get("dependencies", ())),
            dev_dependencies=tuple(js_section.get("dev-dependencies") or js_section.get("dev_dependencies", ())),
            tsconfig=tsconfig_raw.strip(),
            tsgo_version=tsgo_version_raw.strip(),
        )
        precompress = vertebra_cfg.get("precompress", True)
        if not isinstance(precompress, bool):
            raise ValueError("precompress must be true or false")

        config = cls(
            entry=entry,
            outdir=vertebra_cfg.get("outdir", "dist"),
            bundler=vertebra_cfg.get("bundler", "native"),
            dev_port=dev_port,
            codegen=bool(vertebra_cfg.get("codegen", False)),
            app=vertebra_cfg.get("app", ""),
            js=js,
            entries=entries,
            api_base_url=vertebra_cfg.get("api_base_url", vertebra_cfg.get("api-base-url", "")),
            asset_base_url=vertebra_cfg.get("asset_base_url", vertebra_cfg.get("asset-base-url", "./")),
            precompress=precompress,
            codegen_targets=codegen_targets,
            entry_configs=entry_configs,
            codegen_output=string_values["codegen_output"],
            frontend_root=string_values["frontend_root"],
            title=string_values["title"],
            root_id=string_values["root_id"],
            html_template=html_template,
            codegen_enable_typescript=codegen_enables["codegen_enable_typescript"],
            codegen_enable_routes=codegen_enables["codegen_enable_routes"],
            codegen_enable_manifest=codegen_enables["codegen_enable_manifest"],
            codegen_enable_procedures=codegen_enables["codegen_enable_procedures"],
            codegen_enable_inertia_types=codegen_enables["codegen_enable_inertia_types"],
            codegen_enable_asyncapi=codegen_enables["codegen_enable_asyncapi"],
            codegen_enable_channels=codegen_enables["codegen_enable_channels"],
            codegen_enable_zod=codegen_enables["codegen_enable_zod"],
            codegen_enable_valibot=codegen_enables["codegen_enable_valibot"],
            codegen_enable_openapi=codegen_enables["codegen_enable_openapi"],
            codegen_enable_protobuf=codegen_enables["codegen_enable_protobuf"],
            codegen_only_routes=codegen_only_routes,
            codegen_exclude_routes=codegen_exclude_routes,
            codegen_openapi_title=string_values["codegen_openapi_title"],
            codegen_openapi_version=string_values["codegen_openapi_version"],
            codegen_protobuf_package=string_values["codegen_protobuf_package"],
            codegen_protobuf_service=string_values["codegen_protobuf_service"],
            codegen_csrf_cookie_name=string_values["codegen_csrf_cookie_name"],
            codegen_csrf_header_name=string_values["codegen_csrf_header_name"],
        )
        _ = config.resolved_entries
        return config


def validate_nonblank_str(raw: object, *, field_name: str) -> str:
    """Validate that *raw* is a non-blank string and return its stripped value."""
    if not isinstance(raw, str) or not raw.strip():
        msg = f"{field_name} must be a non-empty string"
        raise ValueError(msg)
    return raw.strip()


def validate_route_patterns(raw: object, *, field_name: str) -> tuple[str, ...]:
    """Validate a sequence of non-blank route filter strings and return a tuple."""
    if isinstance(raw, (str, bytes, bytearray)) or not isinstance(raw, Sequence):
        msg = f"{field_name} must be a list of non-empty strings"
        raise ValueError(msg)
    patterns: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            msg = f"{field_name} entries must be non-empty strings"
            raise ValueError(msg)
        patterns.append(item.strip())
    return tuple(patterns)


def validate_protobuf_package(raw: object, *, field_name: str) -> str:
    """Validate a single-segment or dotted Protobuf package identifier."""
    cleaned = validate_nonblank_str(raw, field_name=field_name)
    if not _PROTOBUF_PACKAGE_RE.fullmatch(cleaned):
        msg = f"{field_name} {raw!r} must be a valid Protobuf package identifier"
        raise ValueError(msg)
    return cleaned


def validate_protobuf_service(raw: object, *, field_name: str) -> str:
    """Validate a single Protobuf service identifier."""
    cleaned = validate_nonblank_str(raw, field_name=field_name)
    if not _PROTOBUF_SERVICE_RE.fullmatch(cleaned):
        msg = f"{field_name} {raw!r} must be a valid Protobuf service identifier"
        raise ValueError(msg)
    return cleaned


def _read_conflicting_option[T](
    cfg: dict[str, Any],
    keys: tuple[str, ...],
    *,
    field_name: str,
    parser: Callable[[object, str], T],
) -> T | None:
    """Read an option across alias TOML keys, validating via *parser* and rejecting conflicts."""
    resolved: T | None = None
    resolved_key: str | None = None
    for key in keys:
        if key not in cfg:
            continue
        parsed = parser(cfg[key], key)
        if resolved_key is not None and parsed != resolved:
            msg = f"Conflicting values for {field_name}: {resolved_key!r} and {key!r}"
            raise ValueError(msg)
        resolved = parsed
        resolved_key = key
    return resolved


def _parse_bool_option(field_name: str) -> Callable[[object, str], bool]:
    """Return a parser enforcing boolean TOML option values."""

    def _parse(raw: object, key: str) -> bool:
        if not isinstance(raw, bool):
            msg = f"{field_name} ({key!r}) must be true or false"
            raise ValueError(msg)
        return raw

    return _parse


def _read_conflicting_string(
    cfg: dict[str, Any],
    keys: tuple[str, ...],
    *,
    field_name: str,
    normalizer: Callable[[str], str] | None = None,
) -> str | None:
    """Read a string option across alias TOML keys, rejecting non-strings and conflicting values."""

    def _parse(raw: object, key: str) -> str:
        if not isinstance(raw, str):
            msg = f"{field_name} ({key!r}) must be a string"
            raise ValueError(msg)
        return normalizer(raw) if normalizer is not None else raw

    return _read_conflicting_option(cfg, keys, field_name=field_name, parser=_parse)


def _reject_symlink_segments(
    base: Path,
    relative_posix: str,
    *,
    field_name: str,
    require_dir: bool = False,
) -> None:
    """Walk each segment of *relative_posix* under *base* and reject symbolic links."""
    current = base
    for part in PurePosixPath(relative_posix).parts:
        current = current / part
        if current.is_symlink():
            msg = f"{field_name} {relative_posix!r} must not traverse symbolic links"
            raise ValueError(msg)
        if require_dir and current.exists() and not current.is_dir():
            msg = f"{field_name} {relative_posix!r} must resolve to a directory"
            raise ValueError(msg)


def _normalize_relative_path(raw: str, *, field_name: str, allow_dot: bool = False) -> str:
    """Validate and normalize a relative POSIX path, optionally preserving ``"."``."""
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{field_name} must be a non-empty relative path"
        raise ValueError(msg)
    if cleaned.startswith(("/", "\\")) or "\\" in cleaned:
        msg = f"{field_name} {raw!r} must be a relative POSIX path"
        raise ValueError(msg)
    path = PurePosixPath(cleaned)
    if path.is_absolute() or (allow_dot and Path(cleaned).is_absolute()) or any(part == ".." for part in path.parts):
        suffix = "directory" if allow_dot else "or output directory"
        msg = f"{field_name} {raw!r} must not escape the project {suffix}"
        raise ValueError(msg)
    parts = [part for part in path.parts if part not in ("", ".")]
    if not parts:
        if allow_dot:
            return "."
        msg = f"{field_name} {raw!r} must name a file path"
        raise ValueError(msg)
    return "/".join(parts)


def _validate_entry_config(entry: BuildEntryConfig) -> BuildEntryConfig:
    """Validate a BuildEntryConfig and return a normalized instance."""
    normalized_src = _normalize_relative_path(entry.src, field_name="entry src")
    if entry.target not in _VALID_ENTRY_TARGETS:
        valid = ", ".join(sorted(_VALID_ENTRY_TARGETS))
        msg = f"Invalid build entry target {entry.target!r}; expected one of: {valid}"
        raise ValueError(msg)
    normalized_output: str | None = None
    if entry.output is not None:
        normalized_output = _normalize_relative_path(entry.output, field_name="entry output")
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
        target: EntryTarget
        if raw_target == "service-worker":
            target = "service-worker"
        elif raw_target == "worker":
            target = "worker"
        else:
            target = "browser"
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
