"""Progressive skill catalog and filesystem disclosure for Model Context Protocol.

This module provides SkillCatalog, FilesystemSkillSource, Skill, and SkillFile
to load and serve skill packages with SHA-256 integrity verification.
"""

import hashlib
import io
import logging
import math
import mimetypes
import os
import re
import stat
import tempfile
import threading
import zipfile
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import ExitStack
from functools import lru_cache
from pathlib import Path
from typing import Any, Protocol, cast, runtime_checkable

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import CallableShape, callable_shape
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.mcp.models import MCPIcon, ResourceEntry, coerce_mcp_icons
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.typing import ImproperConfigurationError, VertebraError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import import_optional

__all__ = [
    "SKILL_EXPORT_MAX_ARCHIVE_BYTES",
    "SKILL_EXPORT_MAX_DESCRIPTION_LEN",
    "SKILL_EXPORT_MAX_FILES",
    "SKILL_EXPORT_MAX_NAME_LEN",
    "SKILL_EXPORT_MAX_SKILL_MD_CHARS",
    "SKILL_FILE_NAME",
    "SKILL_URI_PREFIX",
    "AsyncSkillSource",
    "FilesystemSkillSource",
    "MCPSkillsConfig",
    "Skill",
    "SkillAccessError",
    "SkillCatalog",
    "SkillFile",
    "SkillIntegrityError",
    "SkillZipExportEntry",
    "SkillZipExportResult",
    "SyncSkillSource",
    "export_skill_zips",
    "parse_skill_frontmatter",
]

_logger = logging.getLogger(__name__)

SKILL_URI_PREFIX: str = "skill://"
SKILL_FILE_NAME: str = "SKILL.md"
SKILL_EXPORT_MAX_NAME_LEN: int = 64
SKILL_EXPORT_MAX_DESCRIPTION_LEN: int = 1024
SKILL_EXPORT_MAX_SKILL_MD_CHARS: int = 500_000
SKILL_EXPORT_MAX_FILES: int = 100
SKILL_EXPORT_MAX_ARCHIVE_BYTES: int = 1_048_576

_SKILL_EXPORT_NAME_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$")
_ZIP_FIXED_TIMESTAMP = (1980, 1, 1, 0, 0, 0)
_ZIP_FILE_MODE_ATTR = 0o644 << 16
_EXPORT_SOURCE_MAX_SKILL_MD_BYTES = 2_097_152

type SkillResourceAuthorizer = Callable[[AgentContext, str], bool | Awaitable[bool]]


class SkillIntegrityError(Exception):
    """Raised when a skill file fails SHA-256 digest verification."""


class SkillAccessError(VertebraError, PermissionError):
    """Raised when skill directory listing or path access violates policy."""


class SkillFile(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable descriptor of a single file in a skill package."""

    path: str
    """Relative POSIX path of the file inside the skill directory."""
    digest: str
    """Expected `sha256:<hex>` integrity digest verified on read."""
    size_bytes: int
    """File size in bytes enforced against `max_bytes_per_skill`."""
    mime_type: str = "text/markdown"
    """Detected IANA media type of the skill file."""
    content_bytes: bytes | None = None
    """Optional in-memory file payload for synthetic skills."""
    real_path: str | None = None
    """Resolved filesystem path for on-disk skill files."""

    @classmethod
    def from_content(
        cls,
        relative_path: str,
        content: bytes | str,
        *,
        skill_name: str | None = None,
    ) -> "SkillFile":
        """Construct an in-memory ``SkillFile`` with path-traversal validation, digest, size, and MIME type."""
        cls._validate_relative_path(relative_path)
        if skill_name is not None:
            _validate_skill_slug(skill_name)
        raw_bytes = content.encode("utf-8") if isinstance(content, str) else bytes(content)
        mime, _ = mimetypes.guess_type(relative_path)
        return cls(
            path=relative_path,
            digest=f"sha256:{hashlib.sha256(raw_bytes).hexdigest()}",
            size_bytes=len(raw_bytes),
            mime_type="text/markdown"
            if relative_path.endswith(f"/{SKILL_FILE_NAME}") or relative_path == SKILL_FILE_NAME
            else mime or "application/octet-stream",
            content_bytes=raw_bytes,
            real_path=None,
        )

    @staticmethod
    def _validate_relative_path(relative_path: str) -> None:
        if not relative_path:
            msg = "Skill file relative path must be a non-empty string"
            raise ValueError(msg)
        if relative_path.startswith("/") or relative_path.endswith("/") or has_invalid_skill_uri_chars(relative_path):
            msg = f"Invalid skill file relative path: {relative_path!r}"
            raise ValueError(msg)
        segments = relative_path.split("/")
        if any(not seg or seg in {".", ".."} for seg in segments):
            msg = f"Path traversal or empty segment rejected in skill file path: {relative_path!r}"
            raise ValueError(msg)


class Skill(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable representation of an MCP progressive skill package."""

    name: str
    """Unique skill slug used in `skill://<name>` URIs."""
    description: str
    """One-line summary advertised in the compact skill catalog."""
    body: str
    """Full Markdown instructions loaded from `SKILL.md`."""
    title: str | None = None
    """Optional human-readable display title for the skill."""
    tags: tuple[str, ...] = ()
    """Filterable discovery tags extracted from frontmatter or explicit builder options."""
    icons: tuple[MCPIcon, ...] = ()
    """Optional SEP-1865 icon descriptors advertised alongside the skill."""
    meta: dict[str, Any] = msgspec.field(default_factory=dict)
    """Optional ``_meta`` extension payload associated with the skill."""
    files: dict[str, SkillFile] = msgspec.field(default_factory=dict)
    """Map of relative file paths to `SkillFile` descriptors within the skill bundle."""
    frontmatter: dict[str, Any] = msgspec.field(default_factory=dict)
    """Parsed YAML frontmatter metadata from `SKILL.md`."""
    resource_path: str | None = None
    """Optional hierarchical path whose final segment is the skill's name."""
    directories: tuple[str, ...] = ()
    """Known relative directories, including empty directories in filesystem packages."""
    dynamic_resources: bool = False
    """The source explicitly disclaims a stable digest manifest for this skill."""
    manifest_complete: bool = True
    """The source captured every readable file within its configured limits."""

    @classmethod
    def from_content(
        cls,
        skill_md: str | bytes,
        files: Mapping[str, bytes | str | SkillFile] | None = None,
        *,
        resource_path: str | None = None,
    ) -> "Skill":
        """Construct an in-memory ``Skill`` by parsing ``SKILL.md`` frontmatter and optional auxiliary files."""
        if isinstance(skill_md, bytes):
            raw_bytes = skill_md
            try:
                text = skill_md.decode("utf-8")
            except UnicodeDecodeError as exc:
                msg = f"SKILL.md is not valid UTF-8: {exc}"
                raise ValueError(msg) from exc
        else:
            text = skill_md
            raw_bytes = skill_md.encode("utf-8")

        frontmatter, body = parse_skill_frontmatter(text)
        raw_name = frontmatter.get("name")
        if not isinstance(raw_name, str) or not raw_name.strip():
            msg = "SKILL.md frontmatter must declare a non-empty string 'name'"
            raise ValueError(msg)
        name = raw_name.strip()
        _validate_skill_slug(name)

        raw_description = frontmatter.get("description")
        if not isinstance(raw_description, str) or not raw_description.strip():
            msg = f"Skill {name!r} frontmatter must declare a non-empty string 'description'"
            raise ValueError(msg)
        description = raw_description.strip()

        built_files: dict[str, SkillFile] = {
            SKILL_FILE_NAME: SkillFile.from_content(SKILL_FILE_NAME, raw_bytes, skill_name=name)
        }
        if files:
            for rel_path, item in files.items():
                if rel_path == SKILL_FILE_NAME:
                    msg = "files mapping must not override 'SKILL.md'"
                    raise ValueError(msg)
                if isinstance(item, SkillFile):
                    SkillFile._validate_relative_path(rel_path)
                    if item.path != rel_path:
                        msg = f"SkillFile path {item.path!r} does not match mapping key {rel_path!r}"
                        raise ValueError(msg)
                    built_files[rel_path] = item
                else:
                    built_files[rel_path] = SkillFile.from_content(rel_path, item, skill_name=name)

        raw_fm_title = frontmatter.get("title")
        resolved_title = str(raw_fm_title) if raw_fm_title is not None else None
        return cls(
            name=name,
            description=description,
            body=body,
            title=resolved_title,
            tags=_extract_skill_tags(frontmatter),
            icons=_extract_skill_icons(frontmatter),
            meta=_extract_skill_meta(frontmatter),
            files=built_files,
            frontmatter=frontmatter,
            resource_path=resource_path,
        )

    @classmethod
    def build(
        cls,
        name: str,
        description: str,
        *,
        body: str = "",
        title: str | None = None,
        tags: Sequence[str] = (),
        icons: Sequence[MCPIcon | Mapping[str, Any]] = (),
        meta: Mapping[str, Any] | None = None,
        files: Mapping[str, bytes | str | SkillFile] | None = None,
        frontmatter: Mapping[str, Any] | None = None,
        resource_path: str | None = None,
        dynamic_resources: bool = False,
    ) -> "Skill":
        """Construct an in-memory Skill, calculating SHA-256 digests for all files."""
        fm_dict = dict(frontmatter or {})
        raw_fm_title = fm_dict.get("title")
        resolved_title = title if title is not None else (str(raw_fm_title) if raw_fm_title is not None else None)
        resolved_tags = _extract_skill_tags(fm_dict, tags)
        resolved_icons = _extract_skill_icons(fm_dict, icons)
        resolved_meta = _extract_skill_meta(fm_dict, meta)
        built_files: dict[str, SkillFile] = {}
        if files:
            for rel_path, raw in files.items():
                SkillFile._validate_relative_path(rel_path)
                if isinstance(raw, SkillFile):
                    if raw.path != rel_path:
                        msg = f"SkillFile path {raw.path!r} does not match mapping key {rel_path!r}"
                        raise ValueError(msg)
                    built_files[rel_path] = raw
                else:
                    content = raw.encode("utf-8") if isinstance(raw, str) else raw
                    built_files[rel_path] = describe_skill_file(rel_path, content)
        return cls(
            name=name,
            description=description,
            body=body,
            title=resolved_title,
            tags=resolved_tags,
            icons=resolved_icons,
            meta=resolved_meta,
            files=built_files,
            frontmatter=fm_dict,
            resource_path=resource_path,
            dynamic_resources=dynamic_resources,
        )


class SyncSkillSource(Protocol):
    """Protocol for synchronous sources providing skill packages."""

    def load_skills(self) -> Sequence[Skill]:
        """Load and return all discovered skills."""
        ...


@runtime_checkable
class AsyncSkillSource(Protocol):
    """Protocol for async request-aware sources providing skill packages."""

    async def list_skills(self, context: AgentContext | None) -> Sequence[Skill]:
        """Return all skills visible to ``context``; names must be unique within the result."""
        ...

    async def get_skill(self, context: AgentContext | None, name: str) -> Skill | None:
        """Return the skill named ``name`` visible to ``context``, or ``None``."""
        ...

    async def read_file(self, context: AgentContext | None, skill: Skill, file: SkillFile) -> bytes:
        """Return raw file bytes for ``file`` belonging to ``skill``."""
        ...


def parse_skill_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    """Parse YAML frontmatter delimited by triple-dash markers."""
    if not text.startswith("---"):
        return {}, text

    lines = text.splitlines(keepends=True)
    if not lines or lines[0].rstrip() != "---":
        return {}, text

    closing_idx = -1
    for idx in range(1, len(lines)):
        if lines[idx].rstrip() == "---":
            closing_idx = idx
            break

    if closing_idx == -1:
        return {}, text

    frontmatter_lines = lines[1:closing_idx]
    body = "".join(lines[closing_idx + 1 :])
    source = "".join(frontmatter_lines)
    if len(source) > _MAX_FRONTMATTER_CHARS:
        return {}, body
    yaml = import_optional("yaml")
    if yaml is not None:
        try:
            loaded = yaml.load(source, Loader=_json_yaml_loader())
            if isinstance(loaded, dict) and is_json_skill_metadata(loaded):
                return cast("dict[str, Any]", loaded), body
        except (yaml.YAMLError, RecursionError):
            pass
        return {}, body

    data: dict[str, Any] = {}
    current_key: str | None = None

    for line in frontmatter_lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        if stripped.startswith("- ") and current_key is not None:
            val = stripped[2:].strip().strip("\"'")
            if not isinstance(data.get(current_key), list):
                data[current_key] = []
            data[current_key].append(val)
            continue

        match = re.match(r"^([a-zA-Z0-9_\-]+)\s*:\s*(.*)$", stripped)
        if match:
            key, val = match.group(1), match.group(2).strip()
            if not val:
                data[key] = []
                current_key = key
            else:
                current_key = None
                if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
                    data[key] = val[1:-1]
                elif val.lower() == "true":
                    data[key] = True
                elif val.lower() == "false":
                    data[key] = False
                elif val.isdigit():
                    data[key] = int(val)
                elif re.match(r"^-?\d+\.\d+$", val):
                    data[key] = float(val)
                elif val.startswith("[") and val.endswith("]"):
                    items = [it.strip().strip("\"'") for it in val[1:-1].split(",") if it.strip()]
                    data[key] = items
                else:
                    data[key] = val

    return data, body


def has_invalid_skill_uri_chars(value: str) -> bool:
    """Return True when a skill name, path, or URI contains control or reserved query/fragment characters."""
    return any(ord(ch) < 32 or ord(ch) == 127 or ch in "?#\\" for ch in value)


def is_json_skill_metadata(value: dict[str, Any]) -> bool:
    """Test whether skill metadata is an acyclic bounded JSON mapping."""
    return _is_json_value(value, [16_384])


def describe_skill_file(path: str, content: bytes, *, real_path: str | None = None) -> SkillFile:
    """Describe the exact bytes represented by a skill resource."""
    mime, _ = mimetypes.guess_type(path)
    return SkillFile(
        path=path,
        digest=f"sha256:{hashlib.sha256(content).hexdigest()}",
        size_bytes=len(content),
        mime_type="text/markdown"
        if path.endswith(f"/{SKILL_FILE_NAME}") or path == SKILL_FILE_NAME
        else mime or "application/octet-stream",
        content_bytes=content if real_path is None else None,
        real_path=real_path,
    )


class FilesystemSkillSource:
    """Discovers skills from directories on the local filesystem.

    Dot-prefixed subdirectories and files are skipped during directory scans.
    """

    def __init__(
        self,
        base_paths: Sequence[str | Path],
        max_files_per_skill: int = 128,
        max_bytes_per_skill: int = 2_097_152,
        exclude_skills: Sequence[str] = (),
    ) -> None:
        self.base_paths = [_resolve_skill_base_path(p) for p in base_paths]
        self.max_files_per_skill = require_positive_int(max_files_per_skill, "max_files_per_skill")
        self.max_bytes_per_skill = require_positive_int(max_bytes_per_skill, "max_bytes_per_skill")
        self.exclude_skills: frozenset[str] = frozenset(_normalize_exclude_skills(exclude_skills))

    def load_skills(self) -> list[Skill]:
        """Scan directories and load skills with verified digests."""
        skills: list[Skill] = []
        for source in self.base_paths:
            if not source.is_dir() or source.is_symlink():
                continue
            root = source.resolve()
            for directory, subdirectories, files in os.walk(root):
                subdirectories[:] = sorted(name for name in subdirectories if not name.startswith("."))
                skill_dir = Path(directory)
                if skill_dir == root or SKILL_FILE_NAME not in files:
                    continue
                if skill := self._load_directory(skill_dir, root):
                    skills.append(skill)
        return skills

    async def list_skills(self, context: AgentContext | None = None) -> list[Skill]:
        """Asynchronously scan configured directories and return discovered skills."""
        del context
        return await run_sync(self.load_skills)

    async def get_skill(self, context: AgentContext | None, name: str) -> Skill | None:
        """Asynchronously retrieve the first filesystem skill matching ``name``."""
        for skill in await self.list_skills(context):
            if skill.name == name:
                return skill
        return None

    async def read_file(self, context: AgentContext | None, skill: Skill, file: SkillFile) -> bytes:
        """Read bytes for ``file`` from memory or its resolved local filesystem path."""
        del context, skill
        if file.content_bytes is not None:
            return file.content_bytes
        if file.real_path is not None:
            return await run_sync(self._read_rooted_file, file.real_path, file.size_bytes)
        raise FileNotFoundError(f"No storage found for file '{file.path}'")

    def _read_rooted_file(self, real_path: str, size_bytes: int) -> bytes:
        candidate = Path(real_path)
        abs_candidate = candidate if candidate.is_absolute() else candidate.absolute()
        if ".." in abs_candidate.parts:
            raise SkillAccessError("Skill file path escapes configured root")
        for source in self.base_paths:
            if source.is_symlink():
                continue
            root = source.resolve()
            if abs_candidate.is_relative_to(root) and abs_candidate != root:
                return _read_local_file(abs_candidate, size_bytes, root=root)
        raise SkillAccessError("Skill file path escapes configured root")

    def _load_directory(self, skill_dir: Path, root: Path) -> Skill | None:
        if skill_dir.name in self.exclude_skills or _has_symlink_ancestor(skill_dir, root):
            return None
        skill_md = skill_dir / SKILL_FILE_NAME
        if skill_md.is_symlink():
            return None
        try:
            raw = _read_local_file(skill_md, self.max_bytes_per_skill, root=root)
            if len(raw) > self.max_bytes_per_skill:
                return None
            frontmatter, body = parse_skill_frontmatter(raw.decode("utf-8"))
        except (OSError, SkillAccessError, UnicodeError):
            return None
        skill_name = str(frontmatter.get("name") or skill_dir.name)
        if skill_name.strip() in self.exclude_skills:
            return None
        files = {SKILL_FILE_NAME: describe_skill_file(SKILL_FILE_NAME, raw, real_path=str(skill_md))}
        directories: list[str] = []
        total_bytes = len(raw)
        complete = True
        for dirpath, subdirs, filenames in os.walk(skill_dir):
            subdirs[:] = sorted(name for name in subdirs if not name.startswith("."))
            current_dir = Path(dirpath)
            if current_dir != skill_dir:
                if _has_symlink_ancestor(current_dir, root):
                    subdirs.clear()
                    continue
                directories.append(current_dir.relative_to(skill_dir).as_posix())
            for filename in sorted(filenames):
                if filename.startswith("."):
                    continue
                path = current_dir / filename
                if path == skill_md or _has_symlink_ancestor(path, root):
                    continue
                if not path.is_file():
                    continue
                rel = path.relative_to(skill_dir).as_posix()
                if len(files) >= self.max_files_per_skill:
                    complete = False
                    break
                try:
                    content = _read_local_file(path, self.max_bytes_per_skill - total_bytes, root=root)
                except (OSError, SkillAccessError):
                    complete = False
                    continue
                total_bytes += len(content)
                if total_bytes > self.max_bytes_per_skill:
                    complete = False
                    break
                files[rel] = describe_skill_file(rel, content, real_path=str(path))
            if not complete and (len(files) >= self.max_files_per_skill or total_bytes > self.max_bytes_per_skill):
                break
        raw_fm_title = frontmatter.get("title")
        return Skill(
            name=skill_name,
            description=str(frontmatter.get("description") or ""),
            body=body,
            title=str(raw_fm_title) if raw_fm_title is not None else None,
            tags=_extract_skill_tags(frontmatter),
            icons=_extract_skill_icons(frontmatter),
            meta=_extract_skill_meta(frontmatter),
            files=files,
            frontmatter=frontmatter,
            resource_path=skill_dir.relative_to(root).as_posix(),
            directories=tuple(directories),
            manifest_complete=complete,
        )


class MCPSkillsConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for MCP progressive skill discovery."""

    paths: tuple[str | Path, ...] = (".agents/skills",)
    """Filesystem directories scanned for `<skill>/SKILL.md` packages."""
    sources: tuple[Any, ...] = ()
    """Additional `SyncSkillSource` or `AsyncSkillSource` providers supplying programmatic skills."""
    directory_read: bool = True
    """Allow clients to list relative file paths inside `skill://<name>/` directories."""
    expose_as_prompts: bool = False
    """Project discovered skills into `prompts/list` and `prompts/get` when true."""
    list_changed: bool = True
    """Advertise and emit `notifications/skills/list_changed` when the catalog mutates."""
    max_files_per_skill: int = 128
    """Maximum number of files indexed per skill directory."""
    max_bytes_per_skill: int = 2_097_152
    """Maximum cumulative byte budget (`2 MiB` default) allowed per skill package."""
    authorize: SkillResourceAuthorizer | None = None
    """Optional per-URI access check for the stateless Skills extension."""
    exclude_skills: tuple[str, ...] = ()
    """Directory names or frontmatter skill names excluded from discovery and export."""

    def __post_init__(self) -> None:
        """Validate positive integer file and byte budgets and normalize excluded skill names."""
        require_positive_int(self.max_files_per_skill, "MCPSkillsConfig.max_files_per_skill")
        require_positive_int(self.max_bytes_per_skill, "MCPSkillsConfig.max_bytes_per_skill")
        normalized = _normalize_exclude_skills(self.exclude_skills, field_name="MCPSkillsConfig.exclude_skills")
        msgspec.structs.force_setattr(self, "exclude_skills", normalized)

    def resolved_paths(self) -> tuple[Path, ...]:
        """Return configured skill search paths resolved against ``VERTEBRA_APP_ROOT`` when active."""
        return tuple(_resolve_skill_base_path(p) for p in self.paths)


class SkillZipExportEntry(msgspec.Struct, frozen=True, kw_only=True):
    """Metadata describing one exported skill ZIP archive."""

    name: str
    """Validated skill slug and archive stem."""
    path: Path
    """Filesystem path of the written ``<name>.zip`` archive."""
    file_count: int
    """Total number of files archived inside the ZIP bundle."""
    archive_bytes: int
    """Compressed archive size in bytes."""
    sha256: str
    """Lowercase hexadecimal SHA-256 digest of the archive bytes."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize this export entry into a JSON-compatible dictionary."""
        return {
            "name": self.name,
            "path": str(self.path),
            "file_count": self.file_count,
            "archive_bytes": self.archive_bytes,
            "sha256": self.sha256,
        }


class SkillZipExportResult(msgspec.Struct, frozen=True, kw_only=True):
    """Summary returned by :func:`export_skill_zips`."""

    output_dir: Path
    """Directory containing exported ``<name>.zip`` archives."""
    skills: tuple[SkillZipExportEntry, ...]
    """Exported archive entries sorted by skill name."""
    excluded: tuple[str, ...]
    """Sorted skill or directory names skipped by exclusion rules."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize this export result into a JSON-compatible dictionary."""
        return {
            "output_dir": str(self.output_dir),
            "skills": [entry.to_dict() for entry in self.skills],
            "excluded": list(self.excluded),
        }


class SkillCatalog:
    """Catalog of active skills providing progressive disclosure and digest verification."""

    def __init__(
        self,
        skills: Sequence[Skill] = (),
        telemetry: AgentTelemetryRecorder | None = None,
        *,
        sources: Sequence[SyncSkillSource | AsyncSkillSource] = (),
        config: MCPSkillsConfig | None = None,
        directory_read: bool | None = None,
        expose_as_prompts: bool | None = None,
        list_changed: bool | None = None,
    ) -> None:
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.config = config
        self._exclude_skills: frozenset[str] = frozenset(config.exclude_skills) if config is not None else frozenset()
        self._sources: list[SyncSkillSource | AsyncSkillSource] = list(sources)
        self.directory_read: bool = (
            directory_read if directory_read is not None else (config.directory_read if config is not None else True)
        )
        self.expose_as_prompts: bool = (
            expose_as_prompts
            if expose_as_prompts is not None
            else (config.expose_as_prompts if config is not None else False)
        )
        self.list_changed: bool = (
            list_changed if list_changed is not None else (config.list_changed if config is not None else True)
        )
        self._lock = threading.Lock()
        self._listeners: list[tuple[Callable[..., Any], CallableShape]] = []
        self._generation = 0
        self._manual_skills: dict[str, Skill] = {s.name: s for s in skills}
        self._manual_wire_skills: dict[str, Skill] = {s.resource_path or s.name: s for s in skills}
        self._wire_source_skills: dict[str, Skill] = {}
        self._per_source_static: dict[int, list[Skill]] = {}
        self._skill_sources: dict[int, FilesystemSkillSource] = {}
        self._file_sources: dict[int, FilesystemSkillSource] = {}
        if self._sources:
            source_tuple = tuple(self._sources)
            source_skills, wire_skills, per_source = self._load_from_sources(
                source_tuple,
                exclude_skills=self._exclude_skills,
            )
            self._wire_source_skills = wire_skills
            self._per_source_static = per_source
            self._skill_sources, self._file_sources = self._index_filesystem_sources(source_tuple, per_source)
        else:
            source_skills = {}
        self._skills: dict[str, Skill] = {**source_skills, **self._manual_skills}

    @property
    def generation(self) -> int:
        """Return the change counter, increased once per catalog change before listeners run."""
        with self._lock:
            return self._generation

    @property
    def sources(self) -> tuple[SyncSkillSource | AsyncSkillSource, ...]:
        """Return configured skill sources in priority order."""
        with self._lock:
            return tuple(self._sources)

    @property
    def has_dynamic_sources(self) -> bool:
        """Return True when the catalog includes at least one request-aware async skill source."""
        with self._lock:
            return any(_is_dynamic_async_source(src) for src in self._sources)

    @classmethod
    def coerce(
        cls,
        value: "MCPSkillsConfig | SkillCatalog | None",
        *,
        telemetry: AgentTelemetryRecorder | None = None,
    ) -> "SkillCatalog | None":
        """Normalize ``MCPSkillsConfig | SkillCatalog | None`` into a ``SkillCatalog`` or ``None``."""
        if value is None:
            return None
        if isinstance(value, cls):
            return value
        if isinstance(value, MCPSkillsConfig):
            return cls.from_config(value, telemetry=telemetry)
        raise TypeError(f"Expected MCPSkillsConfig, SkillCatalog, or None; got {type(value).__name__}")

    @classmethod
    def from_config(
        cls,
        config: MCPSkillsConfig,
        telemetry: AgentTelemetryRecorder | None = None,
    ) -> "SkillCatalog":
        """Instantiate a SkillCatalog from an MCPSkillsConfig."""
        sources: list[SyncSkillSource | AsyncSkillSource] = [
            FilesystemSkillSource(
                base_paths=config.resolved_paths(),
                max_files_per_skill=config.max_files_per_skill,
                max_bytes_per_skill=config.max_bytes_per_skill,
                exclude_skills=config.exclude_skills,
            )
        ]
        sources.extend(
            src
            for src in config.sources
            if callable(getattr(src, "load_skills", None)) or isinstance(src, AsyncSkillSource)
        )
        return cls(telemetry=telemetry, sources=sources, config=config)

    def add_listener(self, listener: Callable[..., Any]) -> None:
        """Register a listener invoked when the skill catalog changes.

        A listener that accepts a positional argument receives ``"skills"``; others are called
        with no arguments. The call shape is read once here.
        """
        entry = (listener, callable_shape(listener))
        with self._lock:
            self._listeners.append(entry)

    def notify_list_changed(self) -> None:
        """Advance catalog generation and notify registered listeners of a skill list change."""
        self._notify()

    def register_skill(self, skill: Skill) -> None:
        """Register or replace a skill in the catalog and notify listeners if changed."""
        listeners: list[tuple[Callable[..., Any], CallableShape]] = []
        with self._lock:
            previous = self._skills.get(skill.name)
            self._manual_skills[skill.name] = skill
            self._manual_wire_skills[skill.resource_path or skill.name] = skill
            self._skills[skill.name] = skill
            if previous != skill:
                self._generation += 1
                listeners = list(self._listeners)
        if listeners:
            self._dispatch_listeners(listeners)

    def unregister_skill(self, name: str) -> Skill | None:
        """Remove a skill by name from the catalog, notifying listeners if present."""
        listeners: list[tuple[Callable[..., Any], CallableShape]] = []
        with self._lock:
            self._manual_skills.pop(name, None)
            wire_count = len(self._manual_wire_skills)
            self._manual_wire_skills = {
                key: skill for key, skill in self._manual_wire_skills.items() if skill.name != name
            }
            removed = self._skills.pop(name, None)
            if removed is not None:
                self._generation += 1
                listeners = list(self._listeners)
            elif len(self._manual_wire_skills) != wire_count:
                self._generation += 1
        if listeners:
            self._dispatch_listeners(listeners)
        return removed

    def refresh(self) -> bool:
        """Reload all configured skill sources and fire listeners strictly when contents changed."""
        with self._lock:
            sources = tuple(self._sources)
            exclude_skills = self._exclude_skills
        if not sources:
            return False
        loaded, wire, per_source = self._load_from_sources(sources, exclude_skills=exclude_skills)
        skill_sources, file_sources = self._index_filesystem_sources(sources, per_source)
        listeners: list[tuple[Callable[..., Any], CallableShape]] = []
        with self._lock:
            next_skills = {**loaded, **self._manual_skills}
            wire_changed = wire != self._wire_source_skills
            changed = next_skills != self._skills or wire_changed
            self._per_source_static = per_source
            self._wire_source_skills = wire
            self._skill_sources = skill_sources
            self._file_sources = file_sources
            self._skills = next_skills
            if not changed:
                return False
            self._generation += 1
            listeners = list(self._listeners)
        if listeners:
            self._dispatch_listeners(listeners)
        return True

    def list_wire_skills(self) -> list[Skill]:
        """Return complete skill identities, including distinct skills sharing a name."""
        with self._lock:
            return list({**self._wire_source_skills, **self._manual_wire_skills}.values())

    def list_skills(
        self,
        *,
        tags: Sequence[str] | None = None,
        query: str | None = None,
    ) -> list[Skill]:
        """Return static skills sorted by name, optionally filtered by tag intersection and query substring."""
        with self._lock:
            ordered = [self._skills[key] for key in sorted(self._skills.keys())]
        return _filter_skills(ordered, tags=tags, query=query)

    async def alist_skills(
        self,
        context: AgentContext | None = None,
        *,
        tags: Sequence[str] | None = None,
        query: str | None = None,
    ) -> list[Skill]:
        """Return all skills visible to ``context`` across static and async sources, sorted by name."""
        if not self.has_dynamic_sources:
            return self.list_skills(tags=tags, query=query)
        by_name, _ = await self._acollect_skills(context)
        ordered = [by_name[name][0] for name in sorted(by_name.keys())]
        return _filter_skills(ordered, tags=tags, query=query)

    def get_skill(self, name_or_uri: str) -> Skill | None:
        """Retrieve a static skill by slug name, ``skill://<name>``, or ``skill://<name>/SKILL.md``."""
        with self._lock:
            skill_name = _extract_skill_name(name_or_uri, direct_keys=self._skills)
            if skill_name is None:
                return None
            return self._skills.get(skill_name)

    async def aget_skill(self, context: AgentContext | None, name_or_uri: str) -> Skill | None:
        """Retrieve a skill visible to ``context`` by slug name or canonical ``skill://`` URI."""
        if not self.has_dynamic_sources:
            return self.get_skill(name_or_uri)
        skill_name = _extract_skill_name(name_or_uri)
        if skill_name is None:
            return None
        resolved = await self._aresolve_skill_with_source(context, skill_name)
        return resolved[0] if resolved is not None else None

    def get_file_descriptor(self, uri: str) -> tuple[Skill, SkillFile | None, str] | None:
        """Resolve a ``skill://`` URI against static skills to ``(Skill, SkillFile | None, subpath)``."""
        parsed = _parse_skill_file_uri(uri)
        if parsed is None:
            return None
        skill_name, subpath = parsed
        with self._lock:
            skill = self._skills.get(skill_name)
        if skill is None:
            return None
        return skill, skill.files.get(subpath), subpath

    async def aget_file_descriptor(
        self,
        context: AgentContext | None,
        uri: str,
    ) -> tuple[Skill, SkillFile | None, str] | None:
        """Resolve a ``skill://`` URI visible to ``context`` to ``(Skill, SkillFile | None, subpath)``."""
        if not self.has_dynamic_sources:
            return self.get_file_descriptor(uri)
        parsed = _parse_skill_file_uri(uri)
        if parsed is None:
            return None
        skill_name, subpath = parsed
        skill = await self.aget_skill(context, skill_name)
        if skill is None:
            return None
        return skill, skill.files.get(subpath), subpath

    def resource_entries(self) -> list[ResourceEntry]:
        """Project active static skills and visible skill files into ``ResourceEntry`` descriptors."""
        return self._project_resource_entries(self.list_skills())

    async def aresource_entries(self, context: AgentContext | None = None) -> list[ResourceEntry]:
        """Project skills visible to ``context`` into ``ResourceEntry`` descriptors."""
        if not self.has_dynamic_sources:
            return self.resource_entries()
        return self._project_resource_entries(await self.alist_skills(context))

    def read_directory(self, uri: str) -> list[str]:
        """Return file relative paths belonging to the requested static skill URI."""
        parsed = self._parse_directory_uri(uri)
        if parsed is None:
            return []
        skill_name, subpath = parsed
        with self._lock:
            skill = self._skills.get(skill_name)
        if skill is None:
            return []
        return _list_skill_directory_files(skill, subpath)

    async def aread_directory(self, context: AgentContext | None, uri: str) -> list[str]:
        """Return file relative paths belonging to a skill URI visible to ``context``."""
        if not self.has_dynamic_sources:
            return self.read_directory(uri)
        parsed = self._parse_directory_uri(uri)
        if parsed is None:
            return []
        skill_name, subpath = parsed
        skill = await self.aget_skill(context, skill_name)
        if skill is None:
            return []
        return _list_skill_directory_files(skill, subpath)

    async def read_file(self, uri: str) -> bytes:
        """Read and verify the SHA-256 digest of a static skill file."""
        skill_name, subpath = self._parse_read_uri(uri)
        with self._lock:
            skill = self._skills.get(skill_name)
            source = self._skill_sources.get(id(skill)) if skill is not None else None
        if skill is None:
            raise KeyError(f"Skill '{skill_name}' not found")

        skill_file = skill.files.get(subpath)
        if skill_file is None:
            if subpath == SKILL_FILE_NAME and skill.body:
                with self.telemetry.span_rpc("mcp", f"skill://{skill_name}/{subpath}"):
                    return skill.body.encode("utf-8")
            raise KeyError(f"File '{subpath}' not found in skill '{skill_name}'")

        if source is not None:
            return await self.aread_descriptor(None, uri, skill, skill_file, source=source)
        return await self.read_descriptor(uri, skill_file)

    async def aread_file(self, context: AgentContext | None, uri: str) -> bytes:
        """Read and verify the SHA-256 digest of a skill file visible to ``context``."""
        if not self.has_dynamic_sources:
            return await self.read_file(uri)
        skill_name, subpath = self._parse_read_uri(uri)
        resolved = await self._aresolve_skill_with_source(context, skill_name)
        if resolved is None:
            raise KeyError(f"Skill '{skill_name}' not found")
        skill, source = resolved
        skill_file = skill.files.get(subpath)
        if skill_file is None:
            if subpath == SKILL_FILE_NAME and skill.body:
                with self.telemetry.span_rpc("mcp", f"skill://{skill_name}/{subpath}"):
                    return skill.body.encode("utf-8")
            raise KeyError(f"File '{subpath}' not found in skill '{skill_name}'")
        return await self.aread_descriptor(context, uri, skill, skill_file, source=source)

    async def read_descriptor(self, uri: str, descriptor: SkillFile) -> bytes:
        """Read the manifest's exact bytes under its path and integrity constraints."""
        if descriptor.content_bytes is not None:
            content = descriptor.content_bytes
        elif descriptor.real_path is not None:
            with self._lock:
                fs_source = self._file_sources.get(id(descriptor))
            if fs_source is not None:
                content = await run_sync(fs_source._read_rooted_file, descriptor.real_path, descriptor.size_bytes)
            else:
                content = await run_sync(_read_local_file, descriptor.real_path, descriptor.size_bytes)
        else:
            raise FileNotFoundError(f"No storage found for file '{descriptor.path}'")
        return self._verify_and_record(uri, descriptor, content)

    async def aread_descriptor(
        self,
        context: AgentContext | None,
        uri: str,
        skill: Skill,
        descriptor: SkillFile,
        *,
        source: AsyncSkillSource | None = None,
    ) -> bytes:
        """Read bytes for ``descriptor`` via inline content, ``source.read_file``, or local path with digest verification."""
        resolved_source = source
        if resolved_source is None and descriptor.content_bytes is None and descriptor.real_path is not None:
            with self._lock:
                resolved_source = self._skill_sources.get(id(skill)) or self._file_sources.get(id(descriptor))
        if descriptor.content_bytes is not None:
            content = descriptor.content_bytes
        elif resolved_source is not None:
            content = await resolved_source.read_file(context, skill, descriptor)
        elif descriptor.real_path is not None:
            content = await run_sync(_read_local_file, descriptor.real_path, descriptor.size_bytes)
        else:
            raise FileNotFoundError(f"No storage found for file '{descriptor.path}'")
        return self._verify_and_record(uri, descriptor, content)

    def _verify_and_record(self, uri: str, descriptor: SkillFile, content: bytes) -> bytes:
        actual_digest = f"sha256:{hashlib.sha256(content).hexdigest()}"
        if len(content) != descriptor.size_bytes or actual_digest != descriptor.digest:
            raise SkillIntegrityError(f"Digest or size mismatch for '{uri}'")
        with self.telemetry.span_rpc("mcp", uri):
            return content

    def _project_resource_entries(self, skills: Sequence[Skill]) -> list[ResourceEntry]:
        entries: list[ResourceEntry] = []
        for skill in skills:
            skill_meta = dict(skill.meta) if skill.meta else None
            if not skill.files:
                entries.append(
                    ResourceEntry(
                        uri=f"{SKILL_URI_PREFIX}{skill.name}/{SKILL_FILE_NAME}",
                        name=skill.name,
                        title=skill.title,
                        description=skill.description,
                        mimeType="text/markdown",
                        icons=skill.icons,
                        meta=skill_meta,
                    )
                )
                continue
            for rel_path in sorted(skill.files.keys()):
                if not self.directory_read and rel_path != SKILL_FILE_NAME:
                    continue
                skill_file = skill.files[rel_path]
                is_root = rel_path == SKILL_FILE_NAME
                entries.append(
                    ResourceEntry(
                        uri=f"{SKILL_URI_PREFIX}{skill.name}/{rel_path}",
                        name=skill.name if is_root else f"{skill.name}/{rel_path}",
                        title=skill.title if is_root else None,
                        description=skill.description if is_root else "",
                        mimeType=skill_file.mime_type,
                        icons=skill.icons if is_root else (),
                        meta=skill_meta if is_root else None,
                    )
                )
        return entries

    def _parse_directory_uri(self, uri: str) -> tuple[str, str] | None:
        if not self.directory_read:
            raise SkillAccessError("Skill directory listing is disabled by MCPSkillsConfig.directory_read=False")
        if not uri.startswith(SKILL_URI_PREFIX):
            return None
        if has_invalid_skill_uri_chars(uri):
            raise SkillAccessError(f"Invalid character rejected in skill directory URI: {uri}")
        raw = uri.removeprefix(SKILL_URI_PREFIX).strip("/")
        if ".." in Path(raw).parts:
            raise SkillAccessError(f"Path traversal rejected in skill directory URI: {uri}")
        parts = raw.split("/", 1)
        return parts[0], parts[1] if len(parts) > 1 else ""

    @staticmethod
    def _parse_read_uri(uri: str) -> tuple[str, str]:
        if not uri.startswith(SKILL_URI_PREFIX):
            raise KeyError(f"Invalid skill URI: {uri}")
        if has_invalid_skill_uri_chars(uri):
            raise SkillAccessError(f"Invalid character rejected in skill file URI: {uri}")
        raw = uri.removeprefix(SKILL_URI_PREFIX)
        if ".." in Path(raw).parts:
            raise SkillAccessError(f"Path traversal rejected in skill file URI: {uri}")
        parts = raw.split("/", 1)
        return parts[0], parts[1] if len(parts) > 1 else SKILL_FILE_NAME

    async def _acollect_skills(
        self,
        context: AgentContext | None,
    ) -> tuple[dict[str, tuple[Skill, AsyncSkillSource | None]], dict[str, tuple[Skill, AsyncSkillSource | None]]]:
        with self._lock:
            sources = tuple(self._sources)
            per_source_static = dict(self._per_source_static)
            manual_skills = dict(self._manual_skills)
            manual_wire_skills = dict(self._manual_wire_skills)
            exclude_skills = self._exclude_skills
        by_name: dict[str, tuple[Skill, AsyncSkillSource | None]] = {}
        wire: dict[str, tuple[Skill, AsyncSkillSource | None]] = {}
        for src in sources:
            if _is_dynamic_async_source(src):
                async_src = cast("AsyncSkillSource", src)
                source_skills = await async_src.list_skills(context)
                seen_in_source: set[str] = set()
                for skill in source_skills:
                    if _matched_exclude_name(skill, exclude_skills) is not None:
                        continue
                    if skill.name in seen_in_source:
                        msg = f"AsyncSkillSource {src!r} returned duplicate skill name {skill.name!r}"
                        raise ImproperConfigurationError(msg)
                    seen_in_source.add(skill.name)
                    if skill.name in by_name:
                        _logger.warning(
                            "Skill %r from source %r is shadowed by an earlier source; keeping first definition.",
                            skill.name,
                            src,
                        )
                        continue
                    by_name[skill.name] = (skill, async_src)
                    wire.setdefault(skill.resource_path or skill.name, (skill, async_src))
            else:
                static_source: AsyncSkillSource | None = src if isinstance(src, FilesystemSkillSource) else None
                static_skills = per_source_static.get(id(src), ())
                for skill in static_skills:
                    if _matched_exclude_name(skill, exclude_skills) is not None:
                        continue
                    wire_key = skill.resource_path or skill.name
                    if skill.name in by_name:
                        existing_skill = by_name[skill.name][0]
                        if (existing_skill.resource_path or existing_skill.name) == wire_key:
                            _logger.warning(
                                "Skill %r from source %r is shadowed by an earlier source; keeping first definition.",
                                skill.name,
                                src,
                            )
                    else:
                        by_name[skill.name] = (skill, static_source)
                    wire.setdefault(wire_key, (skill, static_source))
        for name, skill in manual_skills.items():
            by_name[name] = (skill, None)
        for wire_key, skill in manual_wire_skills.items():
            wire[wire_key] = (skill, None)
        return by_name, wire

    def _list_wire_skills_with_sources(self) -> list[tuple[Skill, AsyncSkillSource | None]]:
        with self._lock:
            merged = {**self._wire_source_skills, **self._manual_wire_skills}
            return [(skill, self._skill_sources.get(id(skill))) for skill in merged.values()]

    async def _acollect_wire_skills_with_sources(
        self,
        context: AgentContext | None,
    ) -> list[tuple[Skill, AsyncSkillSource | None]]:
        if not self.has_dynamic_sources:
            return self._list_wire_skills_with_sources()
        _, wire = await self._acollect_skills(context)
        return list(wire.values())

    async def _aresolve_skill_with_source(
        self,
        context: AgentContext | None,
        skill_name: str,
    ) -> tuple[Skill, AsyncSkillSource | None] | None:
        with self._lock:
            manual = self._manual_skills.get(skill_name)
            if manual is not None:
                return manual, None
            sources = tuple(self._sources)
            per_source_static = dict(self._per_source_static)
            exclude_skills = self._exclude_skills
        for src in sources:
            if _is_dynamic_async_source(src):
                async_src = cast("AsyncSkillSource", src)
                skill = await async_src.get_skill(context, skill_name)
                if skill is None:
                    continue
                if skill.name != skill_name:
                    msg = f"AsyncSkillSource {src!r} returned skill {skill.name!r} for requested name {skill_name!r}"
                    raise ImproperConfigurationError(msg)
                if _matched_exclude_name(skill, exclude_skills) is not None:
                    continue
                return skill, async_src
            for skill in per_source_static.get(id(src), ()):
                if skill.name == skill_name:
                    if _matched_exclude_name(skill, exclude_skills) is not None:
                        continue
                    return skill, src if isinstance(src, FilesystemSkillSource) else None
        return None

    @staticmethod
    def _index_filesystem_sources(
        sources: Sequence[SyncSkillSource | AsyncSkillSource],
        per_source: Mapping[int, Sequence[Skill]],
    ) -> tuple[dict[int, FilesystemSkillSource], dict[int, FilesystemSkillSource]]:
        skill_sources: dict[int, FilesystemSkillSource] = {}
        file_sources: dict[int, FilesystemSkillSource] = {}
        for src in sources:
            if not isinstance(src, FilesystemSkillSource):
                continue
            for skill in per_source.get(id(src), ()):
                skill_sources[id(skill)] = src
                for skill_file in skill.files.values():
                    file_sources[id(skill_file)] = src
        return skill_sources, file_sources

    @staticmethod
    def _load_from_sources(
        sources: Sequence[SyncSkillSource | AsyncSkillSource],
        *,
        exclude_skills: frozenset[str] = frozenset(),
    ) -> tuple[dict[str, Skill], dict[str, Skill], dict[int, list[Skill]]]:
        loaded: dict[str, Skill] = {}
        wire: dict[str, Skill] = {}
        per_source: dict[int, list[Skill]] = {}
        for src in sources:
            if _is_dynamic_async_source(src):
                continue
            sync_src = cast("SyncSkillSource", src)
            src_skills = list(sync_src.load_skills())
            filtered_skills: list[Skill] = []
            seen_identities: set[tuple[str, str]] = set()
            for skill in src_skills:
                if _matched_exclude_name(skill, exclude_skills) is not None:
                    continue
                filtered_skills.append(skill)
                identity = (skill.name, skill.resource_path or skill.name)
                if identity in seen_identities:
                    msg = f"SyncSkillSource {src!r} returned duplicate skill name {skill.name!r}"
                    raise ImproperConfigurationError(msg)
                seen_identities.add(identity)
                if skill.resource_path == skill.name or skill.name not in loaded:
                    loaded[skill.name] = skill
                elif skill.name in loaded and (loaded[skill.name].resource_path or loaded[skill.name].name) == (
                    skill.resource_path or skill.name
                ):
                    _logger.warning(
                        "Skill %r from source %r is shadowed by an earlier source; keeping first definition.",
                        skill.name,
                        src,
                    )
                wire.setdefault(skill.resource_path or skill.name, skill)
            per_source[id(src)] = filtered_skills
        return loaded, wire, per_source

    def _notify(self) -> None:
        with self._lock:
            self._generation += 1
            listeners = list(self._listeners)
        if listeners:
            self._dispatch_listeners(listeners)

    @staticmethod
    def _dispatch_listeners(listeners: list[tuple[Callable[..., Any], CallableShape]]) -> None:
        for listener, shape in listeners:
            if shape.has_varargs or shape.positional:
                listener("skills")
            else:
                listener()


def _is_dynamic_async_source(source: Any) -> bool:
    return isinstance(source, AsyncSkillSource) and not callable(getattr(source, "load_skills", None))


def _validate_skill_slug(name: str) -> None:
    if not name or "/" in name or name in {".", ".."} or has_invalid_skill_uri_chars(name):
        msg = f"Invalid skill name: {name!r}"
        raise ValueError(msg)


def _extract_skill_name(name_or_uri: str, *, direct_keys: Mapping[str, Any] | None = None) -> str | None:
    if has_invalid_skill_uri_chars(name_or_uri):
        return None
    if direct_keys is not None and name_or_uri in direct_keys:
        return name_or_uri
    if not name_or_uri.startswith(SKILL_URI_PREFIX):
        return name_or_uri if "/" not in name_or_uri and name_or_uri not in {"", ".", ".."} else None
    raw = name_or_uri.removeprefix(SKILL_URI_PREFIX).strip("/")
    if not raw:
        return None
    if "/" not in raw:
        return raw
    skill_name, subpath = raw.split("/", 1)
    if subpath != SKILL_FILE_NAME:
        return None
    return skill_name


def _parse_skill_file_uri(uri: str) -> tuple[str, str] | None:
    if not uri.startswith(SKILL_URI_PREFIX) or has_invalid_skill_uri_chars(uri):
        return None
    raw = uri.removeprefix(SKILL_URI_PREFIX).strip("/")
    if not raw:
        return None
    parts = raw.split("/", 1)
    return parts[0], parts[1] if len(parts) > 1 else SKILL_FILE_NAME


def _list_skill_directory_files(skill: Skill, subpath: str) -> list[str]:
    if not subpath:
        return sorted(skill.files.keys())
    prefix = subpath if subpath.endswith("/") else f"{subpath}/"
    return sorted(f for f in skill.files if f.startswith(prefix))


def _filter_skills(
    skills: Sequence[Skill],
    *,
    tags: Sequence[str] | None = None,
    query: str | None = None,
) -> list[Skill]:
    required_tags = {str(t).strip().lower() for t in tags if str(t).strip()} if tags is not None else set()
    query_norm = query.strip().lower() if query else ""
    matched: list[Skill] = []
    for skill in skills:
        if required_tags:
            skill_tags = {t.lower() for t in _extract_skill_tags(skill.frontmatter, skill.tags)}
            if not required_tags.issubset(skill_tags):
                continue
        if query_norm:
            title_text = (skill.title or "").lower()
            if (
                query_norm not in skill.name.lower()
                and query_norm not in title_text
                and query_norm not in skill.description.lower()
            ):
                continue
        matched.append(skill)
    return matched


def _extract_skill_tags(frontmatter: Mapping[str, Any], explicit: Sequence[str] = ()) -> tuple[str, ...]:
    if explicit:
        return tuple(str(t) for t in explicit if str(t))
    raw = frontmatter.get("tags")
    if isinstance(raw, str):
        return (raw,) if raw else ()
    if isinstance(raw, Sequence) and not isinstance(raw, bytes):
        return tuple(str(t) for t in raw if str(t))
    return ()


def _extract_skill_icons(
    frontmatter: Mapping[str, Any],
    explicit: Sequence[MCPIcon | Mapping[str, Any]] = (),
) -> tuple[MCPIcon, ...]:
    if explicit:
        return coerce_mcp_icons(explicit)
    raw = frontmatter.get("icons")
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        return coerce_mcp_icons(raw)
    return ()


def _extract_skill_meta(frontmatter: Mapping[str, Any], explicit: Mapping[str, Any] | None = None) -> dict[str, Any]:
    if explicit is not None:
        return dict(explicit)
    raw = frontmatter.get("meta")
    if not isinstance(raw, Mapping):
        raw = frontmatter.get("_meta")
    return dict(raw) if isinstance(raw, Mapping) else {}


def _resolve_skill_base_path(raw_path: str | Path) -> Path:
    """Resolve relative skill directory paths against ``VERTEBRA_APP_ROOT`` when set."""
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return candidate
    if app_root := os.environ.get("VERTEBRA_APP_ROOT", "").strip():
        return Path(app_root) / candidate
    return candidate


_MAX_FRONTMATTER_CHARS = 128 * 1024


@lru_cache(maxsize=1)
def _json_yaml_loader() -> type[Any]:
    """Use safe constructors with JSON-compatible scalar resolution and reject YAML aliases."""
    yaml_mod: Any = import_optional("yaml")
    if yaml_mod is None:
        msg = "PyYAML is required to load skill frontmatter. Install it with: uv add pyyaml"
        raise RuntimeError(msg)
    base_loader: Any = yaml_mod.SafeLoader
    alias_event: Any = yaml_mod.AliasEvent
    composer_error: Any = yaml_mod.composer.ComposerError

    resolvers = {
        key: [
            (tag, pattern)
            for tag, pattern in values
            if tag not in ("tag:yaml.org,2002:bool", "tag:yaml.org,2002:timestamp")
        ]
        for key, values in base_loader.yaml_implicit_resolvers.items()
    }

    def _compose_node(self: Any, parent: Any, index: Any) -> Any:
        if self.check_event(alias_event):
            raise composer_error(
                None,
                None,
                "YAML aliases are not allowed",
                self.peek_event().start_mark,
            )
        return base_loader.compose_node(self, parent, index)

    loader: Any = type(
        "_NoAliasSafeLoader",
        (base_loader,),
        {"yaml_implicit_resolvers": resolvers, "compose_node": _compose_node},
    )
    loader.add_implicit_resolver(
        "tag:yaml.org,2002:bool",
        re.compile(r"^(?:true|false)$", re.IGNORECASE),
        "tTfF",
    )
    return cast("type[Any]", loader)


def _has_symlink_ancestor(path: Path, root: Path) -> bool:
    """Return True when ``path`` or any directory between ``root`` and ``path`` is a symlink."""
    if not path.is_relative_to(root):
        return True
    current = path
    while current != root:
        if current.is_symlink():
            return True
        parent = current.parent
        if parent == current:
            return True
        current = parent
    return root.is_symlink()


def _is_json_value(value: Any, budget: list[int], depth: int = 0) -> bool:
    budget[0] -= 1
    if budget[0] < 0 or depth > 64:
        return False
    if type(value) in (type(None), str, bool, int):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, list):
        return all(_is_json_value(item, budget, depth + 1) for item in value)
    if isinstance(value, dict):
        return all(isinstance(key, str) and _is_json_value(item, budget, depth + 1) for key, item in value.items())
    return False


def _read_local_file(raw_path: Path | str, limit: int, *, root: Path | None = None) -> bytes:
    """Open a regular file below its lexical path without following symlinks."""
    path = raw_path if isinstance(raw_path, Path) and raw_path.is_absolute() else Path(raw_path).absolute()
    root_path: Path | None = None
    if root is not None:
        root_path = root if root.is_absolute() else root.absolute()
        if ".." in path.parts or not path.is_relative_to(root_path) or path == root_path:
            raise SkillAccessError("Skill file path escapes configured root")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    if os.open not in os.supports_dir_fd or not hasattr(os, "O_NOFOLLOW"):
        if path.is_symlink() or not stat.S_ISREG(os.lstat(path).st_mode):
            raise SkillAccessError("Skill resource is not a regular file")
        if path.resolve(strict=True) != path:
            raise SkillAccessError("Skill file path has changed")
        with path.open("rb") as stream:
            return stream.read(limit + 1)
    search_flag = getattr(os, "O_PATH", 0) or getattr(os, "O_SEARCH", 0)
    directory_flags = (search_flag | os.O_DIRECTORY | os.O_NOFOLLOW) if search_flag else (flags | os.O_DIRECTORY)
    if root_path is not None:
        start_dir: Path | str = root_path
        walk_parts = path.relative_to(root_path).parts[:-1]
    else:
        start_dir = path.anchor
        walk_parts = path.parts[1:-1]
    with ExitStack() as stack:
        directory_fd = os.open(start_dir, directory_flags)
        stack.callback(os.close, directory_fd)
        for part in walk_parts:
            directory_fd = os.open(part, directory_flags, dir_fd=directory_fd)
            stack.callback(os.close, directory_fd)
        file_fd = os.open(path.name, flags, dir_fd=directory_fd)
        with os.fdopen(file_fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise SkillAccessError("Skill resource is not a regular file")
            return stream.read(limit + 1)


def export_skill_zips(
    source: SkillCatalog | SyncSkillSource | AsyncSkillSource | Path | str,
    output_dir: Path | str,
    *,
    exclude_skills: Sequence[str] = (),
    force: bool = False,
) -> SkillZipExportResult:
    """Validate and export skills into reproducible ``<name>.zip`` archives.

    All selected skills are validated and compressed in memory before any archive
    file is written so bound violations leave ``output_dir`` untouched.

    Args:
        source: Skill catalog, sync source, or filesystem directory containing skills.
        output_dir: Destination directory for ``<name>.zip`` archives.
        exclude_skills: Additional directory or frontmatter skill names to skip.
        force: Overwrite existing ``<name>.zip`` archives when true.

    Returns:
        Summary containing exported archive entries and sorted excluded names.

    Raises:
        TypeError: If ``source`` is an ``AsyncSkillSource`` without ``load_skills`` or unsupported.
        FileExistsError: If a target archive already exists and ``force`` is false.
        ValueError: If ``output_dir`` is invalid or any selected skill violates export bounds.
    """
    normalized_excludes = frozenset(_normalize_exclude_skills(exclude_skills))
    target_dir = Path(output_dir)
    if target_dir.exists() and not target_dir.is_dir():
        msg = f"Skill export output path is not a directory: {target_dir}"
        raise ValueError(msg)

    selected_skills, excluded_names, resolved_source_root = _collect_export_skills(source, normalized_excludes)
    seen_names: set[str] = set()
    staged: list[tuple[str, Path, int, bytes, str]] = []
    for skill in sorted(selected_skills, key=lambda item: item.name):
        archive_bytes, file_count, zip_path = _build_validated_skill_zip(
            source,
            skill,
            target_dir,
            seen_names=seen_names,
            force=force,
            resolved_source_root=resolved_source_root,
        )
        sha256 = hashlib.sha256(archive_bytes).hexdigest()
        staged.append((skill.name, zip_path, file_count, archive_bytes, sha256))

    target_dir.mkdir(parents=True, exist_ok=True)
    entries: list[SkillZipExportEntry] = []
    for name, zip_path, file_count, archive_bytes, sha256 in staged:
        _write_file_atomic(zip_path, archive_bytes)
        entries.append(
            SkillZipExportEntry(
                name=name,
                path=zip_path,
                file_count=file_count,
                archive_bytes=len(archive_bytes),
                sha256=sha256,
            )
        )
    return SkillZipExportResult(
        output_dir=target_dir,
        skills=tuple(entries),
        excluded=tuple(sorted(excluded_names)),
    )


def _normalize_exclude_skills(
    exclude_skills: Sequence[Any],
    *,
    field_name: str = "exclude_skills",
) -> tuple[str, ...]:
    if isinstance(exclude_skills, (str, bytes)):
        msg = f"{field_name} must be a sequence of skill names, not {type(exclude_skills).__name__}"
        raise TypeError(msg)
    normalized: list[str] = []
    for item in exclude_skills:
        if not isinstance(item, str):
            msg = f"{field_name} entries must be non-empty strings"
            raise ValueError(msg)
        trimmed = item.strip()
        if not trimmed:
            msg = f"{field_name} entries must be non-empty strings"
            raise ValueError(msg)
        normalized.append(trimmed)
    return tuple(normalized)


def _matched_exclude_name(skill: Skill, exclude_skills: frozenset[str]) -> str | None:
    if not exclude_skills:
        return None
    trimmed_name = skill.name.strip()
    if trimmed_name in exclude_skills:
        return trimmed_name
    if skill.resource_path:
        leaf = skill.resource_path.rstrip("/").rsplit("/", 1)[-1]
        if leaf and leaf in exclude_skills:
            return leaf
    return None


def _collect_export_skills(
    source: SkillCatalog | SyncSkillSource | AsyncSkillSource | Path | str,
    exclude_skills: frozenset[str],
) -> tuple[list[Skill], set[str], Path | None]:
    excluded_names: set[str] = set()
    if isinstance(source, (Path, str)):
        base_path = _resolve_skill_base_path(source)
        excluded_names.update(_inspect_export_source_dir(base_path, exclude_skills))
        if not base_path.exists():
            return [], excluded_names, None
        fs_source = FilesystemSkillSource(
            base_paths=(Path(source),),
            exclude_skills=sorted(exclude_skills),
        )
        return fs_source.load_skills(), excluded_names, base_path.resolve()

    if isinstance(source, SkillCatalog):
        raw_skills: Sequence[Skill] = source.list_wire_skills()
    elif callable(getattr(source, "load_skills", None)):
        sync_source = cast("SyncSkillSource", source)
        raw_skills = sync_source.load_skills()
    elif isinstance(source, AsyncSkillSource):
        msg = "Cannot export skills from an AsyncSkillSource without load_skills(); use SkillCatalog or FilesystemSkillSource."
        raise TypeError(msg)
    else:
        msg = f"Expected SkillCatalog, SyncSkillSource, Path, or str; got {type(source).__name__}"
        raise TypeError(msg)

    selected: list[Skill] = []
    for skill in raw_skills:
        matched = _matched_exclude_name(skill, exclude_skills)
        if matched is not None:
            excluded_names.add(matched)
            continue
        selected.append(skill)
    return selected, excluded_names, None


def _inspect_export_source_dir(base_path: Path, exclude_skills: frozenset[str]) -> set[str]:
    if base_path.is_symlink():
        msg = f"Symlink rejected in skill export source path: {base_path}"
        raise ValueError(msg)
    if not base_path.exists():
        return set()
    if not base_path.is_dir():
        msg = f"Skill export source path is not a directory: {base_path}"
        raise ValueError(msg)
    root = base_path.resolve()
    excluded_found: set[str] = set()
    for directory, subdirectories, filenames in os.walk(root, followlinks=False):
        current = Path(directory)
        visible_subdirs = sorted(name for name in subdirectories if not name.startswith("."))
        if current != root and SKILL_FILE_NAME in filenames:
            skill_md = current / SKILL_FILE_NAME
            if skill_md.is_symlink():
                msg = f"Symlink rejected in skill export path: {skill_md}"
                raise ValueError(msg)
            try:
                raw_skill_md = _read_local_file(skill_md, _EXPORT_SOURCE_MAX_SKILL_MD_BYTES, root=root)
            except (OSError, SkillAccessError) as exc:
                msg = f"Failed to read {SKILL_FILE_NAME} in {current}: {exc}"
                raise ValueError(msg) from exc
            if len(raw_skill_md) > _EXPORT_SOURCE_MAX_SKILL_MD_BYTES:
                msg = (
                    f"Skill {current.name!r} {SKILL_FILE_NAME} exceeds maximum readable size of "
                    f"{_EXPORT_SOURCE_MAX_SKILL_MD_BYTES} bytes."
                )
                raise ValueError(msg)
            try:
                frontmatter, _ = parse_skill_frontmatter(raw_skill_md.decode("utf-8"))
            except UnicodeDecodeError as exc:
                msg = f"Skill {current.name!r} {SKILL_FILE_NAME} is not valid UTF-8: {exc}"
                raise ValueError(msg) from exc
            fm_name = str(frontmatter.get("name") or current.name).strip()
            if fm_name in exclude_skills:
                excluded_found.add(fm_name)
                subdirectories.clear()
                continue
            for filename in sorted(filenames):
                if filename.startswith("."):
                    continue
                file_path = current / filename
                if file_path.is_symlink():
                    msg = f"Symlink rejected in skill export path: {file_path}"
                    raise ValueError(msg)
            for name in visible_subdirs:
                subdir = current / name
                if subdir.is_symlink():
                    msg = f"Symlink rejected in skill export path: {subdir}"
                    raise ValueError(msg)
                _assert_no_symlinks_under(subdir, root)
            subdirectories.clear()
            continue

        next_subdirs: list[str] = []
        for name in visible_subdirs:
            subdir = current / name
            if name in exclude_skills:
                excluded_found.add(name)
                continue
            if subdir.is_symlink():
                msg = f"Symlink rejected in skill export path: {subdir}"
                raise ValueError(msg)
            next_subdirs.append(name)
        subdirectories[:] = next_subdirs
    return excluded_found


def _assert_no_symlinks_under(start_dir: Path, root: Path) -> None:
    if _has_symlink_ancestor(start_dir, root):
        msg = f"Symlink rejected in skill export path: {start_dir}"
        raise ValueError(msg)
    for directory, subdirectories, filenames in os.walk(start_dir, followlinks=False):
        current = Path(directory)
        visible_subdirs = sorted(name for name in subdirectories if not name.startswith("."))
        for name in visible_subdirs:
            subdir = current / name
            if subdir.is_symlink():
                msg = f"Symlink rejected in skill export path: {subdir}"
                raise ValueError(msg)
        subdirectories[:] = visible_subdirs
        for filename in sorted(filenames):
            if filename.startswith("."):
                continue
            file_path = current / filename
            if file_path.is_symlink():
                msg = f"Symlink rejected in skill export path: {file_path}"
                raise ValueError(msg)


def _export_file_roots(
    source: SkillCatalog | SyncSkillSource | AsyncSkillSource | Path | str,
    skill: Skill,
    skill_file: SkillFile,
    resolved_source_root: Path | None,
) -> tuple[Path, ...] | None:
    if resolved_source_root is not None:
        return (resolved_source_root,)
    if isinstance(source, FilesystemSkillSource):
        return tuple(p.resolve() for p in source.base_paths if not p.is_symlink())
    if isinstance(source, SkillCatalog):
        with source._lock:
            fs_source = source._file_sources.get(id(skill_file)) or source._skill_sources.get(id(skill))
        if fs_source is not None:
            return tuple(p.resolve() for p in fs_source.base_paths if not p.is_symlink())
    return None


def _read_export_file_bytes(
    source: SkillCatalog | SyncSkillSource | AsyncSkillSource | Path | str,
    skill: Skill,
    rel_path: str,
    skill_file: SkillFile,
    resolved_source_root: Path | None,
) -> bytes:
    if skill_file.content_bytes is not None:
        return skill_file.content_bytes
    if skill_file.real_path is None:
        msg = f"Skill {skill.name!r} file {rel_path!r} has no readable content."
        raise ValueError(msg)
    candidate = Path(skill_file.real_path)
    abs_candidate = candidate if candidate.is_absolute() else candidate.absolute()
    if ".." in abs_candidate.parts:
        msg = f"Path traversal rejected while exporting skill {skill.name!r} file {rel_path!r}."
        raise ValueError(msg)
    if abs_candidate.is_symlink():
        msg = f"Symlink rejected while exporting skill {skill.name!r} file {rel_path!r}."
        raise ValueError(msg)
    read_limit = (
        max(skill_file.size_bytes, 0)
        if skill_file.digest
        else max(skill_file.size_bytes, _EXPORT_SOURCE_MAX_SKILL_MD_BYTES)
    )
    roots = _export_file_roots(source, skill, skill_file, resolved_source_root)
    try:
        if roots is not None:
            for root in roots:
                if abs_candidate.is_relative_to(root) and abs_candidate != root:
                    return _read_local_file(abs_candidate, read_limit, root=root)
            msg = f"Skill {skill.name!r} file {rel_path!r} escapes configured root."
            raise ValueError(msg)
        return _read_local_file(abs_candidate, read_limit)
    except (OSError, SkillAccessError) as exc:
        msg = f"Failed to read skill {skill.name!r} file {rel_path!r}: {exc}"
        raise ValueError(msg) from exc


def _build_validated_skill_zip(
    source: SkillCatalog | SyncSkillSource | AsyncSkillSource | Path | str,
    skill: Skill,
    target_dir: Path,
    *,
    seen_names: set[str],
    force: bool,
    resolved_source_root: Path | None,
) -> tuple[bytes, int, Path]:
    if not skill.manifest_complete:
        msg = f"Skill {skill.name!r} has an incomplete manifest and cannot be exported."
        raise ValueError(msg)
    if len(skill.name) > SKILL_EXPORT_MAX_NAME_LEN or _SKILL_EXPORT_NAME_RE.fullmatch(skill.name) is None:
        msg = (
            f"Invalid skill name {skill.name!r}: must match ^[a-z0-9](?:[a-z0-9-]{{0,62}}[a-z0-9])?$ "
            f"and be at most {SKILL_EXPORT_MAX_NAME_LEN} characters."
        )
        raise ValueError(msg)
    if skill.name in seen_names:
        msg = f"Duplicate skill name {skill.name!r} encountered during export."
        raise ValueError(msg)
    seen_names.add(skill.name)

    zip_path = target_dir / f"{skill.name}.zip"
    if zip_path.is_dir():
        msg = f"Skill export target path is a directory: {zip_path}"
        raise ValueError(msg)
    if (zip_path.exists() or zip_path.is_symlink()) and not force:
        msg = f"Skill archive already exists: {zip_path}"
        raise FileExistsError(msg)

    trimmed_description = skill.description.strip()
    if not trimmed_description:
        msg = f"Skill {skill.name!r} must declare a non-empty description."
        raise ValueError(msg)
    if len(trimmed_description) > SKILL_EXPORT_MAX_DESCRIPTION_LEN:
        msg = (
            f"Skill {skill.name!r} description has {len(trimmed_description)} characters; "
            f"max allowed is {SKILL_EXPORT_MAX_DESCRIPTION_LEN}."
        )
        raise ValueError(msg)

    file_count = len(skill.files)
    if file_count < 1 or file_count > SKILL_EXPORT_MAX_FILES:
        msg = f"Skill {skill.name!r} has {file_count} files; export requires 1 to {SKILL_EXPORT_MAX_FILES} files."
        raise ValueError(msg)
    if SKILL_FILE_NAME not in skill.files:
        msg = f"Skill {skill.name!r} is missing required {SKILL_FILE_NAME}."
        raise ValueError(msg)

    payloads: list[tuple[str, bytes]] = []
    for rel_path in sorted(skill.files):
        skill_file = skill.files[rel_path]
        SkillFile._validate_relative_path(rel_path)
        if skill_file.path != rel_path:
            msg = f"Skill {skill.name!r} file path {skill_file.path!r} does not match manifest key {rel_path!r}."
            raise ValueError(msg)
        content = _read_export_file_bytes(source, skill, rel_path, skill_file, resolved_source_root)
        if skill_file.digest:
            actual_digest = f"sha256:{hashlib.sha256(content).hexdigest()}"
            if actual_digest != skill_file.digest:
                msg = (
                    f"Digest mismatch while exporting skill {skill.name!r} file {rel_path!r}: "
                    f"expected {skill_file.digest}, got {actual_digest}."
                )
                raise ValueError(msg)
        if rel_path == SKILL_FILE_NAME:
            try:
                skill_md_text = content.decode("utf-8")
            except UnicodeDecodeError as exc:
                msg = f"Skill {skill.name!r} {SKILL_FILE_NAME} is not valid UTF-8: {exc}"
                raise ValueError(msg) from exc
            if len(skill_md_text) > SKILL_EXPORT_MAX_SKILL_MD_CHARS:
                msg = (
                    f"Skill {skill.name!r} {SKILL_FILE_NAME} has {len(skill_md_text)} chars; "
                    f"max allowed is {SKILL_EXPORT_MAX_SKILL_MD_CHARS}."
                )
                raise ValueError(msg)
        payloads.append((rel_path, content))

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for rel_path, content in payloads:
            info = zipfile.ZipInfo(filename=rel_path, date_time=_ZIP_FIXED_TIMESTAMP)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = _ZIP_FILE_MODE_ATTR
            archive.writestr(info, content, compress_type=zipfile.ZIP_DEFLATED)
    archive_bytes = buffer.getvalue()
    if len(archive_bytes) > SKILL_EXPORT_MAX_ARCHIVE_BYTES:
        msg = (
            f"Skill {skill.name!r} archive is {len(archive_bytes)} bytes; "
            f"max allowed is {SKILL_EXPORT_MAX_ARCHIVE_BYTES} bytes."
        )
        raise ValueError(msg)
    return archive_bytes, file_count, zip_path


def _write_file_atomic(target: Path, data: bytes) -> None:
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        tmp_path.chmod(0o644)
        tmp_path.replace(target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
