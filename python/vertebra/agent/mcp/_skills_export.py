"""Validation and reproducible ZIP archive export for MCP skill catalogs and directories."""

import hashlib
import io
import os
import re
import tempfile
import zipfile
from collections.abc import Sequence
from pathlib import Path
from typing import cast

from vertebra.agent.mcp.skills import (
    SKILL_EXPORT_MAX_ARCHIVE_BYTES,
    SKILL_EXPORT_MAX_DESCRIPTION_LEN,
    SKILL_EXPORT_MAX_FILES,
    SKILL_EXPORT_MAX_NAME_LEN,
    SKILL_EXPORT_MAX_SKILL_MD_CHARS,
    SKILL_FILE_NAME,
    AsyncSkillSource,
    FilesystemSkillSource,
    Skill,
    SkillAccessError,
    SkillCatalog,
    SkillFile,
    SkillZipExportEntry,
    SkillZipExportResult,
    SyncSkillSource,
    _matched_exclude_name,
    _normalize_exclude_skills,
    _read_local_file,
    _resolve_skill_base_path,
    parse_skill_frontmatter,
)

__all__ = ("export_skill_zips",)

_SKILL_EXPORT_NAME_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$")
_ZIP_FIXED_TIMESTAMP = (1980, 1, 1, 0, 0, 0)
_ZIP_FILE_MODE_ATTR = 0o644 << 16
_EXPORT_SOURCE_MAX_SKILL_MD_BYTES = 2_097_152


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
    if (target_dir.exists() or target_dir.is_symlink()) and not target_dir.is_dir():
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
    active_skill_dirs: list[Path] = []
    for directory, subdirectories, filenames in os.walk(root, followlinks=False):
        current = Path(directory)
        visible_subdirs = sorted(name for name in subdirectories if not name.startswith("."))
        in_active_skill = any(current.is_relative_to(skill_root) for skill_root in active_skill_dirs)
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
            active_skill_dirs.append(current)
            in_active_skill = True

        if in_active_skill:
            for filename in sorted(filenames):
                if filename.startswith("."):
                    continue
                file_path = current / filename
                if file_path.is_symlink():
                    msg = f"Symlink rejected in skill export path: {file_path}"
                    raise ValueError(msg)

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
        return source.filesystem_roots_for(skill, skill_file)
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
                    content = _read_local_file(abs_candidate, read_limit, root=root)
                    break
            else:
                msg = f"Skill {skill.name!r} file {rel_path!r} escapes configured root."
                raise ValueError(msg)
        else:
            content = _read_local_file(abs_candidate, read_limit)
    except (OSError, SkillAccessError) as exc:
        msg = f"Failed to read skill {skill.name!r} file {rel_path!r}: {exc}"
        raise ValueError(msg) from exc
    if not skill_file.digest and len(content) > read_limit:
        msg = f"Skill {skill.name!r} file {rel_path!r} exceeds maximum readable size of {read_limit} bytes."
        raise ValueError(msg)
    return content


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
