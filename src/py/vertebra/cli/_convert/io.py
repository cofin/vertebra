"""Discover migration targets and write converted files atomically."""

import fnmatch
import os
import tempfile
import tokenize
from collections.abc import Sequence
from pathlib import Path

from vertebra.cli._convert.models import DEFAULT_EXCLUDED_DIRS, ConversionMode, ConversionReport, FileConversionResult
from vertebra.cli._convert.rewriter import convert_source

__all__ = ("convert_path",)


def convert_path(
    target: Path,
    *,
    mode: ConversionMode = "dry-run",
    output_dir: Path | None = None,
    include_diff: bool = False,
    exclude: Sequence[str] = (),
) -> ConversionReport:
    """Convert a single Python file or recursively convert a directory of Litestar modules."""
    raw_mode: object = mode
    if raw_mode not in ("dry-run", "in-place", "output"):
        msg = f"Unsupported conversion mode: {mode!r}"
        raise ValueError(msg)
    if mode == "output" and output_dir is None:
        msg = "output_dir is required when mode='output'"
        raise ValueError(msg)
    if not target.exists():
        msg = f"Conversion target does not exist: {target}"
        raise FileNotFoundError(msg)

    exclude_patterns = tuple(exclude)
    file_paths = _collect_python_files(target, exclude_patterns)
    results: list[FileConversionResult] = []

    staged: list[tuple[Path, str, str, FileConversionResult]] = []
    for file_path in file_paths:
        with file_path.open("rb") as raw_fh:
            encoding, _ = tokenize.detect_encoding(raw_fh.readline)
        source = file_path.read_text(encoding=encoding)
        display_path = str(file_path)
        new_source, base_result = convert_source(source, path=display_path, include_diff=include_diff)
        staged.append((file_path, encoding, new_source, base_result))

    for file_path, encoding, new_source, base_result in staged:
        written = False
        resolved_output: str | None = None

        if mode == "in-place" and base_result.changed:
            _write_text_atomic(file_path, new_source, encoding=encoding)
            written = True
            resolved_output = str(file_path)
        elif mode == "output" and output_dir is not None:
            dest = _resolve_output_destination(target, file_path, output_dir)
            dest.parent.mkdir(parents=True, exist_ok=True)
            _write_text_atomic(dest, new_source, encoding=encoding)
            written = True
            resolved_output = str(dest)

        if written or resolved_output is not None:
            results.append(
                FileConversionResult(
                    path=base_result.path,
                    output_path=resolved_output,
                    changed=base_result.changed,
                    written=written,
                    transforms_applied=base_result.transforms_applied,
                    diff=base_result.diff,
                    diagnostics=base_result.diagnostics,
                )
            )
        else:
            results.append(base_result)

    return _summarize_report(target=target, mode=mode, results=results)


def _write_text_atomic(path: Path, content: str, *, encoding: str) -> None:
    """Write ``content`` to a sibling temporary file and replace ``path`` atomically."""
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding=encoding) as handle:
            handle.write(content)
        tmp_path.replace(path)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def _matches_exclude(rel_posix: str, name: str, parts: tuple[str, ...], patterns: tuple[str, ...]) -> bool:
    for pattern in patterns:
        if fnmatch.fnmatch(rel_posix, pattern) or fnmatch.fnmatch(name, pattern):
            return True
        if any(fnmatch.fnmatch(part, pattern) for part in parts):
            return True
        if pattern.startswith("**/") and fnmatch.fnmatch(rel_posix, pattern[3:]):
            return True
    return False


def _collect_python_files(target: Path, exclude_patterns: tuple[str, ...]) -> list[Path]:
    if target.is_file():
        if exclude_patterns and _matches_exclude(target.as_posix(), target.name, target.parts, exclude_patterns):
            return []
        return [target]

    collected: list[tuple[str, Path]] = []
    for root_str, dirnames, filenames in os.walk(target):
        root_path = Path(root_str)
        kept_dirs: list[str] = []
        for dirname in sorted(dirnames):
            if dirname in DEFAULT_EXCLUDED_DIRS:
                continue
            dir_rel = (root_path / dirname).relative_to(target)
            if exclude_patterns and _matches_exclude(dir_rel.as_posix(), dirname, dir_rel.parts, exclude_patterns):
                continue
            kept_dirs.append(dirname)
        dirnames[:] = kept_dirs

        for filename in sorted(filenames):
            if not filename.endswith(".py"):
                continue
            file_path = root_path / filename
            rel_path = file_path.relative_to(target)
            rel_posix = rel_path.as_posix()
            if exclude_patterns and _matches_exclude(rel_posix, filename, rel_path.parts, exclude_patterns):
                continue
            collected.append((rel_posix, file_path))

    collected.sort(key=lambda item: item[0])
    return [file_path for _, file_path in collected]


def _resolve_output_destination(target: Path, file_path: Path, output_dir: Path) -> Path:
    if target.is_file():
        return output_dir / target.name
    return output_dir / file_path.relative_to(target)


def _summarize_report(
    *,
    target: Path,
    mode: ConversionMode,
    results: Sequence[FileConversionResult],
) -> ConversionReport:
    info_count = 0
    warning_count = 0
    unconvertible_count = 0
    for result in results:
        for diag in result.diagnostics:
            if diag.severity == "info":
                info_count += 1
            elif diag.severity == "warning":
                warning_count += 1
            else:
                unconvertible_count += 1

    return ConversionReport(
        target=str(target),
        mode=mode,
        files_scanned=len(results),
        files_changed=sum(1 for r in results if r.changed),
        files_written=sum(1 for r in results if r.written),
        transforms_applied=sum(r.transforms_applied for r in results),
        info_count=info_count,
        warning_count=warning_count,
        unconvertible_count=unconvertible_count,
        files=tuple(results),
    )
