"""Framework-neutral synchronous and asynchronous fixture loader for JSON, JSONL, and YAML files.

Provides safe path-confined loading from disk with deterministic extension priority
(``.json`` -> ``.jsonl`` -> ``.yaml`` -> ``.yml``), UTF-8 BOM handling, ``yaml.safe_load``
parsing, ``msgspec`` decoding/conversion, and non-blocking async execution via
``vertebra.utils.concurrency.run_sync``.
"""

import functools
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Final, Literal

import msgspec

from vertebra.typing import VertebraError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, decode_json_lines

__all__ = (
    "FixtureError",
    "FixtureFormat",
    "load_fixture",
    "load_fixture_async",
    "open_fixture_async",
    "open_fixture_sync",
)

type FixtureFormat = Literal["json", "jsonl", "yaml"]

_SUFFIX_TO_FORMAT: Final[dict[str, FixtureFormat]] = {
    ".json": "json",
    ".jsonl": "jsonl",
    ".yaml": "yaml",
    ".yml": "yaml",
}
_SEARCH_SUFFIXES: Final[tuple[str, ...]] = (".json", ".jsonl", ".yaml", ".yml")


class FixtureError(VertebraError):
    """Raised when a fixture path violates confinement, fails to parse, or fails schema validation."""


def open_fixture_sync(
    fixtures_path: str | os.PathLike[str],
    fixture_name: str,
    *,
    encoding: str = "utf-8-sig",
) -> Any:
    """Load and parse a JSON, JSONL, or YAML fixture synchronously.

    When ``fixture_name`` omits a supported extension, files are resolved in priority
    order: ``.json`` -> ``.jsonl`` -> ``.yaml`` -> ``.yml``. When ``fixture_name``
    includes a supported extension, that exact file is loaded.

    Args:
        fixtures_path: Root directory containing fixture files.
        fixture_name: Relative fixture name with or without a supported extension.
        encoding: Text encoding used to read the file. Defaults to ``"utf-8-sig"``.

    Returns:
        The parsed Python representation of the fixture.

    Raises:
        FixtureError: If the path escapes ``fixtures_path``, contains invalid syntax,
            or cannot be decoded with ``encoding``.
        FileNotFoundError: If no matching fixture file exists.
    """
    resolved_path, fmt = _resolve_fixture_path(fixtures_path, fixture_name)
    try:
        raw_text = resolved_path.read_text(encoding=encoding)
    except UnicodeDecodeError as exc:
        msg = f"Failed to decode fixture {str(resolved_path)!r} using encoding {encoding!r}: {exc}"
        raise FixtureError(msg) from exc
    return _parse_fixture_text(raw_text, fmt, resolved_path)


async def open_fixture_async(
    fixtures_path: str | os.PathLike[str],
    fixture_name: str,
    *,
    encoding: str = "utf-8-sig",
) -> Any:
    """Load and parse a JSON, JSONL, or YAML fixture asynchronously off the event loop.

    Args:
        fixtures_path: Root directory containing fixture files.
        fixture_name: Relative fixture name with or without a supported extension.
        encoding: Text encoding used to read the file. Defaults to ``"utf-8-sig"``.

    Returns:
        The parsed Python representation of the fixture.

    Raises:
        FixtureError: If the path escapes ``fixtures_path``, contains invalid syntax,
            or cannot be decoded with ``encoding``.
        FileNotFoundError: If no matching fixture file exists.
    """
    loader = functools.partial(open_fixture_sync, fixtures_path, fixture_name, encoding=encoding)
    return await run_sync(loader)


def load_fixture[T](
    fixtures_path: str | os.PathLike[str],
    fixture_name: str,
    *,
    type: type[T],
    strict: bool = False,
    encoding: str = "utf-8-sig",
) -> T:
    """Load a fixture synchronously and validate it into ``type`` via ``msgspec.convert``.

    Args:
        fixtures_path: Root directory containing fixture files.
        fixture_name: Relative fixture name with or without a supported extension.
        type: Target type (for example a ``msgspec.Struct`` subclass or ``list[Model]``).
        strict: When ``True``, disallow implicit type coercions during ``msgspec.convert``.
        encoding: Text encoding used to read the file. Defaults to ``"utf-8-sig"``.

    Returns:
        The validated fixture payload coerced into ``type``.

    Raises:
        FixtureError: If path confinement, parsing, or schema validation fails.
        FileNotFoundError: If no matching fixture file exists.
    """
    raw_data = open_fixture_sync(fixtures_path, fixture_name, encoding=encoding)
    try:
        return msgspec.convert(raw_data, type=type, strict=strict)
    except msgspec.ValidationError as exc:
        msg = f"Fixture {fixture_name!r} failed validation for {type!r}: {exc}"
        raise FixtureError(msg) from exc


async def load_fixture_async[T](
    fixtures_path: str | os.PathLike[str],
    fixture_name: str,
    *,
    type: type[T],
    strict: bool = False,
    encoding: str = "utf-8-sig",
) -> T:
    """Load a fixture asynchronously and validate it into ``type`` via ``msgspec.convert``.

    Args:
        fixtures_path: Root directory containing fixture files.
        fixture_name: Relative fixture name with or without a supported extension.
        type: Target type (for example a ``msgspec.Struct`` subclass or ``list[Model]``).
        strict: When ``True``, disallow implicit type coercions during ``msgspec.convert``.
        encoding: Text encoding used to read the file. Defaults to ``"utf-8-sig"``.

    Returns:
        The validated fixture payload coerced into ``type``.

    Raises:
        FixtureError: If path confinement, parsing, or schema validation fails.
        FileNotFoundError: If no matching fixture file exists.
    """
    loader = functools.partial(
        load_fixture,
        fixtures_path,
        fixture_name,
        type=type,
        strict=strict,
        encoding=encoding,
    )
    return await run_sync(loader)


def _assert_confined(candidate: Path, base_dir: Path, fixture_name: str) -> Path:
    """Resolve ``candidate`` and enforce that it remains strictly within ``base_dir``."""
    resolved = candidate.resolve()
    try:
        resolved.relative_to(base_dir)
    except ValueError as exc:
        msg = f"Fixture path {fixture_name!r} escapes fixtures directory {str(base_dir)!r}."
        raise FixtureError(msg) from exc
    if resolved == base_dir:
        msg = f"Fixture path {fixture_name!r} must refer to a file inside {str(base_dir)!r}."
        raise FixtureError(msg)
    return resolved


def _validate_fixture_name(fixture_name: str) -> Path:
    """Validate that ``fixture_name`` is a non-empty relative path with no traversal tokens."""
    if not fixture_name or not fixture_name.strip():
        msg = "Fixture name must not be empty."
        raise FixtureError(msg)
    if "\x00" in fixture_name:
        msg = "Fixture name must not contain NUL bytes."
        raise FixtureError(msg)
    if fixture_name.endswith(("/", "\\")):
        msg = f"Fixture name {fixture_name!r} must refer to a file, not a directory."
        raise FixtureError(msg)

    normalized_slashes = fixture_name.replace("\\", "/")
    posix_parts = PurePosixPath(normalized_slashes).parts
    win_path = PureWindowsPath(fixture_name)
    rel_path = Path(fixture_name)
    if (
        rel_path.is_absolute()
        or win_path.is_absolute()
        or win_path.drive != ""
        or normalized_slashes.startswith("/")
        or ".." in posix_parts
        or ".." in rel_path.parts
        or ".." in win_path.parts
        or rel_path == Path()
    ):
        msg = f"Fixture name {fixture_name!r} must be a relative path confined to the fixtures directory."
        raise FixtureError(msg)
    return rel_path


def _resolve_fixture_path(
    fixtures_path: str | os.PathLike[str],
    fixture_name: str,
) -> tuple[Path, FixtureFormat]:
    """Resolve ``fixture_name`` within ``fixtures_path`` and return its path and format."""
    raw_base = os.fspath(fixtures_path)
    if "\x00" in raw_base:
        msg = "Fixtures directory path must not contain NUL bytes."
        raise FixtureError(msg)
    base_dir = Path(raw_base).resolve()
    rel_path = _validate_fixture_name(fixture_name)

    suffix = rel_path.suffix.lower()
    explicit_format = _SUFFIX_TO_FORMAT.get(suffix)
    if explicit_format is not None:
        candidate = base_dir / rel_path
        resolved = _assert_confined(candidate, base_dir, fixture_name)
        if resolved.is_dir():
            msg = f"Fixture path {str(resolved)!r} is a directory, not a file."
            raise FixtureError(msg)
        if not resolved.is_file():
            msg = f"Fixture file {fixture_name!r} not found in {str(base_dir)!r}."
            raise FileNotFoundError(msg)
        return resolved, explicit_format

    for ext in _SEARCH_SUFFIXES:
        candidate = base_dir / rel_path.parent / f"{rel_path.name}{ext}"
        resolved = _assert_confined(candidate, base_dir, fixture_name)
        if resolved.is_file():
            return resolved, _SUFFIX_TO_FORMAT[ext]

    searched = ", ".join(_SEARCH_SUFFIXES)
    msg = f"Fixture {fixture_name!r} not found in {str(base_dir)!r} (searched suffixes: {searched})."
    raise FileNotFoundError(msg)


def _parse_fixture_text(raw_text: str, fmt: FixtureFormat, path: Path) -> Any:
    """Parse raw fixture text according to ``fmt``."""
    if fmt == "json":
        try:
            return decode_json(raw_text)
        except msgspec.DecodeError as exc:
            msg = f"Invalid JSON in fixture {str(path)!r}: {exc}"
            raise FixtureError(msg) from exc

    if fmt == "jsonl":
        try:
            return decode_json_lines(raw_text)
        except msgspec.DecodeError as exc:
            for line_no, line in enumerate(raw_text.splitlines(), start=1):
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    decode_json(stripped)
                except msgspec.DecodeError as line_exc:
                    msg = f"Invalid JSONL at line {line_no} in fixture {str(path)!r}: {line_exc}"
                    raise FixtureError(msg) from line_exc
            msg = f"Invalid JSONL in fixture {str(path)!r}: {exc}"
            raise FixtureError(msg) from exc

    yaml_mod = ensure_module("yaml", package="pyyaml")
    try:
        return yaml_mod.safe_load(raw_text)
    except yaml_mod.YAMLError as exc:
        msg = f"Invalid YAML in fixture {str(path)!r}: {exc}"
        raise FixtureError(msg) from exc
