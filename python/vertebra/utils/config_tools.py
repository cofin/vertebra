"""Configuration, pyproject.toml discovery, environment variable coercion, and connection string utilities."""

import os
import tomllib
from pathlib import Path
from typing import Any, Final, get_args, get_origin, overload

from vertebra.utils.serializers import decode_json

__all__ = (
    "FALSE_VALUES",
    "TRUE_VALUES",
    "find_pyproject_toml",
    "get_env",
    "is_env_set",
    "read_pyproject_section",
)

TRUE_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes", "on", "t", "y"})
FALSE_VALUES: Final[frozenset[str]] = frozenset({"0", "false", "no", "off", "f", "n"})


@overload
def get_env(key: str) -> str | None: ...


@overload
def get_env[T](key: str, default: T) -> str | T: ...


@overload
def get_env[T](key: str, default: T, type_hint: type[T]) -> T: ...


@overload
def get_env(key: str, default: Any, type_hint: Any) -> Any: ...


def get_env(key: str, default: Any = None, type_hint: Any = None) -> Any:
    """Read an environment variable with optional type coercion (`bool`, `int`, `float`, `Path`, `list`, `dict`)."""
    value = os.getenv(key)
    if value is None:
        return default
    if type_hint is None:
        return value
    return _coerce_env_value(key, value, type_hint)


def is_env_set(key: str, *, default: bool = False) -> bool:
    """Return True if environment variable ``key`` is set and not a falsy boolean token."""
    raw = os.getenv(key)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    return bool(normalized) and normalized not in FALSE_VALUES


def find_pyproject_toml(start_path: Path | str | None = None) -> Path | None:
    """Walk filesystem upward from ``start_path`` (or ``Path.cwd()``) to find ``pyproject.toml``."""
    current = Path(start_path).resolve() if start_path is not None else Path.cwd().resolve()
    if current.is_file():
        current = current.parent

    while True:
        pyproject = current / "pyproject.toml"
        if pyproject.is_file():
            return pyproject

        if (current / ".git").exists():
            return None

        if current == current.parent:
            return None

        current = current.parent


def read_pyproject_section(
    *section_path: str | None,
    start_path: Path | str | None = None,
) -> dict[str, Any]:
    """Read ``[tool.vertebra]`` (with ``[tool.vtb]`` fallback) or a nested subsection from ``pyproject.toml``."""
    if start_path is not None:
        candidate = Path(start_path)
        if candidate.is_file() and candidate.name == "pyproject.toml":
            pyproject_path: Path | None = candidate
        elif (candidate / "pyproject.toml").is_file():
            pyproject_path = candidate / "pyproject.toml"
        else:
            pyproject_path = find_pyproject_toml(candidate)
    else:
        pyproject_path = find_pyproject_toml()

    if pyproject_path is None or not pyproject_path.is_file():
        return {}

    try:
        with pyproject_path.open("rb") as fh:
            data = tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError):
        return {}

    tool_section = data.get("tool")
    if not isinstance(tool_section, dict):
        return {}

    base_section = tool_section.get("vertebra")
    if not isinstance(base_section, dict):
        base_section = tool_section.get("vtb")
    if not isinstance(base_section, dict):
        return {}

    raw_segments = [seg.strip() for seg in section_path if seg and seg.strip()]
    if not raw_segments:
        return dict(base_section)

    normalized = ".".join(raw_segments)
    for prefix in ("tool.vertebra.", "tool.vtb.", "vertebra.", "vtb."):
        if normalized.startswith(prefix):
            normalized = normalized[len(prefix) :]
            break
    if normalized in {"tool.vertebra", "tool.vtb", "vertebra", "vtb", ""}:
        return dict(base_section)

    cursor: Any = base_section
    for part in normalized.split("."):
        if not part:
            continue
        if not isinstance(cursor, dict) or part not in cursor:
            return {}
        cursor = cursor[part]
    return dict(cursor) if isinstance(cursor, dict) else {}


def _coerce_bool(value: str) -> bool:
    """Coerce a string environment variable into a boolean."""
    normalized = value.strip().lower()
    if normalized in TRUE_VALUES:
        return True
    if normalized in FALSE_VALUES:
        return False
    msg = f"Invalid boolean environment variable: {value}"
    raise ValueError(msg)


def _coerce_env_value(key: str, value: str, type_hint: Any) -> Any:
    """Coerce ``value`` into ``type_hint`` supporting scalars, ``Path``, ``list[T]``, and ``dict[K, V]``."""
    if type_hint is bool:
        return _coerce_bool(value)

    origin = get_origin(type_hint)
    args = get_args(type_hint)

    if type_hint is list or origin is list or type_hint is tuple or origin is tuple:
        elem_type: Any = args[0] if args else str
        stripped = value.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            try:
                decoded = decode_json(stripped)
                if isinstance(decoded, list):
                    items = [_coerce_scalar_elem(key, item, elem_type) for item in decoded]
                    return tuple(items) if (type_hint is tuple or origin is tuple) else items
            except Exception as exc:
                msg = f"Failed to parse JSON list environment variable {key}={value}"
                raise ValueError(msg) from exc
        raw_parts = [part.strip() for part in stripped.split(",") if part.strip()] if stripped else []
        items = [_coerce_scalar_elem(key, part, elem_type) for part in raw_parts]
        return tuple(items) if (type_hint is tuple or origin is tuple) else items

    if type_hint is dict or origin is dict:
        val_type: Any = args[1] if len(args) >= 2 else str
        stripped = value.strip()
        if stripped.startswith("{") and stripped.endswith("}"):
            try:
                decoded = decode_json(stripped)
                if isinstance(decoded, dict):
                    return {
                        str(k): (v if val_type is Any else _coerce_scalar_elem(key, v, val_type))
                        for k, v in decoded.items()
                    }
            except Exception as exc:
                msg = f"Failed to parse JSON dict environment variable {key}={value}"
                raise ValueError(msg) from exc
        parsed_map: dict[str, Any] = {}
        for entry in stripped.split(","):
            piece = entry.strip()
            if not piece:
                continue
            if "=" not in piece:
                msg = f"Invalid key=value entry in environment variable {key}={value}"
                raise ValueError(msg)
            k, v = piece.split("=", 1)
            parsed_map[k.strip()] = v.strip() if val_type is Any else _coerce_scalar_elem(key, v.strip(), val_type)
        return parsed_map

    if type_hint is Path:
        return Path(value)

    if callable(type_hint):
        try:
            return type_hint(value)
        except (ValueError, TypeError) as e:
            type_name = getattr(type_hint, "__name__", str(type_hint))
            msg = f"Failed to coerce environment variable {key}={value} to {type_name}"
            raise ValueError(msg) from e

    return value


def _coerce_scalar_elem(key: str, raw: Any, elem_type: Any) -> Any:
    """Coerce a single list/dict element to ``elem_type``."""
    if elem_type is Any or elem_type is str:
        return str(raw)
    if elem_type is bool:
        return raw if isinstance(raw, bool) else _coerce_bool(str(raw))
    if isinstance(elem_type, type) and isinstance(raw, elem_type):
        return raw
    try:
        return elem_type(raw)
    except (ValueError, TypeError) as e:
        type_name = getattr(elem_type, "__name__", str(elem_type))
        msg = f"Failed to coerce element {raw!r} in environment variable {key} to {type_name}"
        raise ValueError(msg) from e
