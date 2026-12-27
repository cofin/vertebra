"""Formatting and suggestion helpers for dependency injection diagnostics."""

import difflib
import inspect
import reprlib
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from vertebra.di.core import Provider

__all__ = (
    "_bounded_repr",
    "_describe_callable",
    "_describe_provider",
    "_format_key",
    "_format_key_chain",
    "_format_scope_chain",
    "_suggest_key",
)

_bounded_repr = reprlib.Repr()
_bounded_repr.maxother = 200


def _format_key(key: Any) -> str:
    """Format a dependency key for diagnostic output."""
    if isinstance(key, str):
        return repr(key)
    return getattr(key, "__qualname__", None) or getattr(key, "__name__", None) or repr(key)


def _format_scope_chain(scopes: tuple[str, ...]) -> str:
    """Format an ordered tuple of scope names."""
    return " -> ".join(repr(scope) for scope in scopes)


def _format_key_chain(path: tuple[Any, ...]) -> str:
    """Format an ordered sequence of dependency keys."""
    return " -> ".join(_format_key(key) for key in path)


def _describe_callable(fn: Any) -> str:
    """Return a best-effort description of a callable with file and line when available."""
    name = getattr(fn, "__qualname__", None) or getattr(fn, "__name__", None)
    if name is None:
        name = f"{type(fn).__qualname__} instance"
    try:
        source_file = inspect.getsourcefile(fn)
        _, line_number = inspect.getsourcelines(fn)
    except (TypeError, OSError):
        return name
    if source_file is None:
        return name
    return f"{name} ({source_file}:{line_number})"


def _describe_provider(provider: "Provider") -> str:
    """Return a human-readable description for a seed or factory provider."""
    if provider.is_seed:
        return "declared as a seed"
    return _describe_callable(provider.fn)


def _suggest_key(key: Any, known: Iterable[Any]) -> str:
    """Return a suggestion suffix for a missing key based on close matches or cross-kind names."""
    known_list = list(known)
    names = {known_key: known_key for known_key in known_list if isinstance(known_key, str)}
    types = {_format_key(known_key): known_key for known_key in known_list if not isinstance(known_key, str)}
    if isinstance(key, str):
        matches = difflib.get_close_matches(key, names, n=3)
        if matches:
            return "\n  did you mean: " + ", ".join(repr(match) for match in matches) + "?"
        other: dict[str, Any] = types
        lookup = key
    else:
        other = names
        lookup = _format_key(key)
    by_lower = {candidate.lower(): candidate for candidate in other}
    for match in difflib.get_close_matches(lookup.lower(), by_lower, n=1):
        found = other[by_lower[match]]
        if isinstance(found, str):
            return f"\n  but a similar provider with the string key {_format_key(found)} was found"
        return f"\n  but a similar provider with the type key {_format_key(found)} was found"
    return ""
