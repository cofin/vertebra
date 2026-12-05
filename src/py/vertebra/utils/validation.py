"""Shared URL, audience, control-character, and immutable mapping validation helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, NoReturn
from urllib.parse import urlsplit

__all__ = (
    "FrozenDict",
    "contains_control_or_whitespace",
    "validate_https_url",
    "validate_strict_audiences",
)

_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "::1", "localhost"})
_FORBIDDEN_URL_CHARS: frozenset[str] = frozenset({'"', "\\", "?", "#"})


class FrozenDict[K, V](dict[K, V]):
    """Read-only dict subclass that raises TypeError on mutating operations.

    Inheriting from ``dict`` allows ``msgspec`` and ``json`` encoders to serialize
    instances directly as JSON objects without custom encoding hooks.
    """

    @staticmethod
    def _reject_mutation(*_args: Any, **_kwargs: Any) -> NoReturn:
        msg = "FrozenDict does not support item mutation"
        raise TypeError(msg)

    __setitem__ = _reject_mutation
    __delitem__ = _reject_mutation
    clear = _reject_mutation
    pop = _reject_mutation
    popitem = _reject_mutation
    setdefault = _reject_mutation
    update = _reject_mutation
    __ior__ = _reject_mutation

    def copy(self) -> FrozenDict[K, V]:
        """Return a shallow immutable copy of this mapping."""
        return FrozenDict(self)

    def __repr__(self) -> str:
        """Return a developer-readable representation distinguishing FrozenDict from dict."""
        return f"FrozenDict({dict.__repr__(self)})"

    @classmethod
    def from_mapping(cls, data: Mapping[K, V] | None) -> FrozenDict[K, V]:
        """Construct a FrozenDict from an optional mapping, returning an existing instance as-is."""
        if isinstance(data, cls):
            return data
        if not data:
            return cls()
        return cls(data)


def contains_control_or_whitespace(value: str) -> bool:
    """Return True when ``value`` contains any ASCII control character or whitespace."""
    return any(ord(ch) <= 32 or ord(ch) == 127 or ch.isspace() for ch in value)


def validate_https_url(
    url: str,
    *,
    origin_only: bool = False,
    allow_loopback_http: bool = False,
    label: str = "url",
) -> str:
    """Validate an absolute ASCII HTTPS URL without userinfo, query parameters, or fragments.

    Args:
        url: Candidate URL string.
        origin_only: When True, reject any path component (require strict ``https://host[:port]``).
        allow_loopback_http: When True, allow plain ``http://`` URLs targeting loopback hosts
            (``127.0.0.1``, ``::1``, or ``localhost``).
        label: Field or concept name included in ``ValueError`` messages.

    Returns:
        The validated URL string unchanged.

    Raises:
        ValueError: When ``url`` violates scheme, character, host, port, or origin constraints.
    """
    if (
        not isinstance(url, str)
        or not url
        or not url.isascii()
        or not url.isprintable()
        or contains_control_or_whitespace(url)
        or any(ch in _FORBIDDEN_URL_CHARS for ch in url)
    ):
        msg = f"{label} must be a printable ASCII absolute URL without whitespace, query, or fragment"
        raise ValueError(msg)

    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError as exc:
        msg = f"Invalid {label}: {exc}"
        raise ValueError(msg) from exc

    if parsed.username is not None or parsed.password is not None or port == 0:
        msg = f"{label} must not include userinfo or port 0"
        raise ValueError(msg)

    host = parsed.hostname
    if not host:
        msg = f"{label} must include a non-empty hostname"
        raise ValueError(msg)

    is_https = parsed.scheme == "https" and url.startswith("https://")
    is_loopback_http = (
        allow_loopback_http and parsed.scheme == "http" and url.startswith("http://") and host in _LOOPBACK_HOSTS
    )
    if not is_https and not is_loopback_http:
        msg = f"{label} must use https://"
        raise ValueError(msg)

    if origin_only and parsed.path != "":
        msg = f"{label} must be a strict origin without a path component"
        raise ValueError(msg)

    return url


def validate_strict_audiences(
    audiences: str | Sequence[str],
    *,
    label: str = "audience",
) -> tuple[str, ...]:
    """Normalize and validate one or more non-empty audience identifiers.

    Args:
        audiences: Single audience string or sequence of audience strings.
        label: Field name included in ``ValueError`` messages.

    Returns:
        Deduplicated tuple of validated audience strings in arrival order.

    Raises:
        ValueError: When no audiences are given or any entry is empty or contains
            control or whitespace characters.
    """
    if isinstance(audiences, str):
        raw_items: Sequence[str] = (audiences,)
    elif isinstance(audiences, (bytes, bytearray)) or not isinstance(audiences, Sequence):
        msg = f"{label} must be a string or sequence of strings"
        raise ValueError(msg)
    else:
        raw_items = audiences

    validated: list[str] = []
    for item in raw_items:
        if not isinstance(item, str) or not item or contains_control_or_whitespace(item):
            msg = f"{label} entries must be non-empty strings without control or whitespace characters"
            raise ValueError(msg)
        validated.append(item)

    if not validated:
        msg = f"{label} must contain at least one entry"
        raise ValueError(msg)

    return tuple(dict.fromkeys(validated))
