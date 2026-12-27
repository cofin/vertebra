"""Strict numeric limit, timeout, and Host header validation helpers for agent modules."""

import ipaddress
import math
import socket
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import urlsplit

from vertebra.utils.validation import contains_control_or_whitespace

if TYPE_CHECKING:
    from vertebra.agent.mcp.models import MCPConfig

__all__ = (
    "cors_allow_origin",
    "is_disallowed_ip",
    "is_googleapis_https_url",
    "match_allowed_host",
    "origin_allowed",
    "parse_literal_ip",
    "require_non_negative_finite",
    "require_non_negative_int",
    "require_positive_finite",
    "require_positive_int",
    "resolve_os_host_ips",
    "validate_allowed_host_patterns",
    "validate_resource_segment",
)

_FORBIDDEN_HOST_CHARS: frozenset[str] = frozenset({",", "/", "?", "#", "@", "\\"})
_MAX_PORT: int = 65535


_CGNAT_NETWORK: Final = ipaddress.IPv4Network("100.64.0.0/10")


def is_disallowed_ip(addr: ipaddress.IPv4Address | ipaddress.IPv6Address, *, allow_loopback: bool = False) -> bool:
    """Require a public destination, including both endpoints of a tunnel."""
    if isinstance(addr, ipaddress.IPv6Address):
        if (mapped := addr.ipv4_mapped) is not None:
            return is_disallowed_ip(mapped, allow_loopback=allow_loopback)
        if (embedded := addr.sixtofour) is not None and is_disallowed_ip(embedded):
            return True
        if (endpoints := addr.teredo) is not None and any(is_disallowed_ip(ip) for ip in endpoints):
            return True
    elif addr in _CGNAT_NETWORK:
        return True
    if addr.is_loopback:
        return not allow_loopback
    return not addr.is_global or addr.is_multicast or addr.is_reserved or addr.is_link_local or addr.is_unspecified


def is_googleapis_https_url(url: str) -> bool:
    """Return True when ``url`` is an HTTPS ``googleapis.com`` endpoint without userinfo or custom port."""
    if not url or contains_control_or_whitespace(url):
        return False
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    if parsed.scheme != "https":
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    if port not in (None, 443):
        return False
    hostname = parsed.hostname
    if not hostname:
        return False
    return hostname == "googleapis.com" or hostname.endswith(".googleapis.com")


def parse_literal_ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Recognize scoped IPv6 and numeric IPv4 literals without resolving names."""
    literal = host.partition("%")[0]
    try:
        return ipaddress.ip_address(literal)
    except ValueError:
        pass
    if not literal.startswith(("0x", "0X")) and not literal.isdecimal():
        return None
    try:
        return ipaddress.IPv4Address(int(literal, 16 if literal.startswith(("0x", "0X")) else 10))
    except ValueError:
        return None


def resolve_os_host_ips(host: str, port: int | None = None) -> tuple[str, ...]:
    """Resolve stream addresses in system order on a worker thread."""
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return tuple(dict.fromkeys(str(info[4][0]) for info in infos))


def require_positive_int(value: Any, name: str) -> int:
    """Validate that ``value`` is a strictly positive integer and not a ``bool``.

    Raises:
        ValueError: When ``value`` is a ``bool``, not an ``int``, or ``<= 0``.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        msg = f"{name} must be a positive integer"
        raise ValueError(msg)
    return value


def require_non_negative_int(value: Any, name: str) -> int:
    """Validate that ``value`` is a non-negative integer and not a ``bool``.

    Raises:
        ValueError: When ``value`` is a ``bool``, not an ``int``, or ``< 0``.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        msg = f"{name} must be a non-negative integer"
        raise ValueError(msg)
    return value


def require_positive_finite(value: Any, name: str) -> float:
    """Validate that ``value`` is a strictly positive finite number and not a ``bool``.

    Raises:
        ValueError: When ``value`` is a ``bool``, non-numeric, NaN/infinite, or ``<= 0``.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        msg = f"{name} must be a positive finite number"
        raise ValueError(msg)
    return float(value)


def require_non_negative_finite(value: Any, name: str) -> float:
    """Validate that ``value`` is a non-negative finite number and not a ``bool``.

    Raises:
        ValueError: When ``value`` is a ``bool``, non-numeric, NaN/infinite, or ``< 0``.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        msg = f"{name} must be a non-negative finite number"
        raise ValueError(msg)
    return float(value)


def validate_allowed_host_patterns(allowed_hosts: Sequence[object], name: str = "MCPConfig.allowed_hosts") -> None:
    """Validate exact host, ``host:port``, and wildcard-port ``host:*`` entries.

    Raises:
        ValueError: When any pattern is empty, non-ASCII, contains whitespace/control or
            forbidden authority characters, or uses an invalid wildcard port suffix.
    """
    for entry in allowed_hosts:
        if (
            not isinstance(entry, str)
            or not entry
            or not entry.isascii()
            or contains_control_or_whitespace(entry)
            or any(ch in _FORBIDDEN_HOST_CHARS for ch in entry)
        ):
            msg = f"{name} entries must be non-empty ASCII host patterns without whitespace"
            raise ValueError(msg)
        if entry.endswith(":*"):
            prefix = entry[:-2]
            if not prefix or "*" in prefix:
                msg = f"{name} wildcard-port pattern {entry!r} requires a valid host prefix"
                raise ValueError(msg)
        elif "*" in entry:
            msg = f"{name} only supports wildcard port patterns ending with ':*', got {entry!r}"
            raise ValueError(msg)


def match_allowed_host(host: str | None, allowed_hosts: Sequence[str]) -> bool:
    """Return True when ``host`` matches an allowed exact ``host``, ``host:port``, or ``host:*`` pattern.

    Matching is ASCII case-insensitive. Wildcard port patterns such as ``localhost:*`` and
    ``[::1]:*`` match both the bare host and the host followed by a valid TCP port (``1..65535``).
    Malformed ``Host`` values containing commas, control characters, whitespace, or authority
    delimiters are rejected even when ``allowed_hosts`` is empty.
    """
    if not allowed_hosts:
        if host is None or host == "":
            return True
        return (
            host.isascii()
            and not contains_control_or_whitespace(host)
            and not any(ch in _FORBIDDEN_HOST_CHARS for ch in host)
        )
    if (
        not isinstance(host, str)
        or not host
        or not host.isascii()
        or contains_control_or_whitespace(host)
        or any(ch in _FORBIDDEN_HOST_CHARS for ch in host)
    ):
        return False
    normalized_host = host.lower()
    for pattern in allowed_hosts:
        normalized_pattern = pattern.lower()
        if normalized_pattern.endswith(":*"):
            prefix = normalized_pattern[:-2]
            if not prefix:
                continue
            if normalized_host == prefix:
                return True
            if normalized_host.startswith(f"{prefix}:"):
                port_str = normalized_host[len(prefix) + 1 :]
                if port_str and port_str.isascii() and port_str.isdigit():
                    port = int(port_str)
                    if 1 <= port <= _MAX_PORT:
                        return True
        elif normalized_host == normalized_pattern:
            return True
    return False


def origin_allowed(origin: str | None, host: str | None, allowed_origins: Sequence[str]) -> bool:
    """Return True when ``origin`` is absent, explicitly allowed, or same-origin with ``host``."""
    if not origin:
        return True
    if not origin.isascii() or contains_control_or_whitespace(origin):
        return False
    if "*" in allowed_origins or origin in allowed_origins:
        return True
    return bool(host and (origin in (f"http://{host}", f"https://{host}")))


def cors_allow_origin(origin: str | None, host: str | None, config: "MCPConfig") -> str:
    """Return the ``Access-Control-Allow-Origin`` value for an allowed request."""
    if not origin or not origin.isascii() or contains_control_or_whitespace(origin):
        return "*"
    allowed = config.allowed_origins
    if origin in allowed or (host and origin in {f"http://{host}", f"https://{host}"}):
        return origin
    return "*"


def validate_resource_segment(value: str, name: str) -> str:
    """Validate a single non-empty GCP resource path segment without traversal or metacharacters."""
    cleaned = value.strip()
    if (
        not cleaned
        or cleaned == "."
        or contains_control_or_whitespace(cleaned)
        or "/" in cleaned
        or "\\" in cleaned
        or ".." in cleaned
        or "?" in cleaned
        or "#" in cleaned
        or "%" in cleaned
        or ":" in cleaned
    ):
        msg = f"{name} must be a non-empty resource segment without '/', '..', '%', ':', or whitespace"
        raise ValueError(msg)
    return cleaned
