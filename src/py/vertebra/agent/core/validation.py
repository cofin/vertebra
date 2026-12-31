"""Strict numeric limit, timeout, and Host header validation helpers for agent modules."""

import ipaddress
import math
import socket
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import urlsplit

from vertebra.agent.core.awaitables import maybe_await
from vertebra.utils.concurrency import run_sync
from vertebra.utils.validation import contains_control_or_whitespace

if TYPE_CHECKING:
    from vertebra.agent.mcp.models import MCPConfig

__all__ = (
    "BLOCKED_LOCAL_HOSTNAMES",
    "DEFAULT_LOOPBACK_ALLOWED_HOSTS",
    "LOCAL_HOST_SUFFIXES",
    "METADATA_HOSTNAMES",
    "assert_safe_remote_url",
    "check_remote_host",
    "cors_allow_origin",
    "is_disallowed_ip",
    "is_googleapis_https_url",
    "is_loopback_host",
    "loopback_allowed_hosts",
    "match_allowed_host",
    "origin_allowed",
    "parse_http_authority",
    "parse_literal_ip",
    "require_non_negative_finite",
    "require_non_negative_int",
    "require_positive_finite",
    "require_positive_int",
    "resolve_os_host_ips",
    "validate_allowed_host_patterns",
    "validate_resolved_ips",
    "validate_resource_segment",
)

_FORBIDDEN_HOST_CHARS: frozenset[str] = frozenset({",", "/", "?", "#", "@", "\\"})
_MAX_PORT: int = 65535
_CGNAT_NETWORK: Final = ipaddress.IPv4Network("100.64.0.0/10")
DEFAULT_LOOPBACK_ALLOWED_HOSTS: Final[tuple[str, ...]] = ("127.0.0.1:*", "localhost:*", "[::1]:*")
METADATA_HOSTNAMES: Final[frozenset[str]] = frozenset({"169.254.169.254", "metadata.google.internal", "instance-data"})
BLOCKED_LOCAL_HOSTNAMES: Final[frozenset[str]] = frozenset(
    {"localhost", "localhost.localdomain", "metadata.google.internal", "metadata.goog"}
)
LOCAL_HOST_SUFFIXES: Final[tuple[str, ...]] = (".localhost", ".local")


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
    """Recognize scoped IPv6 and legacy/shorthand/octal/hex IPv4 literals without resolving names."""
    if not host or not host.isascii() or contains_control_or_whitespace(host):
        return None
    if "%" in host:
        head, _, zone = host.partition("%")
        if not head or not zone or ":" not in head or "%" in zone:
            return None
        try:
            return ipaddress.IPv6Address(head)
        except ValueError:
            return None
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        pass
    try:
        return ipaddress.IPv4Address(socket.inet_aton(host))
    except (OSError, ValueError):
        return None


def is_loopback_host(host: str) -> bool:
    """Return True when ``host`` is a loopback hostname or loopback literal IP address."""
    cleaned = host.strip().lower()
    if not cleaned:
        return False
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    if cleaned in {"localhost", "localhost.localdomain"} or cleaned.endswith(".localhost"):
        return True
    addr = parse_literal_ip(cleaned)
    if addr is None:
        return False
    if addr.is_loopback:
        return True
    return isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None and addr.ipv4_mapped.is_loopback


def loopback_allowed_hosts(bind_host: str) -> tuple[str, ...]:
    """Return default loopback ``allowed_hosts`` patterns when ``bind_host`` is a loopback address."""
    if not is_loopback_host(bind_host):
        return ()
    cleaned = bind_host.strip().lower()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    addr = parse_literal_ip(cleaned)
    extra = f"[{addr}]:*" if isinstance(addr, ipaddress.IPv6Address) else f"{cleaned}:*"
    if extra in DEFAULT_LOOPBACK_ALLOWED_HOSTS:
        return DEFAULT_LOOPBACK_ALLOWED_HOSTS
    return (*DEFAULT_LOOPBACK_ALLOWED_HOSTS, extra)


def resolve_os_host_ips(host: str, port: int | None = None) -> tuple[str, ...]:
    """Resolve stream addresses in system order on a worker thread."""
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return tuple(dict.fromkeys(str(info[4][0]) for info in infos))


def parse_http_authority(
    url: str,
    *,
    require_https: bool = False,
    allow_userinfo: bool = False,
    strip_trailing_dot: bool = False,
    label: str = "URL",
    error_cls: type[Exception] = ValueError,
) -> tuple[str, str, int, str, str]:
    """Parse and validate an HTTP(S) URL into ``(scheme, host, port, path, authority)``."""
    if not url or not url.strip() or contains_control_or_whitespace(url):
        raise error_cls(f"Invalid {label}: {url!r}")
    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise error_cls(f"Invalid {label}: {url!r}") from exc
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise error_cls(f"Disallowed {label} scheme {scheme!r}; only 'http' and 'https' are permitted")
    if require_https and scheme != "https":
        raise error_cls(f"Insecure HTTP {label} is disallowed; use HTTPS")
    if not allow_userinfo and (parsed.username is not None or parsed.password is not None):
        raise error_cls(f"{label} must not contain embedded credentials: {url!r}")
    if not parsed.hostname:
        raise error_cls(f"{label} is missing a valid hostname: {url!r}")
    try:
        port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
    except ValueError as exc:
        raise error_cls(f"Invalid {label} port in {url!r}") from exc
    if port < 1 or port > _MAX_PORT:
        raise error_cls(f"Invalid {label} port {port} in {url!r}")
    host = parsed.hostname.lower()
    if strip_trailing_dot:
        host = host.rstrip(".")
    if not host:
        raise error_cls(f"{label} has empty hostname: {url!r}")
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    return scheme, host, port, path, parsed.netloc.lower()


def check_remote_host(
    host: str,
    *,
    allow_private: bool = False,
    allow_loopback: bool = False,
    blocked_hostnames: frozenset[str] = BLOCKED_LOCAL_HOSTNAMES,
    blocked_suffixes: tuple[str, ...] = LOCAL_HOST_SUFFIXES,
    label: str = "URL",
    error_cls: type[Exception] = ValueError,
) -> str | None:
    """Validate a normalized hostname or literal IP against SSRF policy.

    Returns ``None`` when ``allow_private`` is True or ``host`` is an already-validated
    literal IP; otherwise returns ``host`` for DNS resolution.
    """
    if allow_private:
        return None
    if host == "localhost" and allow_loopback:
        return None
    if host in blocked_hostnames or host.endswith(blocked_suffixes):
        raise error_cls(
            f"{label} targets a disallowed local or internal host {host!r} (blocked by private-address policy)"
        )
    literal_addr = parse_literal_ip(host)
    if literal_addr is not None:
        if is_disallowed_ip(literal_addr, allow_loopback=allow_loopback):
            raise error_cls(
                f"{label} targets a disallowed private or non-global IP address {host!r}"
                " (blocked by private-address policy)"
            )
        return None
    return host


def validate_resolved_ips(
    resolved_ips: Sequence[str],
    *,
    host: str = "",
    allow_loopback: bool = False,
    allow_private_non_link_local: bool = False,
    label: str = "URL",
    error_cls: type[Exception] = ValueError,
) -> tuple[str, ...]:
    """Validate DNS-resolved IP strings against outbound SSRF policy."""
    if not resolved_ips:
        raise error_cls(f"{label} resolved to no IP addresses")
    validated: list[str] = []
    for raw_ip in resolved_ips:
        cleaned_ip = raw_ip.split("%", 1)[0]
        try:
            addr = ipaddress.ip_address(cleaned_ip)
        except ValueError as exc:
            raise error_cls(f"{label} resolved to an invalid IP address {raw_ip!r}") from exc
        if allow_private_non_link_local:
            candidate: ipaddress.IPv4Address | ipaddress.IPv6Address = addr
            if isinstance(candidate, ipaddress.IPv6Address) and candidate.ipv4_mapped is not None:
                candidate = candidate.ipv4_mapped
            if candidate.is_link_local or candidate.is_multicast or candidate.is_unspecified:
                raise error_cls(f"{label} targets disallowed IP address: {addr}")
        elif is_disallowed_ip(addr, allow_loopback=allow_loopback):
            target = f" for {host!r}" if host else ""
            raise error_cls(f"{label}{target} resolved to a disallowed private or non-global IP {cleaned_ip!r}")
        validated.append(str(addr))
    return tuple(validated)


async def assert_safe_remote_url(
    url: str,
    *,
    allow_private: bool = False,
    allow_loopback: bool = False,
    require_https: bool = False,
    strip_trailing_dot: bool = False,
    dns_resolver: Callable[[str, int], Sequence[str] | Awaitable[Sequence[str]]] | None = None,
    enforce_os_dns: bool = True,
    blocked_hostnames: frozenset[str] = BLOCKED_LOCAL_HOSTNAMES,
    blocked_suffixes: tuple[str, ...] = LOCAL_HOST_SUFFIXES,
    label: str = "URL",
    error_cls: type[Exception] = ValueError,
) -> tuple[str, str, int]:
    """Validate an outbound HTTP(S) URL and its DNS-resolved addresses asynchronously."""
    scheme, host, port, _, _ = parse_http_authority(
        url,
        require_https=require_https,
        strip_trailing_dot=strip_trailing_dot,
        label=label,
        error_cls=error_cls,
    )
    resolvable_host = check_remote_host(
        host,
        allow_private=allow_private,
        allow_loopback=allow_loopback,
        blocked_hostnames=blocked_hostnames,
        blocked_suffixes=blocked_suffixes,
        label=label,
        error_cls=error_cls,
    )
    if resolvable_host is None:
        return scheme, host, port
    if dns_resolver is not None:
        try:
            raw_ips = await maybe_await(dns_resolver(resolvable_host, port))
        except error_cls:
            raise
        except Exception as exc:
            raise error_cls(f"{label} DNS resolution failed for {resolvable_host!r}") from exc
        resolved_ips: Sequence[str] = tuple(str(ip) for ip in raw_ips)
    elif enforce_os_dns:
        try:
            resolved_ips = await run_sync(resolve_os_host_ips, resolvable_host, port)
        except OSError as exc:
            raise error_cls(f"{label} DNS resolution failed for {resolvable_host!r}") from exc
    else:
        return scheme, host, port
    validate_resolved_ips(
        resolved_ips,
        host=resolvable_host,
        allow_loopback=allow_loopback,
        label=label,
        error_cls=error_cls,
    )
    return scheme, host, port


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
    """Validate exact host, ``host:port``, wildcard-port ``host:*``, and explicit ``*`` entries.

    Raises:
        ValueError: When any pattern is empty, non-ASCII, contains whitespace/control or
            forbidden authority characters, or uses an invalid wildcard pattern.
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
        if entry == "*":
            continue
        if entry.endswith(":*"):
            prefix = entry[:-2]
            if not prefix or "*" in prefix:
                msg = f"{name} wildcard-port pattern {entry!r} requires a valid host prefix"
                raise ValueError(msg)
        elif "*" in entry:
            msg = f"{name} only supports wildcard port patterns ending with ':*', got {entry!r}"
            raise ValueError(msg)


def match_allowed_host(host: str | None, allowed_hosts: Sequence[str]) -> bool:
    """Return True when ``host`` matches an allowed exact ``host``, ``host:port``, ``host:*``, or ``*`` pattern.

    Matching is ASCII case-insensitive. Wildcard port patterns such as ``localhost:*`` and
    ``[::1]:*`` match both the bare host and the host followed by a valid TCP port (``1..65535``).
    Malformed ``Host`` values containing commas, control characters, whitespace, or authority
    delimiters are rejected even when ``allowed_hosts`` is empty or contains ``"*"``.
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
        if normalized_pattern == "*":
            return True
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


def cors_allow_origin(origin: str | None, host: str | None, config: "MCPConfig") -> str | None:
    """Return the ``Access-Control-Allow-Origin`` value for an allowed request, or ``None`` when disallowed."""
    allowed = config.allowed_origins
    if not origin:
        return "*" if "*" in allowed else None
    if not origin.isascii() or contains_control_or_whitespace(origin):
        return None
    if origin in allowed or (host and origin in (f"http://{host}", f"https://{host}")):
        return origin
    if "*" in allowed:
        return "*"
    return None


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
