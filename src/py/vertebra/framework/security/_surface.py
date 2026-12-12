"""MCP ASGI surface allowlist middleware and request path/header parsing helpers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, MutableMapping, Sequence

    from vertebra._vertebra import Request

__all__ = (
    "MCPSurfaceMiddleware",
    "_decode_request_raw_path",
    "_find_cookie",
    "_forwarded_hop",
    "_matches_excluded_path",
    "_normalize_exclude_patterns",
    "_parse_cookies",
)


class MCPSurfaceMiddleware:
    """ASGI wrapper restricting reachable HTTP and WebSocket paths to an explicit allowlist.

    Unmatched HTTP requests receive ``404 Not Found`` and unmatched WebSocket upgrades
    are closed with code ``1008`` (policy violation). Lifespan scopes pass through unchanged.
    """

    __slots__ = ("_allowed_prefixes", "_app")

    def __init__(
        self,
        app: _AsgiApp,
        *,
        mcp_base_path: str = "/mcp",
        allowed_prefixes: Sequence[str] | None = None,
        include_oauth_metadata: bool = False,
    ) -> None:
        """Initialize the surface middleware around an ASGI application.

        Args:
            app: Downstream ASGI 3.0 callable.
            mcp_base_path: Base path for the MCP surface when ``allowed_prefixes`` is omitted.
            allowed_prefixes: Explicit sequence of allowed path prefixes. When ``None``, defaults
                to ``mcp_base_path``, ``/healthz``, ``/readyz``, ``/livez``, and optionally
                ``/.well-known/oauth-protected-resource``.
            include_oauth_metadata: Include ``/.well-known/oauth-protected-resource`` in the
                default prefix list when ``allowed_prefixes`` is omitted.
        """
        self._app = app
        if allowed_prefixes is not None:
            raw_prefixes = tuple(allowed_prefixes)
        else:
            defaults: list[str] = [mcp_base_path, *_DEFAULT_MCP_HEALTH_PATHS]
            if include_oauth_metadata:
                defaults.append(_OAUTH_PROTECTED_RESOURCE_PREFIX)
            raw_prefixes = tuple(defaults)
        self._allowed_prefixes: tuple[str, ...] = tuple(
            dict.fromkeys(_normalize_request_path(prefix).rstrip("/") or "/" for prefix in raw_prefixes if prefix)
        )

    @property
    def allowed_prefixes(self) -> tuple[str, ...]:
        """Normalized tuple of allowed path prefixes without trailing slashes (except ``'/'``)."""
        return self._allowed_prefixes

    def is_allowed(self, path: str) -> bool:
        """Return True when the normalized request path matches a configured prefix boundary."""
        if not path or not path.startswith("/"):
            return False
        normalized = _normalize_request_path(path).rstrip("/") or "/"
        for prefix in self._allowed_prefixes:
            if prefix == "/" or normalized == prefix or normalized.startswith(f"{prefix}/"):
                return True
        return False

    async def __call__(self, scope: _AsgiScope, receive: _AsgiReceive, send: _AsgiSend) -> None:
        """Forward allowed requests, reply 404 to disallowed HTTP paths, and close disallowed WebSockets with 1008."""
        scope_type = scope.get("type")
        if scope_type not in {"http", "websocket"}:
            await self._app(scope, receive, send)
            return
        raw_path = scope.get("raw_path")
        if isinstance(raw_path, bytes):
            try:
                candidate = raw_path.decode("ascii").split("?", 1)[0]
            except UnicodeDecodeError:
                candidate = ""
        else:
            candidate = str(scope.get("path", ""))
        if self.is_allowed(candidate):
            await self._app(scope, receive, send)
            return
        if scope_type == "websocket":
            await send({"type": "websocket.close", "code": 1008})
            return
        body = b'{"status_code":404,"detail":"Not Found"}'
        await send(
            {
                "type": "http.response.start",
                "status": 404,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})


_DEFAULT_MCP_HEALTH_PATHS: tuple[str, ...] = ("/healthz", "/readyz", "/livez")
_OAUTH_PROTECTED_RESOURCE_PREFIX: str = "/.well-known/oauth-protected-resource"

type _AsgiScope = MutableMapping[str, Any]
type _AsgiReceive = Callable[[], Awaitable[MutableMapping[str, Any]]]
type _AsgiSend = Callable[[MutableMapping[str, Any]], Awaitable[None]]
type _AsgiApp = Callable[[_AsgiScope, _AsgiReceive, _AsgiSend], Awaitable[None]]
type _NormalizedExcludePatterns = tuple[frozenset[str], tuple[str, ...]]


def _normalize_exclude_patterns(patterns: Iterable[str]) -> _NormalizedExcludePatterns:
    """Pre-normalize exact and ``*``-wildcard exclude paths into an O(1) lookup set and prefix tuple."""
    exact: set[str] = set()
    prefixes: list[str] = []
    for pattern in patterns:
        if pattern.endswith("*"):
            prefixes.append(_normalize_request_path(pattern[:-1]))
        else:
            exact.add(_normalize_request_path(pattern).rstrip("/") or "/")
    return frozenset(exact), tuple(dict.fromkeys(prefixes))


def _matches_excluded_path(path: str, patterns: _NormalizedExcludePatterns) -> bool:
    """Return True when normalized ``path`` matches a pre-normalized exact path or ``*`` prefix."""
    exact, prefixes = patterns
    if not path or (not exact and not prefixes):
        return False
    canonical = _normalize_request_path(path)
    if exact and (canonical.rstrip("/") or "/") in exact:
        return True
    return bool(prefixes) and canonical.startswith(prefixes)


def _normalize_request_path(path: str) -> str:
    """Collapse redundant slashes and resolve ``.`` and ``..`` segments, preserving a trailing slash."""
    if not path:
        return "/"
    trailing_slash = path.endswith(("/", "/.", "/..")) or path in {".", ".."}
    parts: list[str] = []
    for segment in path.split("/"):
        if not segment or segment == ".":
            continue
        if segment == "..":
            if parts:
                parts.pop()
            continue
        parts.append(segment)
    if not parts:
        return "/"
    joined = "/" + "/".join(parts)
    return f"{joined}/" if trailing_slash else joined


def _decode_request_raw_path(request: Request) -> str | None:
    """Extract ASCII ``raw_path`` from a native ``Request``, falling back to ``None`` if non-ASCII."""
    try:
        return request.raw_path.decode("ascii")
    except UnicodeDecodeError:
        return None


def _forwarded_hop(field_lines: list[str], trusted_hops: int) -> str | None:
    """Return the hop ``trusted_hops`` from the right of a forwarded-for field, or None when it has too few.

    Repeated field lines are read as one comma-separated list and empty
    hops are dropped, so entries a client prepends never shift the result.
    """
    hops = [hop for line in field_lines for part in line.split(",") if (hop := part.strip())]
    return hops[-trusted_hops] if len(hops) >= trusted_hops else None


def _parse_cookies(cookie_lines: list[str]) -> dict[str, str]:
    """Parse every ``Cookie`` field line into a name-to-value map.

    HTTP/2 and HTTP/3 clients may split cookies across several field lines, so all lines
    are read as one ``;``-separated list. The first pair for a name wins, one pair of
    surrounding double quotes is removed, and pairs without ``=`` are skipped.
    """
    cookies: dict[str, str] = {}
    if not cookie_lines:
        return cookies
    for pair in ";".join(cookie_lines).split(";"):
        key, separator, value = pair.partition("=")
        if separator:
            key = key.strip()
            if key not in cookies:
                value = value.strip()
                if '"' in value and len(value) >= 2 and value[0] == value[-1] == '"':
                    value = value[1:-1]
                cookies[key] = value
    return cookies


def _find_cookie(cookie_lines: list[str], name: str) -> str | None:
    """Return ``_parse_cookies(cookie_lines).get(name)`` without building the map.

    Security hooks look up one cookie per request, so this stops at the first matching pair
    and applies the same splitting, first-wins, and unquoting rules as ``_parse_cookies``.
    """
    for pair in ";".join(cookie_lines).split(";"):
        key, separator, value = pair.partition("=")
        if separator and key.strip() == name:
            value = value.strip()
            if '"' in value and len(value) >= 2 and value[0] == value[-1] == '"':
                return value[1:-1]
            return value
    return None
