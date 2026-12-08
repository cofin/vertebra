"""Unit tests for MCPSurfaceMiddleware and normalized exclude-path matching."""

from __future__ import annotations

from collections.abc import MutableMapping
from typing import Any

import pytest

from vertebra.framework.security import MCPSurfaceMiddleware
from vertebra.framework.security import _surface as security_surface_mod


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("scope_type", "path", "include_oauth", "allowed"),
    [
        ("http", "/mcp", False, True),
        ("http", "/mcp/sse", False, True),
        ("http", "/healthz", False, True),
        ("http", "/readyz", False, True),
        ("http", "/livez", False, True),
        ("http", "/mcp-other", False, False),
        ("http", "/mcp/../admin", False, False),
        ("http", "/.well-known/oauth-protected-resource/mcp", False, False),
        ("http", "/.well-known/oauth-protected-resource/mcp", True, True),
        ("websocket", "/admin/ws", False, False),
        ("websocket", "/mcp/ws", False, True),
    ],
)
async def test_mcp_surface_middleware(scope_type: str, path: str, include_oauth: bool, allowed: bool) -> None:
    """MCPSurfaceMiddleware forwards allowed paths, returns 404 for HTTP, and closes WebSockets with 1008."""
    forwarded: list[str] = []
    sent: list[MutableMapping[str, Any]] = []

    async def inner(scope: Any, _receive: Any, _send: Any) -> None:
        forwarded.append(str(scope.get("path")))

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b""}

    async def send(msg: MutableMapping[str, Any]) -> None:
        sent.append(msg)

    middleware = MCPSurfaceMiddleware(inner, include_oauth_metadata=include_oauth)
    scope: dict[str, Any] = {"type": scope_type, "path": path, "raw_path": path.encode("ascii")}
    await middleware(scope, receive, send)

    if allowed:
        assert forwarded == [path]
        assert sent == []
    elif scope_type == "http":
        assert forwarded == []
        assert sent[0]["status"] == 404
    else:
        assert forwarded == []
        assert sent == [{"type": "websocket.close", "code": 1008}]


@pytest.mark.parametrize(
    ("path", "patterns", "expected"),
    [
        ("/healthz", ("/healthz",), True),
        ("//healthz/", ("/healthz",), True),
        ("/healthz/.", ("/healthz",), True),
        ("/public/docs", ("/public/*",), True),
        ("/public//docs", ("/public/*",), True),
        ("/public/../admin", ("/public/*",), False),
        ("/public/sub/../../admin", ("/public/*",), False),
        ("/a/b/../../healthz", ("/healthz",), True),
        ("/public", ("/public/*",), False),
    ],
)
def test_security_plugin_is_excluded_path_normalization(
    path: str,
    patterns: tuple[str, ...],
    expected: bool,
) -> None:
    """Normalized exclude-path matching collapses redundant slashes and dot segments."""
    compiled = security_surface_mod._normalize_exclude_patterns(patterns)
    assert security_surface_mod._matches_excluded_path(path, compiled) is expected
