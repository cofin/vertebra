"""Unit tests for security configuration models, RequestPathAudience, and shared validation helpers."""

import json
import pickle
from collections.abc import MutableMapping
from typing import Any

import msgspec
import pytest

from vertebra.agent.core.identity import IdentityRequest
from vertebra.framework.security import (
    CsrfConfig,
    CsrfMiddleware,
    IapConfig,
    MCPSurfaceMiddleware,
    MemoryRateLimitStore,
    RateLimitConfig,
    RequestPathAudience,
    SecurityConfig,
    SecurityPlugin,
    TokenRouteConfig,
)
from vertebra.framework.security import surface as security_surface_mod
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json
from vertebra.utils.validation import (
    FrozenDict,
    contains_control_or_whitespace,
    validate_https_url,
    validate_strict_audiences,
)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("https://example.com", False),
        ("abc-123_./:", False),
        ("has space", True),
        ("has\ttab", True),
        ("has\rreturn", True),
        ("has\nnewline", True),
        ("has\x00nul", True),
        ("has\x7fdel", True),
        ("has\u00a0nbsp", True),
    ],
)
def test_contains_control_or_whitespace(value: str, expected: bool) -> None:
    """Detect ASCII control characters and Unicode whitespace reliably."""
    assert contains_control_or_whitespace(value) is expected


@pytest.mark.parametrize(
    ("url", "origin_only", "allow_loopback_http", "valid"),
    [
        ("https://idp.example.com/jwks.json", False, False, True),
        ("https://idp.example.com", True, False, True),
        ("https://idp.example.com:8443", True, False, True),
        ("https://192.0.2.10:8443", True, False, True),
        ("https://[::1]:8443", True, False, True),
        ("https://[2001:db8::1]", True, False, True),
        ("https://[2001:db8::1]:8443", True, False, True),
        ("https://idp.example.com/", True, False, False),
        ("https://idp.example.com/path", True, False, False),
        ("https://Api.Example.com/jwks.json", False, False, False),
        ("https://API.EXAMPLE.COM", True, False, False),
        ("https://[2001:DB8::1]:8443", True, False, False),
        ("https://[2001:DB8::1]/jwks.json", False, False, False),
        ("https://api.example.com:", True, False, False),
        ("https://api.example.com:/jwks.json", False, False, False),
        ("https://[::1]:", True, False, False),
        ("https://api.example.com:0443", True, False, False),
        ("https://api.example.com:0443/jwks.json", False, False, False),
        ("https://[::1]:08443", True, False, False),
        ("https://api.example.com:+443", True, False, False),
        ("http://127.0.0.1:8080/jwks", False, False, False),
        ("http://127.0.0.1:8080/jwks", False, True, True),
        ("http://localhost:9000/jwks", False, True, True),
        ("http://LocalHost:9000/jwks", False, True, False),
        ("http://[::1]:9000/jwks", False, True, True),
        ("http://example.com/jwks", False, True, False),
        ("https://user:pass@example.com/jwks", False, False, False),
        ("https://example.com:0/jwks", False, False, False),
        ("https://example.com/jwks?a=1", False, False, False),
        ("https://example.com/jwks#frag", False, False, False),
        ("https://example.com/jwks\r\n", False, False, False),
        ("https://exämple.com/jwks", False, False, False),
        ("", False, False, False),
    ],
)
def test_validate_https_url(url: str, origin_only: bool, allow_loopback_http: bool, valid: bool) -> None:
    """Validate strict HTTPS URLs, origin-only rules, and explicit loopback HTTP opt-in."""
    if valid:
        assert validate_https_url(url, origin_only=origin_only, allow_loopback_http=allow_loopback_http) == url
    else:
        with pytest.raises(ValueError):
            validate_https_url(url, origin_only=origin_only, allow_loopback_http=allow_loopback_http)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("api", ("api",)),
        (["api", "billing", "api"], ("api", "billing")),
        (("https://svc.example.com/mcp",), ("https://svc.example.com/mcp",)),
    ],
)
def test_validate_strict_audiences_valid(raw: str | list[str] | tuple[str, ...], expected: tuple[str, ...]) -> None:
    """Deduplicate and preserve order for valid audience inputs."""
    assert validate_strict_audiences(raw) == expected


@pytest.mark.parametrize("raw", ["", "   ", "bad space", "bad\nline", [], ["ok", ""], b"bytes"])
def test_validate_strict_audiences_invalid(raw: Any) -> None:
    """Reject empty, non-sequence, or whitespace/control-containing audiences."""
    with pytest.raises(ValueError):
        validate_strict_audiences(raw)


def test_frozen_dict_prevents_mutation_and_serializes_directly() -> None:
    """FrozenDict encodes natively with msgspec/json, preserves subclass copy/fromkeys, and unpickles immutable."""

    class _SubFrozenDict[K, V](FrozenDict[K, V]):
        pass

    empty: FrozenDict[str, int] = FrozenDict()
    frozen: FrozenDict[str, int] = FrozenDict({"a": 1, "b": 2})

    assert isinstance(empty, dict)
    assert isinstance(frozen, dict)
    assert empty == {}
    assert frozen["a"] == 1
    assert msgspec.json.encode(empty) == b"{}"
    assert msgspec.json.encode(frozen) == b'{"a":1,"b":2}'
    assert encode_json(frozen) == '{"a":1,"b":2}'
    assert json.loads(json.dumps(empty)) == {}
    assert json.loads(json.dumps(frozen)) == {"a": 1, "b": 2}
    assert isinstance(empty.copy(), FrozenDict)
    assert isinstance(frozen.copy(), FrozenDict)
    assert frozen.copy() == frozen
    assert FrozenDict.from_mapping(None) == {}
    assert FrozenDict.from_mapping(empty) is empty
    assert FrozenDict.from_mapping(frozen) is frozen

    unpickled = pickle.loads(pickle.dumps(frozen))
    assert isinstance(unpickled, FrozenDict)
    assert unpickled == frozen
    with pytest.raises(TypeError):
        unpickled["c"] = 3

    sub = _SubFrozenDict({"a": 1})
    sub_copy = sub.copy()
    assert type(sub_copy) is _SubFrozenDict
    assert sub_copy == sub
    with pytest.raises(TypeError):
        sub_copy["b"] = 2

    from_keys_default = FrozenDict.fromkeys(("x", "y"))
    assert type(from_keys_default) is FrozenDict
    assert from_keys_default == {"x": None, "y": None}
    with pytest.raises(TypeError):
        from_keys_default["z"] = 1

    from_keys_valued = FrozenDict.fromkeys(("x", "y"), 42)
    assert type(from_keys_valued) is FrozenDict
    assert from_keys_valued == {"x": 42, "y": 42}
    with pytest.raises(TypeError):
        from_keys_valued["x"] = 0

    sub_from_keys = _SubFrozenDict.fromkeys(("x",), 7)
    assert type(sub_from_keys) is _SubFrozenDict
    assert sub_from_keys == {"x": 7}
    with pytest.raises(TypeError):
        sub_from_keys["y"] = 8


@pytest.mark.parametrize(
    "initial",
    [
        pytest.param({}, id="empty"),
        pytest.param({"a": 1, "b": 2}, id="populated"),
    ],
)
def test_frozen_dict_rejects_mutations(initial: dict[str, int]) -> None:
    """FrozenDict raises TypeError on all item, attribute, and re-initialization mutations."""
    instance: FrozenDict[str, int] = FrozenDict(initial)
    target: Any = instance
    with pytest.raises(TypeError):
        instance["c"] = 3
    with pytest.raises(TypeError):
        del instance["a"]
    with pytest.raises(TypeError):
        instance.clear()
    with pytest.raises(TypeError):
        instance.pop("a")
    with pytest.raises(TypeError):
        instance.popitem()
    with pytest.raises(TypeError):
        instance.setdefault("c", 3)
    with pytest.raises(TypeError):
        instance.update({"c": 3})
    with pytest.raises(TypeError):
        instance |= {"c": 3}
    with pytest.raises(TypeError):
        target.__init__({"z": 9})
    with pytest.raises(TypeError):
        target.extra = 1
    with pytest.raises(TypeError):
        target._initialized = False
    with pytest.raises(TypeError):
        del target._initialized
    with pytest.raises(TypeError):
        del target.extra


@pytest.mark.parametrize(
    ("raw_path", "expected"),
    [
        ("/mcp", ("https://a.example.com/mcp", "https://b.example.com:8443/mcp")),
        (b"/mcp/tools?cursor=abc", ("https://a.example.com/mcp/tools", "https://b.example.com:8443/mcp/tools")),
    ],
)
def test_request_path_audience_valid(raw_path: str | bytes, expected: tuple[str, ...]) -> None:
    """RequestPathAudience joins strict HTTPS origins to raw_path, stripping query parameters."""
    resolver = RequestPathAudience(["https://a.example.com", "https://b.example.com:8443"])
    assert resolver(raw_path) == expected
    req = IdentityRequest(
        headers={"host": "spoofed.example.com"},
        raw_path=raw_path if isinstance(raw_path, str) else raw_path.decode("ascii"),
    )
    assert resolver(req) == expected


@pytest.mark.parametrize("bad_path", [None, "", "relative/path", "/mcp#frag", "/mcp bad", b"/mcp/\xff", "/mcp\r\n"])
def test_request_path_audience_rejects_invalid_paths(bad_path: Any) -> None:
    """RequestPathAudience rejects missing, relative, non-ASCII, whitespace, or fragment paths."""
    resolver = RequestPathAudience("https://a.example.com")
    with pytest.raises(ValueError):
        resolver.resolve(bad_path)


def test_request_path_audience_rejects_origin_with_path() -> None:
    """RequestPathAudience requires strict origin-only HTTPS URLs."""
    with pytest.raises(ValueError, match="strict origin"):
        RequestPathAudience("https://a.example.com/prefix")


def test_security_config_rejects_duplicate_iap_names_or_headers() -> None:
    """Multi-IAP configuration enforces distinct mechanism names and header names."""
    first = IapConfig(name="edge", header_name="x-edge-jwt", audience="https://svc.example.com/mcp")
    dup_name = IapConfig(name="edge", header_name="x-other-jwt", audience="https://svc.example.com/mcp")
    dup_header = IapConfig(name="other", header_name="X-Edge-Jwt", audience="https://svc.example.com/mcp")
    with pytest.raises(ValueError, match="Duplicate IapConfig.name"):
        SecurityConfig(iap=(first, dup_name))
    with pytest.raises(ValueError, match="Duplicate IapConfig.header_name"):
        SecurityConfig(iap=(first, dup_header))
    with pytest.raises(ValueError, match="at least one"):
        SecurityConfig(iap=())


@pytest.mark.parametrize(
    ("field_name", "expected_pattern"),
    [
        ("requests_per_window", r"RateLimitConfig\.requests_per_window must be at least 1"),
        ("window_seconds", r"RateLimitConfig\.window_seconds must be a finite positive number"),
        ("trusted_proxy_hops", r"RateLimitConfig\.trusted_proxy_hops must be at least 1"),
        ("max_keys", r"RateLimitConfig\.max_keys must be at least 1"),
    ],
)
def test_rate_limit_config_rejects_values_below_one(field_name: str, expected_pattern: str) -> None:
    """RateLimitConfig.__post_init__ rejects non-positive limits, windows, hop counts, and key bounds."""
    kwargs: dict[str, Any] = {field_name: 0}
    with pytest.raises(ValueError, match=expected_pattern):
        RateLimitConfig(**kwargs)


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(CsrfMiddleware, id="middleware"),
        pytest.param(lambda csrf: SecurityPlugin(SecurityConfig(csrf=csrf)), id="plugin"),
    ],
)
def test_csrf_config_with_empty_secret_is_rejected(build: Any) -> None:
    """An empty CsrfConfig.secret cannot sign tokens, so building the middleware or the plugin fails."""
    with pytest.raises(ValueError, match=r"CsrfConfig\.secret must be a non-empty string"):
        build(CsrfConfig(secret=""))


@pytest.mark.parametrize(
    ("field_name", "expected_pattern"),
    [
        ("requests_per_window", r"RateLimitConfig\.requests_per_window must be at least 1"),
        ("window_seconds", r"RateLimitConfig\.window_seconds must be a finite positive number"),
        ("trusted_proxy_hops", r"RateLimitConfig\.trusted_proxy_hops must be at least 1"),
        ("max_keys", r"RateLimitConfig\.max_keys must be at least 1"),
    ],
)
def test_rate_limit_config_values_below_one_are_rejected(field_name: str, expected_pattern: str) -> None:
    """Constructing RateLimitConfig fails for a non-positive limit, window, hop count, or key bound."""
    with pytest.raises(ValueError, match=expected_pattern):
        msgspec.structs.replace(RateLimitConfig(), **{field_name: 0})


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"refresh_path": "auth/refresh"}, id="relative-refresh-path"),
        pytest.param({"logout_path": "auth/logout"}, id="relative-logout-path"),
        pytest.param({"refresh_path": "/auth/re fresh"}, id="whitespace"),
        pytest.param({"logout_path": "/auth/logout\n"}, id="control-character"),
        pytest.param({"refresh_path": "/auth/session", "logout_path": "/auth/session"}, id="same-path"),
        pytest.param({"refresh_path": "/auth/session", "logout_path": "/auth/session/"}, id="same-path-trailing-slash"),
    ],
)
def test_token_route_config_rejects_invalid_paths(kwargs: dict[str, Any]) -> None:
    """TokenRouteConfig rejects relative, whitespace, control-character, and colliding endpoint paths."""
    with pytest.raises(ImproperConfigurationError, match="TokenRouteConfig"):
        TokenRouteConfig(**kwargs)


@pytest.mark.parametrize(
    ("store_url", "store_key_prefix"),
    [
        pytest.param("shm://default", "vertebra:rate_limit", id="shm-default"),
        pytest.param("memory://", "svc:rate_limit", id="memory-custom-prefix"),
        pytest.param("redis://127.0.0.1:6379/0", "edge:rl", id="redis-url"),
    ],
)
def test_rate_limit_config_accepts_store_url_and_prefix(store_url: str, store_key_prefix: str) -> None:
    """RateLimitConfig accepts valid cache store_url and store_key_prefix values."""
    cfg = RateLimitConfig(store_url=store_url, store_key_prefix=store_key_prefix)
    assert cfg.store is None
    assert cfg.store_url == store_url
    assert cfg.store_key_prefix == store_key_prefix


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"store": MemoryRateLimitStore(), "store_url": "shm://default"}, id="both-store-and-store-url"),
        pytest.param({"store_url": ""}, id="empty-store-url"),
        pytest.param({"store_url": "   \t\n"}, id="whitespace-store-url"),
        pytest.param({"store_key_prefix": ""}, id="empty-store-key-prefix"),
        pytest.param({"store_key_prefix": "   "}, id="whitespace-store-key-prefix"),
        pytest.param({"store_key_prefix": ":::"}, id="colon-only-store-key-prefix"),
    ],
)
def test_rate_limit_config_rejects_conflicting_or_blank_store_settings(kwargs: dict[str, Any]) -> None:
    """RateLimitConfig rejects setting both store and store_url or blank store_url/store_key_prefix."""
    with pytest.raises(ImproperConfigurationError):
        RateLimitConfig(**kwargs)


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
