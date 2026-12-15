"""Unit tests for CsrfMiddleware token signing, header/cookie verification, and path exclusions."""

from typing import Any

import pytest

from tests.unit.framework.security._security_doubles import _CSRF_SECRET, _status_route
from vertebra._vertebra import Request
from vertebra.framework.app import Vertebra, _make_handler_id
from vertebra.framework.security import (
    CsrfConfig,
    CsrfMiddleware,
    JWTAuthGuard,
    PermissionDeniedError,
    SecurityConfig,
    SecurityPlugin,
    TokenCookieConfig,
    exclude,
    public,
)
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.testing import SyncTestClient
from vertebra.typing import ImproperConfigurationError

_CSRF_EXCLUDES = ("/webhook", "/hooks/*")


def _csrf_route(path: str = "/submit") -> tuple[CsrfMiddleware, Any]:
    """Return the CSRF middleware of a SecurityPlugin app and the compiled spec of its POST route at path."""
    plugin = SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=_CSRF_SECRET, exclude_paths=_CSRF_EXCLUDES)))
    spec = _status_route(Vertebra(plugins=[plugin]), "POST", path)
    assert plugin.csrf_middleware is not None
    return plugin.csrf_middleware, spec


def _csrf_headers(middleware: CsrfMiddleware, templates: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Fill ``{token}``, ``{other}``, and ``{foreign}`` in header templates.

    ``token`` and ``other`` are two tokens issued by middleware; ``foreign`` is
    a token signed under another secret.
    """
    values = {
        "token": middleware.generate_token(),
        "other": middleware.generate_token(),
        "foreign": CsrfMiddleware(CsrfConfig(secret="another-secret")).generate_token(),
    }
    return [(name, template.format(**values)) for name, template in templates]


@pytest.mark.parametrize(
    "templates",
    [
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf={token}")], id="matching-pair"),
        pytest.param([("X-CSRF-Token", "{token}"), ("Cookie", "vtb_csrf={token}")], id="mixed-case-header-names"),
        pytest.param(
            [("x-csrf-token", "{token}"), ("cookie", "theme=dark; vtb_csrf={token}; lang=en")],
            id="cookie-among-others",
        ),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", 'vtb_csrf="{token}"')], id="quoted-cookie-value"),
        pytest.param(
            [("x-csrf-token", "{token}"), ("cookie", "theme=dark"), ("cookie", "vtb_csrf={token}")],
            id="cookie-on-a-second-field-line",
        ),
        pytest.param(
            [("x-csrf-token", "{token}"), ("cookie", "no-separator; =orphan; vtb_csrf={token}")],
            id="cookie-after-malformed-pairs",
        ),
    ],
)
def test_security_plugin_csrf_accepts_signed_matching_header_and_cookie(templates: list[tuple[str, str]]) -> None:
    """The CSRF guard admits an unsafe request whose header and vtb_csrf cookie carry the same issued token."""
    middleware, spec = _csrf_route()
    request = Request.from_parts("POST", "/submit", b"{}", headers=_csrf_headers(middleware, templates))
    assert spec.invoker(request) == {"status": "ok"}


@pytest.mark.parametrize(
    "templates",
    [
        pytest.param([], id="no-tokens"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf={other}")], id="mismatch"),
        pytest.param([("x-csrf-token", "{token}")], id="header-without-cookie"),
        pytest.param([("cookie", "vtb_csrf={token}")], id="cookie-without-header"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "csrf={token}")], id="cookie-under-another-name"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf_old={token}")], id="cookie-name-with-suffix"),
        pytest.param([("x-csrf-token", "token-a"), ("cookie", "vtb_csrf=token-a")], id="unsigned-pair"),
        pytest.param(
            [("x-csrf-token", "nonce.signature"), ("cookie", "vtb_csrf=nonce.signature")],
            id="unsigned-pair-with-separator",
        ),
        pytest.param(
            [("x-csrf-token", "{foreign}"), ("cookie", "vtb_csrf={foreign}")], id="signed-under-another-secret"
        ),
        pytest.param([("x-csrf-token", "x{token}"), ("cookie", "vtb_csrf=x{token}")], id="altered-nonce"),
        pytest.param([("x-csrf-token", "{token}0"), ("cookie", "vtb_csrf={token}0")], id="extended-signature"),
        pytest.param([("x-csrf-token", "té"), ("cookie", "vtb_csrf=té")], id="non-ascii-pair"),
        pytest.param([("x-csrf-token", "{token}é"), ("cookie", "vtb_csrf={token}é")], id="non-ascii-suffix"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", ";;;")], id="cookie-header-without-pairs"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf")], id="cookie-name-without-value"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "={token}")], id="cookie-value-without-name"),
    ],
)
def test_security_plugin_csrf_rejects_unpaired_unsigned_or_malformed_tokens(templates: list[tuple[str, str]]) -> None:
    """The CSRF guard answers 403 unless header and cookie carry the same token signed under the secret."""
    middleware, spec = _csrf_route()
    request = Request.from_parts("POST", "/submit", b"{}", headers=_csrf_headers(middleware, templates))
    with pytest.raises(PermissionDeniedError) as exc_info:
        spec.invoker(request)
    assert exc_info.value.status_code == 403


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/webhook", id="exact"),
        pytest.param("/hooks/github", id="wildcard-child"),
        pytest.param("/healthz", id="default-probe"),
    ],
)
def test_security_plugin_csrf_skips_excluded_paths(path: str) -> None:
    """Exact, wildcard, and SecurityConfig default exclusions bypass the CSRF guard."""
    _, spec = _csrf_route(path)
    assert spec.invoker(Request.from_parts("POST", path, b"{}")) == {"status": "ok"}


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/webhooks", id="sibling-of-exact"),
        pytest.param("/webhook/admin", id="child-of-exact"),
        pytest.param("/hooksmith", id="sibling-of-wildcard"),
        pytest.param("/healthz-admin", id="sibling-of-default-probe"),
    ],
)
def test_security_plugin_csrf_enforces_paths_sharing_a_prefix_with_exclusions(path: str) -> None:
    """Paths that only share a prefix with an exclusion stay CSRF protected."""
    _, spec = _csrf_route(path)
    with pytest.raises(PermissionDeniedError):
        spec.invoker(Request.from_parts("POST", path, b"{}"))


@pytest.mark.parametrize(
    ("header_token", "cookie_token"),
    [
        pytest.param("plain", "plain", id="unsigned-pair"),
        pytest.param("té", "té", id="non-ascii-pair"),
        pytest.param("\udc80", "\udc80", id="lone-surrogate-pair"),
        pytest.param("", "", id="empty-pair"),
    ],
)
def test_csrf_middleware_verify_request_refuses_tokens_it_did_not_issue(header_token: str, cookie_token: str) -> None:
    """CsrfMiddleware.verify_request returns False for equal header and cookie values that carry no valid signature."""
    csrf = CsrfMiddleware(CsrfConfig(secret=_CSRF_SECRET))
    assert csrf.verify_request("POST", {"x-csrf-token": header_token}, {"vtb_csrf": cookie_token}) is False


def test_csrf_middleware_case_insensitive_header_and_binding() -> None:
    """CsrfMiddleware matches headers case-insensitively and enforces optional session/principal binding."""
    csrf = CsrfMiddleware(CsrfConfig(secret="super-secret-csrf-key"))
    bound_token = csrf.generate_token(binding="session-42")
    assert csrf.verify_request("POST", {"X-Csrf-Token": bound_token}, {"vtb_csrf": bound_token}, binding="session-42")
    assert not csrf.verify_request(
        "POST", {"X-Csrf-Token": bound_token}, {"vtb_csrf": bound_token}, binding="session-99"
    )
    assert not csrf.verify_request("POST", {"X-Csrf-Token": bound_token}, {"vtb_csrf": bound_token})

    unbound_token = csrf.generate_token()
    assert csrf.verify_request("POST", {"X-CSRF-TOKEN": unbound_token}, {"vtb_csrf": unbound_token})
    assert not csrf.verify_request(
        "POST", {"X-CSRF-TOKEN": unbound_token}, {"vtb_csrf": unbound_token}, binding="session-42"
    )


def test_exclude_auth_policy_preserves_csrf_enforcement_on_state_changing_routes() -> None:
    """exclude() bypasses authentication while leaving CSRF enforcement active unless explicitly opted out."""
    plugin = SecurityPlugin(
        SecurityConfig(
            require_default=True,
            csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True),
        ),
        jwt_auth=JWTAuthGuard("jwt-secret-key-for-csrf-exclude-test"),
    )
    app = Vertebra(plugins=[plugin])

    @app.post("/auth-excluded", auth=exclude())
    def auth_excluded() -> dict[str, bool]:
        return {"ok": True}

    @app.post("/auth-and-csrf-excluded", auth=exclude(), opt={"csrf_required": False})
    def both_excluded() -> dict[str, bool]:
        return {"ok": True}

    assert plugin.csrf_middleware is not None
    spec_csrf = compile_handler_spec(app._handlers[_make_handler_id("POST", "/auth-excluded")])
    with pytest.raises(PermissionDeniedError):
        spec_csrf.invoker(
            Request.from_parts(
                "POST",
                "/auth-excluded",
                b"{}",
                handler_id=_make_handler_id("POST", "/auth-excluded"),
            )
        )

    token = plugin.csrf_middleware.generate_token()
    ok_req = Request.from_parts(
        "POST",
        "/auth-excluded",
        b"{}",
        handler_id=_make_handler_id("POST", "/auth-excluded"),
        headers=[("x-csrf-token", token), ("cookie", f"vtb_csrf={token}")],
    )
    assert spec_csrf.invoker(ok_req) == {"ok": True}

    spec_no_csrf = compile_handler_spec(app._handlers[_make_handler_id("POST", "/auth-and-csrf-excluded")])
    assert spec_no_csrf.invoker(
        Request.from_parts(
            "POST",
            "/auth-and-csrf-excluded",
            b"{}",
            handler_id=_make_handler_id("POST", "/auth-and-csrf-excluded"),
        )
    ) == {"ok": True}


def _cookieless_exempt_route() -> tuple[CsrfMiddleware, Any]:
    """Return the CSRF middleware and compiled spec of a public POST /auth/refresh route opting into cookieless exemption."""
    plugin = SecurityPlugin(
        SecurityConfig(
            csrf=CsrfConfig(secret=_CSRF_SECRET),
            token_cookies=TokenCookieConfig(),
            session_cookie="vtb_session",
            binding_cookie="vtb_bind",
        )
    )
    app = Vertebra(plugins=[plugin])

    @app.post("/auth/refresh", auth=public(), opt={"csrf_required": True, "csrf_exempt_cookieless": True})
    def refresh() -> dict[str, str]:
        return {"status": "ok"}

    assert plugin.csrf_middleware is not None
    return plugin.csrf_middleware, compile_handler_spec(app._handlers[_make_handler_id("POST", "/auth/refresh")])


@pytest.mark.parametrize(
    ("templates", "allowed"),
    [
        pytest.param([], True, id="no-cookie-no-header"),
        pytest.param([("cookie", "theme=dark")], True, id="unrelated-cookie"),
        pytest.param([("cookie", "__Host-vtb-access=a")], False, id="access-cookie"),
        pytest.param([("cookie", "theme=dark; __Host-vtb-refresh=r")], False, id="refresh-cookie"),
        pytest.param([("cookie", "vtb_csrf={token}")], False, id="csrf-cookie-without-header"),
        pytest.param([("cookie", "vtb_session=s")], False, id="session-cookie"),
        pytest.param([("cookie", "vtb_bind=b")], False, id="binding-cookie"),
        pytest.param([("cookie", "vtb_session-0=s")], False, id="chunked-session-cookie"),
        pytest.param(
            [("x-csrf-token", "{token}"), ("cookie", "__Host-vtb-refresh=r; vtb_csrf={token}")],
            True,
            id="security-cookie-with-valid-pair",
        ),
        pytest.param([("cookie", "theme=dark"), ("cookie", "lang=en")], False, id="two-cookie-lines"),
    ],
)
def test_cookieless_exempt_route_skips_csrf_only_without_security_cookies(
    templates: list[tuple[str, str]], allowed: bool
) -> None:
    """A csrf_exempt_cookieless route skips CSRF for cookieless requests and enforces it once a security cookie appears."""
    middleware, spec = _cookieless_exempt_route()
    request = Request.from_parts(
        "POST",
        "/auth/refresh",
        b"{}",
        handler_id=_make_handler_id("POST", "/auth/refresh"),
        headers=_csrf_headers(middleware, templates),
    )
    if allowed:
        assert spec.invoker(request) == {"status": "ok"}
        return
    with pytest.raises(PermissionDeniedError) as exc_info:
        spec.invoker(request)
    assert exc_info.value.status_code == 403


def test_cookieless_exempt_opt_rejects_non_bool() -> None:
    """A non-bool csrf_exempt_cookieless route opt fails at registration and names the route."""
    app = Vertebra(plugins=[SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=_CSRF_SECRET)))])
    with pytest.raises(ImproperConfigurationError, match=r"POST /auth/refresh.*csrf_exempt_cookieless"):

        @app.post("/auth/refresh", auth=public(), opt={"csrf_required": True, "csrf_exempt_cookieless": "yes"})
        def refresh() -> dict[str, str]:
            return {"status": "ok"}


def test_csrf_config_safe_methods_includes_query_and_allows_override() -> None:
    """``CsrfConfig.safe_methods`` includes ``QUERY`` by default while preserving caller overrides."""
    default_cfg = CsrfConfig(secret=_CSRF_SECRET)
    assert "QUERY" in default_cfg.safe_methods
    assert {"GET", "HEAD", "OPTIONS", "TRACE", "QUERY"}.issubset(default_cfg.safe_methods)
    custom_cfg = CsrfConfig(secret=_CSRF_SECRET, safe_methods=frozenset({"GET"}))
    assert custom_cfg.safe_methods == frozenset({"GET"})


@pytest.mark.parametrize(
    ("method", "expected_status"),
    [
        pytest.param("QUERY", 200, id="query-admitted"),
        pytest.param("POST", 403, id="post-rejected"),
    ],
)
def test_security_plugin_csrf_treats_query_as_safe_and_enforces_post(method: str, expected_status: int) -> None:
    """``CsrfMiddleware`` admits tokenless ``QUERY`` JSON requests while still rejecting tokenless ``POST``."""
    plugin = SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=_CSRF_SECRET)))
    app = Vertebra(plugins=[plugin])

    @app.query("/search", auth=exclude())
    def search_query(request: Request) -> dict[str, str]:
        return {"method": request.method, "body": (request.body or b"").decode("utf-8")}

    @app.post("/search", auth=exclude())
    def search_post(request: Request) -> dict[str, str]:
        return {"method": request.method, "body": (request.body or b"").decode("utf-8")}

    spec = compile_handler_spec(app._handlers[_make_handler_id(method, "/search")])
    raw_request = Request.from_parts(
        method,
        "/search",
        b'{"q":"widget"}',
        handler_id=_make_handler_id(method, "/search"),
    )
    if expected_status == 200:
        assert spec.invoker(raw_request) == {"method": "QUERY", "body": '{"q":"widget"}'}
    else:
        with pytest.raises(PermissionDeniedError) as exc_info:
            spec.invoker(raw_request)
        assert exc_info.value.status_code == 403

    with SyncTestClient(app) as client:
        res = (
            client.query("/search", json={"q": "widget"})
            if method == "QUERY"
            else client.post("/search", json={"q": "widget"})
        )
        assert res.status_code == expected_status
        if expected_status == 200:
            assert res.json() == {"method": "QUERY", "body": '{"q":"widget"}'}
