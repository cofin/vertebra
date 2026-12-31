"""Unit tests for CsrfMiddleware token signing, header/cookie verification, and path exclusions."""

import hmac
import math
from datetime import UTC, datetime
from typing import Any

import pytest

from tests._support.http import CSRF_SECRET, status_route
from vertebra._vertebra import Request
from vertebra.framework import get, post
from vertebra.framework.app import Vertebra
from vertebra.framework.security import (
    AuthSession,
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
from vertebra.framework.sessions import ServerSideSessionConfig, SessionPlugin
from vertebra.framework.stores import MemoryStore, StoresPlugin
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.routing.paths import make_handler_id
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json

_CSRF_EXCLUDES = ("/webhook", "/hooks/*")


def _csrf_route(path: str = "/submit") -> tuple[CsrfMiddleware, Any]:
    """Return the CSRF middleware of a SecurityPlugin app and the compiled spec of its POST route at path."""
    plugin = SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=CSRF_SECRET, exclude_paths=_CSRF_EXCLUDES)))
    spec = status_route(Vertebra(plugins=[plugin]), "POST", path)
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
        "foreign": CsrfMiddleware(CsrfConfig(secret="another-csrf-secret-key-32-bytes!")).generate_token(),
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
    csrf = CsrfMiddleware(CsrfConfig(secret=CSRF_SECRET))
    assert csrf.verify_request("POST", {"x-csrf-token": header_token}, {"vtb_csrf": cookie_token}) is False


def test_csrf_middleware_case_insensitive_header_and_binding() -> None:
    """CsrfMiddleware matches headers case-insensitively and enforces optional session/principal binding."""
    csrf = CsrfMiddleware(CsrfConfig(secret="super-secret-csrf-key-at-least-32-bytes"))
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
            csrf=CsrfConfig(secret=CSRF_SECRET, secure=False, allow_insecure=True),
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
    spec_csrf = compile_handler_spec(app._handlers[make_handler_id("POST", "/auth-excluded")])
    with pytest.raises(PermissionDeniedError):
        spec_csrf.invoker(
            Request.from_parts(
                "POST",
                "/auth-excluded",
                b"{}",
                handler_id=make_handler_id("POST", "/auth-excluded"),
            )
        )

    token = plugin.csrf_middleware.generate_token()
    ok_req = Request.from_parts(
        "POST",
        "/auth-excluded",
        b"{}",
        handler_id=make_handler_id("POST", "/auth-excluded"),
        headers=[("x-csrf-token", token), ("cookie", f"vtb_csrf={token}")],
    )
    assert spec_csrf.invoker(ok_req) == {"ok": True}

    spec_no_csrf = compile_handler_spec(app._handlers[make_handler_id("POST", "/auth-and-csrf-excluded")])
    assert spec_no_csrf.invoker(
        Request.from_parts(
            "POST",
            "/auth-and-csrf-excluded",
            b"{}",
            handler_id=make_handler_id("POST", "/auth-and-csrf-excluded"),
        )
    ) == {"ok": True}


def _cookieless_exempt_route() -> tuple[CsrfMiddleware, Any]:
    """Return the CSRF middleware and compiled spec of a public POST /auth/refresh route opting into cookieless exemption."""
    plugin = SecurityPlugin(
        SecurityConfig(
            csrf=CsrfConfig(secret=CSRF_SECRET),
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
    return plugin.csrf_middleware, compile_handler_spec(app._handlers[make_handler_id("POST", "/auth/refresh")])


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
        handler_id=make_handler_id("POST", "/auth/refresh"),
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
    app = Vertebra(plugins=[SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=CSRF_SECRET)))])
    with pytest.raises(ImproperConfigurationError, match=r"POST /auth/refresh.*csrf_exempt_cookieless"):

        @app.post("/auth/refresh", auth=public(), opt={"csrf_required": True, "csrf_exempt_cookieless": "yes"})
        def refresh() -> dict[str, str]:
            return {"status": "ok"}


def test_csrf_config_safe_methods_includes_query_and_allows_override() -> None:
    """``CsrfConfig.safe_methods`` includes ``QUERY`` by default while preserving caller overrides."""
    default_cfg = CsrfConfig(secret=CSRF_SECRET)
    assert "QUERY" in default_cfg.safe_methods
    assert {"GET", "HEAD", "OPTIONS", "TRACE", "QUERY"}.issubset(default_cfg.safe_methods)
    custom_cfg = CsrfConfig(secret=CSRF_SECRET, safe_methods=frozenset({"GET"}))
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
    plugin = SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=CSRF_SECRET)))
    app = Vertebra(plugins=[plugin])

    @app.query("/search", auth=exclude())
    def search_query(request: Request) -> dict[str, str]:
        return {"method": request.method, "body": (request.body or b"").decode("utf-8")}

    @app.post("/search", auth=exclude())
    def search_post(request: Request) -> dict[str, str]:
        return {"method": request.method, "body": (request.body or b"").decode("utf-8")}

    spec = compile_handler_spec(app._handlers[make_handler_id(method, "/search")])
    raw_request = Request.from_parts(
        method,
        "/search",
        b'{"q":"widget"}',
        handler_id=make_handler_id(method, "/search"),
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


@pytest.mark.parametrize(
    ("bad_ttl", "exc_type"),
    [
        pytest.param(0, ValueError, id="zero"),
        pytest.param(-5.0, ValueError, id="negative"),
        pytest.param(True, ValueError, id="bool-true"),
        pytest.param(False, ValueError, id="bool-false"),
        pytest.param(math.nan, ValueError, id="nan"),
        pytest.param(math.inf, ValueError, id="inf"),
        pytest.param("60", ValueError, id="string"),
    ],
)
def test_csrf_config_rejects_invalid_ttl_seconds(bad_ttl: Any, exc_type: type[Exception]) -> None:
    """``CsrfConfig`` rejects non-positive, boolean, non-finite, and non-numeric ``ttl_seconds``."""
    with pytest.raises(exc_type):
        CsrfConfig(secret=CSRF_SECRET, ttl_seconds=bad_ttl)


@pytest.mark.parametrize(
    "bad_bind_session",
    [
        pytest.param(1, id="int"),
        pytest.param("true", id="str"),
        pytest.param(None, id="none"),
    ],
)
def test_csrf_config_rejects_non_bool_bind_session(bad_bind_session: Any) -> None:
    """``CsrfConfig`` requires a strict boolean for ``bind_session``."""
    with pytest.raises(ImproperConfigurationError, match=r"CsrfConfig\.bind_session"):
        CsrfConfig(secret=CSRF_SECRET, bind_session=bad_bind_session)


def test_csrf_config_repr_and_cookie_header_include_ttl_and_bind_session() -> None:
    """``CsrfConfig.__repr__`` includes ``ttl_seconds``/``bind_session`` and ``build_cookie_header`` emits ``Max-Age``."""
    default_cfg = CsrfConfig(secret=CSRF_SECRET)
    assert default_cfg.ttl_seconds == 3600.0
    default_mw = CsrfMiddleware(default_cfg)
    assert "Max-Age=3600" in default_mw.build_cookie_header(default_mw.generate_token())
    assert "ttl_seconds=3600.0" in repr(default_cfg)

    unbounded_cfg = CsrfConfig(secret=CSRF_SECRET, ttl_seconds=None)
    unbounded_mw = CsrfMiddleware(unbounded_cfg)
    unbounded_hdr = unbounded_mw.build_cookie_header(unbounded_mw.generate_token())
    assert "Max-Age=" not in unbounded_hdr
    assert "ttl_seconds=None" in repr(unbounded_cfg)
    assert "bind_session=False" in repr(unbounded_cfg)

    ttl_cfg = CsrfConfig(secret=CSRF_SECRET, ttl_seconds=60.0, bind_session=True)
    ttl_mw = CsrfMiddleware(ttl_cfg)
    ttl_hdr = ttl_mw.build_cookie_header(ttl_mw.generate_token(binding="sess-1"))
    assert "Max-Age=60" in ttl_hdr
    assert "ttl_seconds=60.0" in repr(ttl_cfg)
    assert "bind_session=True" in repr(ttl_cfg)
    assert CSRF_SECRET not in repr(ttl_cfg)


@pytest.mark.parametrize(
    ("verify_at", "expected"),
    [
        pytest.param(1000.0, True, id="same-instant"),
        pytest.param(1030.5, True, id="within-ttl"),
        pytest.param(1060.0, True, id="at-exact-ttl-boundary"),
        pytest.param(1060.1, False, id="expired-just-past-ttl"),
        pytest.param(1120.0, False, id="expired-well-past-ttl"),
        pytest.param(999.0, True, id="within-future-clock-skew"),
        pytest.param(994.9, False, id="beyond-future-clock-skew"),
    ],
)
def test_csrf_middleware_ttl_enforcement(verify_at: float, expected: bool) -> None:
    """``CsrfMiddleware`` enforces ``ttl_seconds`` bounds against the configured clock."""
    now = 1000.0
    csrf = CsrfMiddleware(CsrfConfig(secret=CSRF_SECRET, ttl_seconds=60.0), clock=lambda: now)
    token = csrf.generate_token()
    now = verify_at
    assert csrf.verify_tokens(token, token) is expected


@pytest.mark.parametrize(
    ("verify_at", "expected"),
    [
        pytest.param(1000.9, True, id="brand-new-at-fractional-clock"),
        pytest.param(1001.3, True, id="within-subsecond-ttl"),
        pytest.param(1001.5, False, id="expired-after-0.6s"),
        pytest.param(1000.8, True, id="within-future-clock-skew"),
        pytest.param(995.0, False, id="beyond-future-clock-skew"),
    ],
)
def test_csrf_middleware_subsecond_ttl_and_max_age_at_fractional_clock(
    verify_at: float,
    expected: bool,
) -> None:
    """Subsecond ``ttl_seconds`` accepts newly issued tokens at fractional clocks and rounds ``Max-Age`` up to 1."""
    now = 1000.9
    csrf = CsrfMiddleware(CsrfConfig(secret=CSRF_SECRET, ttl_seconds=0.5), clock=lambda: now)
    token = csrf.generate_token()
    assert "Max-Age=1" in csrf.build_cookie_header(token)
    now = verify_at
    assert csrf.verify_tokens(token, token) is expected


def test_csrf_middleware_rejects_tampered_timestamp_and_legacy_tokens_when_ttl_enabled() -> None:
    """Altering the embedded timestamp invalidates the signature, and legacy two-part tokens require ``ttl_seconds=None``."""
    csrf_ttl = CsrfMiddleware(CsrfConfig(secret=CSRF_SECRET, ttl_seconds=60.0), clock=lambda: 1000.0)
    token = csrf_ttl.generate_token()
    nonce, _ts, sig = token.split(".")
    tampered = f"{nonce}.1001.{sig}"
    assert csrf_ttl.verify_tokens(tampered, tampered) is False

    legacy_sig = hmac.digest(CSRF_SECRET.encode("utf-8"), b"legacy-nonce", "sha256").hex()
    legacy_token = f"legacy-nonce.{legacy_sig}"
    assert csrf_ttl.verify_tokens(legacy_token, legacy_token) is False

    csrf_no_ttl = CsrfMiddleware(CsrfConfig(secret=CSRF_SECRET, ttl_seconds=None), clock=lambda: 1000.0)
    assert csrf_no_ttl.verify_tokens(legacy_token, legacy_token) is True


@pytest.mark.parametrize(
    ("issue_binding", "verify_binding", "expected"),
    [
        pytest.param("sess-a", "sess-a", True, id="matching-session"),
        pytest.param("sess-a", "sess-b", False, id="cross-session-replay"),
        pytest.param("sess-a", None, False, id="missing-session-at-verify"),
        pytest.param("sess-a", "", False, id="empty-session-at-verify"),
        pytest.param(None, "sess-a", False, id="unbound-token-with-session"),
        pytest.param(None, None, False, id="unbound-token-without-session"),
    ],
)
def test_csrf_middleware_bind_session_enforces_binding(
    issue_binding: str | None,
    verify_binding: str | None,
    expected: bool,
) -> None:
    """With ``bind_session=True``, tokens verify only when issued and verified for the same non-empty binding."""
    csrf = CsrfMiddleware(CsrfConfig(secret=CSRF_SECRET, bind_session=True), clock=lambda: 1000.0)
    token = csrf.generate_token(binding=issue_binding)
    assert csrf.verify_tokens(token, token, binding=verify_binding) is expected
    assert csrf.verify_request("POST", {"x-csrf-token": token}, {"vtb_csrf": token}, binding=verify_binding) is expected


@pytest.mark.parametrize(
    ("state_factory", "headers", "expected_binding"),
    [
        pytest.param(lambda: {"session_id": "sid-from-state"}, [], "sid-from-state", id="state-session-id"),
        pytest.param(
            lambda: {
                "auth_session": AuthSession(
                    session_id="sid-from-auth-session",
                    account_id="acct-1",
                    security_epoch=0,
                    created_at=datetime(2026, 1, 1, tzinfo=UTC),
                    authenticated_at=datetime(2026, 1, 1, tzinfo=UTC),
                    last_seen_at=datetime(2026, 1, 1, tzinfo=UTC),
                    expires_at=datetime(2026, 1, 2, tzinfo=UTC),
                )
            },
            [],
            "sid-from-auth-session",
            id="state-auth-session",
        ),
        pytest.param(
            lambda: {"session": {"session_id": "sid-from-mapping"}},
            [],
            "sid-from-mapping",
            id="state-session-mapping",
        ),
        pytest.param(dict, [("cookie", "vtb_session=sid-from-cookie")], "sid-from-cookie", id="session-cookie"),
        pytest.param(dict, [], None, id="no-session"),
    ],
)
def test_security_plugin_resolves_csrf_binding_sources(
    state_factory: Any,
    headers: list[tuple[str, str]],
    expected_binding: str | None,
) -> None:
    """``SecurityPlugin._resolve_csrf_binding`` extracts session IDs from request state or configured cookie."""
    plugin = SecurityPlugin(
        SecurityConfig(
            session_cookie="vtb_session",
            csrf=CsrfConfig(secret=CSRF_SECRET, ttl_seconds=60.0, bind_session=True),
        )
    )
    request = Request.from_parts("POST", "/submit", b"{}", headers=headers)
    request.state.update(state_factory())
    assert plugin._resolve_csrf_binding(request) == expected_binding


async def test_security_plugin_end_to_end_session_bound_ttl_csrf() -> None:
    """``SecurityPlugin`` issues session-bound TTL CSRF cookies and rejects cross-session or anonymous replays."""
    kv_store = MemoryStore()

    @post("/login", auth=public())
    async def login(request: Request) -> dict[str, str]:
        body: dict[str, str] = decode_json(request.body or b"{}")
        session = request.state["session"]
        session["user"] = body["user"]
        session.rotate_id()
        return {"user": body["user"]}

    @get("/csrf", auth=public(issue_csrf_cookie=True))
    async def issue_csrf() -> dict[str, bool]:
        return {"ok": True}

    @post("/transfer", auth=public(), opt={"csrf_required": True})
    async def transfer() -> dict[str, bool]:
        return {"transferred": True}

    app = Vertebra(
        route_handlers=[login, issue_csrf, transfer],
        plugins=[
            StoresPlugin({"sessions": kv_store}),
            SessionPlugin(
                ServerSideSessionConfig(
                    secret="session-secret-key-at-least-32-bytes",
                    store="sessions",
                    secure=False,
                )
            ),
            SecurityPlugin(
                SecurityConfig(
                    csrf=CsrfConfig(
                        secret="csrf-secret-key-at-least-32-bytes-ok",
                        secure=False,
                        allow_insecure=True,
                        ttl_seconds=60.0,
                        bind_session=True,
                    )
                )
            ),
        ],
    )

    async with AsyncTestClient(app) as client_a, AsyncTestClient(app) as client_b, AsyncTestClient(app) as anon_client:
        login_a = await client_a.post("/login", json={"user": "alice"})
        assert login_a.status_code == 200
        csrf_res_a = await client_a.get("/csrf")
        assert csrf_res_a.status_code == 200
        set_cookies_a = csrf_res_a.get_headers("set-cookie")
        assert any("Max-Age=60" in hdr for hdr in set_cookies_a)
        token_a = client_a.cookies["vtb_csrf"]

        ok_res = await client_a.post("/transfer", headers={"x-csrf-token": token_a})
        assert ok_res.status_code == 200
        assert ok_res.json() == {"transferred": True}

        login_b = await client_b.post("/login", json={"user": "bob"})
        assert login_b.status_code == 200
        client_b.cookies["vtb_csrf"] = token_a
        replay_b = await client_b.post("/transfer", headers={"x-csrf-token": token_a})
        assert replay_b.status_code == 403

        anon_client.cookies["vtb_csrf"] = token_a
        replay_anon = await anon_client.post("/transfer", headers={"x-csrf-token": token_a})
        assert replay_anon.status_code == 403

        csrf_res_anon = await anon_client.get("/csrf")
        assert csrf_res_anon.status_code == 200
        anon_token = anon_client.cookies["vtb_csrf"]
        anon_attempt = await anon_client.post("/transfer", headers={"x-csrf-token": anon_token})
        assert anon_attempt.status_code == 403

        client_a.cookies["vtb_csrf"] = anon_token
        fixation_attempt = await client_a.post("/transfer", headers={"x-csrf-token": anon_token})
        assert fixation_attempt.status_code == 403
