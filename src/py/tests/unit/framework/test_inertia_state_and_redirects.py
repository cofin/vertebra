"""Tests for Inertia v3 transient state, session/sessionless PRG transport, and 303 redirect middleware."""

from __future__ import annotations

from typing import Any

import pytest

from vertebra._vertebra import Request, Response
from vertebra.framework import Vertebra
from vertebra.framework.inertia import (
    MAX_SESSION_FLASH_MESSAGES,
    InertiaBack,
    InertiaConfig,
    InertiaExternalRedirect,
    InertiaPlugin,
    InertiaRedirect,
    InertiaRedirectMiddleware,
    InertiaResponse,
    SyncInertiaMiddleware,
    clear_history,
    consume_inertia_state,
    error,
    flash,
    inertia,
    persist_transient_state_for_redirect,
    share,
)
from vertebra.framework.sessions import ServerSideSessionConfig, SessionPlugin
from vertebra.framework.stores import MemoryStore
from vertebra.testing import SyncTestClient


class _MockRequest:
    """Minimal request double exposing method, path, host, scheme, headers, and state."""

    def __init__(
        self,
        *,
        method: str = "POST",
        path: str = "/items",
        headers: dict[str, str] | None = None,
        state: dict[str, Any] | None = None,
        host: str = "testserver",
        scheme: str = "http",
    ) -> None:
        self.method = method
        self.path = path
        self.headers = headers or {}
        self.state: dict[str, Any] = state if state is not None else {}
        self.host = host
        self.scheme = scheme


def test_transient_state_helpers_return_false_without_mutable_state() -> None:
    """State helpers safely return False when given an object without a mutable state mapping."""
    bare = object()
    assert share(bare, "k", 1) is False
    assert flash(bare, "hi") is False
    assert error(bare, "email", "required") is False
    clear_history(bare)


def test_session_prg_persistence_materializes_sync_drops_async_dedupes_and_caps_flash(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Session persistence materializes sync callables, drops async callables, deduplicates errors, and caps at 20."""

    async def _async_shared() -> str:
        return "nope"

    session: dict[str, Any] = {}
    req = _MockRequest(state={"session": session})
    assert share(req, "sync_val", lambda: "resolved") is True
    assert share(req, "plain_val", 42) is True
    assert share(req, "async_val", _async_shared) is True
    assert error(req, "email", "invalid") is True
    clear_history(req)

    for idx in range(25):
        assert flash(req, f"msg-{idx}", "info") is True
    assert flash(req, "dup-err", "error") is True
    assert flash(req, "dup-err", "error") is True

    with caplog.at_level("WARNING", logger="vertebra.inertia.state"):
        result = persist_transient_state_for_redirect(req)

    assert result.persisted is True
    assert result.mode == "session"
    assert result.dropped_keys == ("async_val",)
    assert "async_val" in caplog.text
    assert session["_shared"] == {"sync_val": "resolved", "plain_val": 42}
    assert session["_errors"] == {"email": "invalid"}
    assert session["_inertia_clear_history"] is True
    assert len(session["_messages"]) == MAX_SESSION_FLASH_MESSAGES
    error_msgs = [m["message"] for m in session["_messages"] if m["category"] == "error"]
    assert error_msgs == ["dup-err"]

    second_result = persist_transient_state_for_redirect(req)
    assert second_result == result

    next_req = _MockRequest(method="GET", state={"session": session})
    consumed_shared, consumed_flash, consumed_errors, should_clear = consume_inertia_state(next_req)
    assert consumed_shared == {"sync_val": "resolved", "plain_val": 42}
    assert consumed_errors == {"email": "invalid"}
    assert should_clear is True
    assert consumed_flash["error"] == ["dup-err"]
    assert sum(len(v) for v in consumed_flash.values()) == MAX_SESSION_FLASH_MESSAGES
    assert "_shared" not in session
    assert "_messages" not in session
    assert "_errors" not in session
    assert "_inertia_clear_history" not in session


def test_sessionless_cookie_prg_signs_truncates_verifies_and_clears() -> None:
    """Sessionless PRG signs cookies <= 3500 bytes, rejects tampering, and emits Max-Age=0 clearing headers."""
    cfg = InertiaConfig(
        enabled=True,
        version="v1",
        sessionless=True,
        flash_cookie_name="vtb_flash",
        flash_secret="super-secret-signing-key",
    )
    req = _MockRequest()
    share(req, "notice", "saved")
    error(req, "title", "too short")
    clear_history(req)
    for idx in range(20):
        flash(req, f"entry-{idx}-" + ("x" * 240), "info")

    persisted = persist_transient_state_for_redirect(req, config=cfg)
    assert persisted.persisted is True
    assert persisted.mode == "cookie"
    assert persisted.truncated_flash_count > 0
    assert persisted.set_cookie_header is not None
    assert "vtb_flash=" in persisted.set_cookie_header
    assert "HttpOnly" in persisted.set_cookie_header
    assert "SameSite=Lax" in persisted.set_cookie_header
    assert "Path=/" in persisted.set_cookie_header
    assert "Secure" in persisted.set_cookie_header

    cookie_pair = persisted.set_cookie_header.split(";", 1)[0]
    cookie_val = cookie_pair.split("=", 1)[1]
    assert len(cookie_val.encode("utf-8")) <= 3500

    tampered_req = _MockRequest(
        method="GET",
        headers={"Cookie": f"vtb_flash={cookie_val[:-4]}AAAA"},
    )
    t_shared, t_flash, t_errors, t_clear = consume_inertia_state(tampered_req, config=cfg)
    assert (t_shared, t_flash, t_errors, t_clear) == ({}, {}, {}, False)
    assert "Max-Age=0" in tampered_req.state["_inertia_clear_flash_cookie"]

    good_req = _MockRequest(
        method="GET",
        headers={"Cookie": cookie_pair},
    )
    shared_out, flash_out, errors_out, clear_out = consume_inertia_state(good_req, config=cfg)
    assert shared_out == {"notice": "saved"}
    assert errors_out == {"title": "too short"}
    assert clear_out is True
    assert len(flash_out["info"]) > 0
    assert flash_out["info"][-1].startswith("entry-19-")
    assert "Max-Age=0" in good_req.state["_inertia_clear_flash_cookie"]
    assert "Secure" in good_req.state["_inertia_clear_flash_cookie"]


def test_sessionless_cookie_allow_insecure_omits_secure_attribute() -> None:
    """Setting allow_insecure_flash_cookie=True omits the Secure attribute for local HTTP testing."""
    cfg = InertiaConfig(
        enabled=True,
        sessionless=True,
        flash_secret=b"bytes-secret",
        allow_insecure_flash_cookie=True,
    )
    req = _MockRequest()
    flash(req, "hello", "success")
    persisted = persist_transient_state_for_redirect(req, config=cfg)
    assert persisted.set_cookie_header is not None
    assert "Secure" not in persisted.set_cookie_header
    assert "HttpOnly" in persisted.set_cookie_header


@pytest.mark.parametrize(
    ("raw_target", "expected_target"),
    [
        ("/dashboard", "/dashboard"),
        ("/items?page=2#row-3", "/items?page=2#row-3"),
        ("http://testserver/account", "http://testserver/account"),
        ("//evil.com/phish", "/"),
        ("/\\evil.com/phish", "/"),
        ("\\evil.com", "/"),
        ("https://evil.com/steal", "/"),
        ("javascript:alert(1)", "/"),
        ("/bad\r\nInjected: 1", "/"),
        ("relative-no-slash", "/"),
    ],
    ids=[
        "relative-path",
        "relative-query-fragment",
        "same-origin",
        "protocol-relative",
        "slash-backslash",
        "leading-backslash",
        "cross-origin",
        "javascript-scheme",
        "crlf-injection",
        "bare-relative",
    ],
)
def test_inertia_redirect_sanitizes_target_urls(raw_target: str, expected_target: str) -> None:
    """InertiaRedirect allows safe relative/same-origin URLs and falls back to '/' for unsafe targets."""
    req = _MockRequest(method="POST")
    redir = InertiaRedirect(req, raw_target)
    assert redir.location == expected_target
    assert redir.status == 303
    assert redir.headers["Location"] == expected_target


def test_inertia_redirect_status_codes_fragment_back_and_external() -> None:
    """Verify 307 GET, 303 non-GET, 409 X-Inertia-Redirect for fragments, InertiaBack, and InertiaExternalRedirect."""
    get_req = _MockRequest(method="GET")
    assert InertiaRedirect(get_req, "/home").status == 307

    post_req = _MockRequest(method="POST")
    assert InertiaRedirect(post_req, "/home").status == 303

    inertia_req = _MockRequest(method="POST", headers={"X-Inertia": "true"})
    frag_redir = InertiaRedirect(inertia_req, "/items", fragment="new-row")
    assert frag_redir.status == 409
    assert frag_redir.headers["X-Inertia-Redirect"] == "/items#new-row"
    assert "Location" not in frag_redir.headers

    inline_frag = InertiaRedirect(inertia_req, "/items#existing")
    assert inline_frag.status == 409
    assert inline_frag.headers["X-Inertia-Redirect"] == "/items#existing"

    back_safe = InertiaBack(
        _MockRequest(method="POST", headers={"Referer": "http://testserver/projects?tab=open"}),
        fallback="/dashboard",
    )
    assert back_safe.status == 303
    assert back_safe.location == "http://testserver/projects?tab=open"

    back_unsafe = InertiaBack(
        _MockRequest(method="POST", headers={"Referer": "https://evil.example/trap"}),
        fallback="/dashboard",
    )
    assert back_unsafe.location == "/dashboard"

    ext_inertia = InertiaExternalRedirect(inertia_req, "https://billing.example.com/checkout")
    assert ext_inertia.status == 409
    assert ext_inertia.headers["X-Inertia-Location"] == "https://billing.example.com/checkout"
    assert "Location" not in ext_inertia.headers

    ext_browser = InertiaExternalRedirect(get_req, "https://billing.example.com/checkout")
    assert ext_browser.status == 307
    assert ext_browser.headers["Location"] == "https://billing.example.com/checkout"

    ext_unsafe = InertiaExternalRedirect(inertia_req, "javascript:alert(1)")
    assert ext_unsafe.headers["X-Inertia-Location"] == "/"


@pytest.mark.parametrize("method", ["PUT", "PATCH", "DELETE"])
@pytest.mark.parametrize("orig_status", [301, 302, 307])
def test_inertia_redirect_middleware_rewrites_3xx_to_303_for_mutating_inertia_requests(
    method: str,
    orig_status: int,
) -> None:
    """InertiaRedirectMiddleware rewrites 301/302/307 to 303 for X-Inertia PUT/PATCH/DELETE requests."""
    app = Vertebra(plugins=[InertiaPlugin(InertiaConfig(version="v1"))])

    @app.route("/items/1", http_method=method)
    def mutate_item() -> Response:
        return Response(status=orig_status, headers={"Location": "/items"})

    with SyncTestClient(app) as client:
        inertia_resp = client.request(method, "/items/1", headers={"X-Inertia": "true"})
        assert inertia_resp.status_code == 303
        assert inertia_resp.headers["location"] == "/items"

        plain_resp = client.request(method, "/items/1")
        assert plain_resp.status_code == orig_status


def test_live_session_prg_roundtrip_with_error_bag_extra_session_props_and_csrf() -> None:
    """End-to-end SyncTestClient session PRG persists flash, shared props, error bag, extra session props, and history."""
    store = MemoryStore()
    session_cfg = ServerSideSessionConfig(secret="session-secret-key", store=store, secure=False)
    inertia_cfg = InertiaConfig(
        version="v1",
        shared_data={"app": "Vertebra", "override_me": "from-shared-data"},
        extra_session_page_props=("tenant_id",),
        encrypt_history=True,
    )
    app = Vertebra(
        plugins=[
            SessionPlugin(session_cfg),
            InertiaPlugin(inertia_cfg),
        ]
    )

    @app.post("/posts")
    def create_post(request: Request) -> InertiaRedirect:
        request.state["session"]["tenant_id"] = "acme"
        share(request, "override_me", "from-share")
        share(request, "banner", lambda: "published")
        flash(request, "Post saved", "success")
        error(request, "title", "Title is required")
        clear_history(request)
        return InertiaRedirect(request, "/posts")

    @app.get("/posts")
    def list_posts(request: Request) -> InertiaResponse:
        request.state["csrf_token"] = "csrf-tok-123"
        return inertia("Pages/Posts", {"override_me": "from-handler", "items": [1, 2]})

    with SyncTestClient(app) as client:
        post_resp = client.post("/posts", headers={"X-Inertia": "true"})
        assert post_resp.status_code == 303
        assert post_resp.headers["location"] == "/posts"

        get_resp = client.get(
            "/posts",
            headers={
                "X-Inertia": "true",
                "X-Inertia-Version": "v1",
                "X-Inertia-Error-Bag": "createPost",
            },
        )
        assert get_resp.status_code == 200
        page = get_resp.json()
        assert page["component"] == "Pages/Posts"
        assert page["props"]["app"] == "Vertebra"
        assert page["props"]["tenant_id"] == "acme"
        assert page["props"]["banner"] == "published"
        assert page["props"]["override_me"] == "from-handler"
        assert page["props"]["errors"] == {"createPost": {"title": "Title is required"}}
        assert page["props"]["csrf_token"] == "csrf-tok-123"
        assert page["flash"] == {"success": ["Post saved"]}
        assert page["encryptHistory"] is True
        assert page["clearHistory"] is True

        second_get = client.get(
            "/posts",
            headers={"X-Inertia": "true", "X-Inertia-Version": "v1"},
        )
        second_page = second_get.json()
        assert "flash" not in second_page
        assert "errors" not in second_page["props"]
        assert "clearHistory" not in second_page
        assert second_page["props"]["tenant_id"] == "acme"


def test_live_sessionless_cookie_prg_roundtrip_sets_consumes_and_clears_cookie() -> None:
    """End-to-end SyncTestClient sessionless PRG emits a signed cookie on redirect and clears it on target GET."""
    inertia_cfg = InertiaConfig(
        version="v2",
        sessionless=True,
        flash_cookie_name="vtb_prg",
        flash_secret="hmac-cookie-secret",
        allow_insecure_flash_cookie=True,
    )
    app = Vertebra(plugins=[InertiaPlugin(inertia_cfg)])

    @app.delete("/widgets/7")
    def delete_widget(request: Request) -> Response:
        flash(request, "Widget deleted", "warning")
        share(request, "deleted_id", 7)
        error(request, "widget", "already archived")
        return Response(status=302, headers={"Location": "/widgets"})

    @app.get("/widgets")
    def list_widgets() -> InertiaResponse:
        return inertia("Pages/Widgets", {"total": 0})

    with SyncTestClient(app) as client:
        del_resp = client.delete("/widgets/7", headers={"X-Inertia": "true"})
        assert del_resp.status_code == 303
        assert del_resp.headers["location"] == "/widgets"
        assert "vtb_prg" in client.cookies

        first_get = client.get("/widgets", headers={"X-Inertia": "true", "X-Inertia-Version": "v2"})
        assert first_get.status_code == 200
        page = first_get.json()
        assert page["flash"] == {"warning": ["Widget deleted"]}
        assert page["props"]["deleted_id"] == 7
        assert page["props"]["errors"] == {"widget": "already archived"}
        set_cookies = [v for k, v in first_get.raw_headers if k.lower() == "set-cookie"]
        assert any("vtb_prg=" in header and "Max-Age=0" in header for header in set_cookies)

        second_get = client.get("/widgets", headers={"X-Inertia": "true", "X-Inertia-Version": "v2"})
        second_page = second_get.json()
        assert "flash" not in second_page
        assert "deleted_id" not in second_page["props"]
        assert "errors" not in second_page["props"]


def test_sync_middleware_emits_clear_cookie_header_directly() -> None:
    """Direct SyncInertiaMiddleware.process emits the clearing Set-Cookie header when consuming a flash cookie."""
    cfg = InertiaConfig(
        version="v1",
        sessionless=True,
        flash_secret="direct-secret",
        allow_insecure_flash_cookie=True,
    )
    post_req = _MockRequest(method="POST")
    flash(post_req, "Direct flash", "info")
    persisted = persist_transient_state_for_redirect(post_req, config=cfg)
    assert persisted.set_cookie_header is not None
    cookie_pair = persisted.set_cookie_header.split(";", 1)[0]

    mw = SyncInertiaMiddleware(cfg)
    get_req = _MockRequest(
        method="GET",
        path="/direct",
        headers={"X-Inertia": "true", "X-Inertia-Version": "v1", "Cookie": cookie_pair},
    )
    http_resp = mw.process(get_req, inertia("Pages/Direct", {"ok": True}))
    assert "Max-Age=0" in http_resp.headers["Set-Cookie"]


def test_inertia_redirect_middleware_is_registered_on_plugin_init() -> None:
    """InertiaPlugin.on_app_init installs InertiaRedirectMiddleware without duplicating it."""
    plugin = InertiaPlugin(InertiaConfig(version="v1"))
    app = Vertebra(plugins=[plugin])
    redirect_mws = [mw for mw in app.middleware if isinstance(mw, InertiaRedirectMiddleware)]
    assert redirect_mws == [plugin.redirect_middleware]
