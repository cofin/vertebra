"""Unit tests for Session, ServerSideSessionConfig, ServerSideSessionMiddleware, and SessionPlugin."""

import asyncio
import contextvars
import threading
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, cast

import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlspec.adapters.aiosqlite import AiosqliteConfig

import vertebra
import vertebra.framework as framework_mod
from vertebra import NamedDependency, Vertebra, get, post
from vertebra._vertebra import Request, Response
from vertebra.di import TypeDependency
from vertebra.extensions.sqlalchemy.store import SQLAlchemyStore
from vertebra.extensions.sqlspec.store import SQLSpecStore
from vertebra.framework.middleware import MiddlewareProtocol
from vertebra.framework.security import AuthSession, KVSessionStore
from vertebra.framework.security.sessions import MemorySessionStore, _decode_auth_session
from vertebra.framework.sessions import ServerSideSessionConfig, ServerSideSessionMiddleware, Session, SessionPlugin
from vertebra.framework.stores import KeyValueStoreProtocol, MemoryStore, NamespacedStore, StoresPlugin
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import TaskGroup, run_async
from vertebra.utils.serializers import encode_json_bytes

_TEST_SECRET = "super-secret-session-signing-key-2026"


class _SpyStore:
    """Wrapper around MemoryStore recording get, set, and delete calls for assertions."""

    def __init__(self, inner: MemoryStore | None = None) -> None:
        self._inner: MemoryStore = inner if inner is not None else MemoryStore()
        self.get_calls: list[tuple[str, int | timedelta | None]] = []
        self.set_calls: list[tuple[str, bytes, int | timedelta | None]] = []
        self.delete_calls: list[str] = []

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Record the get call and delegate to the underlying MemoryStore."""
        self.get_calls.append((key, renew_for))
        return await self._inner.get(key, renew_for=renew_for)

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Record the set call and delegate to the underlying MemoryStore."""
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        self.set_calls.append((key, raw, expires_in))
        await self._inner.set(key, raw, expires_in=expires_in)

    async def delete(self, key: str) -> None:
        """Record the delete call and delegate to the underlying MemoryStore."""
        self.delete_calls.append(key)
        await self._inner.delete(key)

    async def delete_all(self) -> None:
        """Delegate delete_all to the underlying MemoryStore."""
        await self._inner.delete_all()

    async def exists(self, key: str) -> bool:
        """Delegate exists to the underlying MemoryStore."""
        return await self._inner.exists(key)

    async def expires_in(self, key: str) -> int | None:
        """Delegate expires_in to the underlying MemoryStore."""
        return await self._inner.expires_in(key)


def _build_session_app(
    store: KeyValueStoreProtocol,
    *,
    secure: bool = True,
    renew_on_access: bool = True,
    max_age: int = 3600,
    exclude_paths: tuple[str, ...] = (),
) -> Vertebra:
    """Build a Vertebra test application exercising login, read, rotate, clear, and cookie coexistence."""
    config = ServerSideSessionConfig(
        secret=_TEST_SECRET,
        store="sessions",
        secure=secure,
        renew_on_access=renew_on_access,
        max_age=max_age,
        exclude_paths=exclude_paths,
    )

    @get("/noop")
    async def noop(session: TypeDependency[Session]) -> dict[str, Any]:
        return {"empty": len(session) == 0, "sid": session.session_id}

    @post("/login")
    async def login(request: Request, session: TypeDependency[Session]) -> dict[str, Any]:
        assert request.state["session"] is session
        session["user"] = "alice"
        session["role"] = "member"
        return {"ok": True}

    @get("/me")
    async def me(
        session: NamedDependency[Session],
        typed_session: TypeDependency[Session],
        request: Request,
    ) -> dict[str, Any]:
        assert session is typed_session
        assert request.state["session"] is session
        return {"data": session.to_dict(), "sid": session.session_id}

    @post("/elevate")
    async def elevate(session: TypeDependency[Session]) -> dict[str, Any]:
        old_sid = session.session_id
        session["role"] = "admin"
        session.rotate_id()
        return {"old_sid": old_sid, "rotated": session.rotated}

    @post("/regenerate")
    async def regenerate(session: TypeDependency[Session]) -> dict[str, Any]:
        old_sid = session.session_id
        session.rotate_id()
        return {"old_sid": old_sid, "rotated": session.rotated}

    @post("/logout")
    async def logout(session: TypeDependency[Session]) -> dict[str, Any]:
        session.clear()
        return {"cleared": session.cleared}

    @post("/empty-by-del")
    async def empty_by_del(session: TypeDependency[Session]) -> dict[str, Any]:
        for key in list(session.keys()):
            del session[key]
        return {"remaining": len(session)}

    @post("/multi-cookie")
    async def multi_cookie(request: Request, session: TypeDependency[Session]) -> Response:
        session["user"] = "bob"
        return Response(
            status=200,
            body=b'{"ok":true}',
            headers=[
                ("content-type", "application/json"),
                ("set-cookie", "theme=dark; Path=/"),
                ("set-cookie", "locale=en-US; Path=/"),
            ],
            request_id=request.request_id,
        )

    @get("/healthz")
    async def healthz(request: Request) -> dict[str, Any]:
        return {"has_session_in_state": "session" in request.state}

    @get("/static/app.js")
    async def static_asset(request: Request) -> dict[str, Any]:
        return {"has_session_in_state": "session" in request.state}

    return Vertebra(
        route_handlers=[
            noop,
            login,
            me,
            elevate,
            regenerate,
            logout,
            empty_by_del,
            multi_cookie,
            healthz,
            static_asset,
        ],
        plugins=[
            StoresPlugin({"sessions": store}),
            SessionPlugin(config),
        ],
    )


def test_lazy_exports_identity() -> None:
    """Verify Session exports live on vertebra.framework.sessions and are not re-exported at root."""
    assert framework_mod.sessions.Session is Session
    assert framework_mod.sessions.ServerSideSessionConfig is ServerSideSessionConfig
    assert framework_mod.sessions.ServerSideSessionMiddleware is ServerSideSessionMiddleware
    assert framework_mod.sessions.SessionPlugin is SessionPlugin
    for removed in ("Session", "ServerSideSessionConfig", "ServerSideSessionMiddleware", "SessionPlugin"):
        assert not hasattr(vertebra, removed)
        assert not hasattr(framework_mod, removed)


def test_session_mutable_mapping_and_state_flags() -> None:
    """Verify Session implements MutableMapping and tracks modified, cleared, and rotated flags."""
    session = Session({"user": "ada"}, session_id="sid-1")
    assert session.session_id == "sid-1"
    assert (session.modified, session.cleared, session.rotated) == (False, False, False)
    assert len(session) == 1
    assert "user" in session
    assert list(session) == ["user"]
    assert session["user"] == "ada"
    assert session.get("missing", "fallback") == "fallback"
    assert session.pop("missing", None) is None
    assert (session.modified, session.cleared, session.rotated) == (False, False, False)

    copied = session.to_dict()
    copied["user"] = "mutated-copy"
    assert session["user"] == "ada"

    session["role"] = "editor"
    assert (session.modified, session.cleared, session.rotated) == (True, False, False)
    assert len(session) == 2

    del session["role"]
    assert "role" not in session
    assert (session.modified, session.cleared, session.rotated) == (True, False, False)

    session.clear()
    assert len(session) == 0
    assert (session.modified, session.cleared, session.rotated) == (True, True, True)

    session["fresh"] = True
    assert (session.modified, session.cleared, session.rotated) == (True, False, True)

    anonymous = Session({"tmp": 1})
    anonymous.clear()
    assert (anonymous.modified, anonymous.cleared, anonymous.rotated) == (True, True, False)

    session.rotate_id()
    assert (session.modified, session.cleared, session.rotated) == (True, False, True)

    assert "sid-1" not in repr(session)
    assert "'<redacted>'" in repr(session)
    assert not hasattr(Session, "regenerate")

    other = Session({"k": "v"})
    other.rotate_id()
    assert (other.modified, other.rotated) == (True, True)
    other.modified = False
    assert (other.modified, other.rotated) == (False, True)
    assert "v" not in repr(other)


def test_server_side_session_config_validation() -> None:
    """Verify required secret, default __Host- naming, RFC 6265bis rules, SameSite, and middleware factory."""
    with pytest.raises(TypeError):
        cast("Any", ServerSideSessionConfig)()

    bytes_cfg = ServerSideSessionConfig(secret=b"raw-secret-bytes-at-least-32-len")
    assert bytes_cfg.effective_cookie_name == "__Host-session"
    assert bytes_cfg.max_age == 14 * 24 * 3600
    assert bytes_cfg.renew_on_access is True
    assert bytes_cfg.secure is True
    assert bytes_cfg.httponly is True
    assert bytes_cfg.samesite == "lax"
    assert bytes_cfg.key_prefix == "session:"

    insecure_cfg = ServerSideSessionConfig(secret=_TEST_SECRET, secure=False)
    assert insecure_cfg.effective_cookie_name == "session"

    scoped_path_cfg = ServerSideSessionConfig(secret=_TEST_SECRET, secure=True, path="/admin")
    assert scoped_path_cfg.effective_cookie_name == "session"

    scoped_domain_cfg = ServerSideSessionConfig(secret=_TEST_SECRET, secure=True, domain="example.com")
    assert scoped_domain_cfg.effective_cookie_name == "session"

    secure_prefix_cfg = ServerSideSessionConfig(
        secret=_TEST_SECRET,
        cookie_name="__Secure-sid",
        secure=True,
        path="/app",
        domain="example.com",
    )
    assert secure_prefix_cfg.effective_cookie_name == "__Secure-sid"

    none_samesite_cfg = ServerSideSessionConfig(secret=_TEST_SECRET, samesite="none", secure=True)
    assert none_samesite_cfg.samesite == "none"

    list_excludes = ServerSideSessionConfig(
        secret=_TEST_SECRET,
        store=MemoryStore(),
        exclude_paths=cast("Any", ["/healthz", "/metrics/*"]),
    )
    assert list_excludes.exclude_paths == ("/healthz", "/metrics/*")
    mw = list_excludes.middleware()
    assert isinstance(mw, ServerSideSessionMiddleware)
    assert isinstance(mw, MiddlewareProtocol)
    assert not hasattr(mw, "_key")


def test_server_side_session_config_repr_redacts_secrets() -> None:
    """ServerSideSessionConfig.__repr__ redacts secret and fallback_secrets values."""
    primary_secret = "primary-signing-secret-do-not-leak"
    fallback_one = "fallback-secret-alpha-do-not-leak"
    fallback_two = b"fallback-secret-beta-do-not-leak"
    cfg = ServerSideSessionConfig(
        secret=primary_secret,
        fallback_secrets=(fallback_one, fallback_two),
    )
    rendered = repr(cfg)
    assert "secret=<redacted>" in rendered
    assert "fallback_secrets=<2 redacted>" in rendered
    assert primary_secret not in rendered
    assert fallback_one not in rendered
    assert fallback_two.decode("ascii") not in rendered


@pytest.mark.parametrize(
    "bad_secret",
    [
        pytest.param("", id="empty-str"),
        pytest.param("   ", id="whitespace-str"),
        pytest.param(b"", id="empty-bytes"),
        pytest.param(b" \t\n ", id="whitespace-bytes"),
    ],
)
def test_server_side_session_config_rejects_invalid_secret(bad_secret: str | bytes) -> None:
    """ServerSideSessionConfig rejects empty or whitespace-only secrets."""
    with pytest.raises(ValueError, match="secret"):
        ServerSideSessionConfig(secret=bad_secret)


@pytest.mark.parametrize(
    "bad_max_age",
    [
        pytest.param(0, id="zero"),
        pytest.param(-10, id="negative"),
        pytest.param(False, id="bool-false"),
        pytest.param(True, id="bool-true"),
    ],
)
def test_server_side_session_config_rejects_invalid_max_age(bad_max_age: int) -> None:
    """ServerSideSessionConfig rejects non-positive or boolean max_age values."""
    with pytest.raises(ValueError, match="max_age"):
        ServerSideSessionConfig(secret=_TEST_SECRET, max_age=bad_max_age)


@pytest.mark.parametrize(
    ("kwargs", "error_match"),
    [
        pytest.param({"cookie_name": "__Host-sid", "secure": False}, "__Host-", id="host-insecure"),
        pytest.param({"cookie_name": "__Host-sid", "secure": True, "path": "/app"}, "__Host-", id="host-scoped-path"),
        pytest.param(
            {"cookie_name": "__Host-sid", "secure": True, "domain": "example.com"},
            "__Host-",
            id="host-domain",
        ),
        pytest.param({"cookie_name": "__Secure-sid", "secure": False}, "__Secure-", id="secure-insecure"),
        pytest.param({"samesite": "none", "secure": False}, "samesite", id="samesite-none-insecure"),
        pytest.param({"store": "   "}, "store", id="blank-store"),
        pytest.param({"cookie_name": "bad;name"}, "cookie_name", id="invalid-cookie-name"),
        pytest.param({"path": "/;bad"}, "path", id="invalid-path"),
        pytest.param({"domain": "bad.com; Path=/"}, "domain", id="invalid-domain"),
    ],
)
def test_server_side_session_config_rejects_invalid_options(kwargs: dict[str, Any], error_match: str) -> None:
    """ServerSideSessionConfig enforces RFC 6265bis cookie rules and field validation."""
    with pytest.raises(ValueError, match=error_match):
        ServerSideSessionConfig(secret=_TEST_SECRET, **kwargs)


def test_memory_store_end_to_end_sync_test_client() -> None:
    """Exercise full session lifecycle in SyncTestClient backed by MemoryStore."""
    spy = _SpyStore()
    app = _build_session_app(spy, secure=True, renew_on_access=True, max_age=3600)

    with SyncTestClient(app, base_url="https://testserver") as client:
        empty_resp = client.get("/noop")
        assert empty_resp.status_code == 200
        assert empty_resp.json() == {"empty": True, "sid": None}
        assert empty_resp.get_headers("set-cookie") == []
        assert spy.get_calls == []
        assert spy.set_calls == []

        login_resp = client.post("/login")
        assert login_resp.status_code == 200
        set_cookies = login_resp.get_headers("set-cookie")
        assert len(set_cookies) == 1
        cookie_header = set_cookies[0]
        assert cookie_header.startswith("__Host-session=")
        assert "Path=/" in cookie_header
        assert "Max-Age=3600" in cookie_header
        assert "Secure" in cookie_header
        assert "HttpOnly" in cookie_header
        assert "SameSite=Lax" in cookie_header
        assert "__Host-session" in client.cookies
        first_signed_cookie = client.cookies["__Host-session"]
        assert "." in first_signed_cookie
        assert len(spy.set_calls) == 1

        me_resp = client.get("/me")
        assert me_resp.status_code == 200
        me_payload = me_resp.json()
        assert me_payload["data"] == {"user": "alice", "role": "member"}
        first_sid = me_payload["sid"]
        assert isinstance(first_sid, str)
        assert first_signed_cookie.startswith(f"{first_sid}.")
        assert spy.get_calls[-1] == (f"session:{first_sid}", 3600)
        assert len(me_resp.get_headers("set-cookie")) == 1
        assert me_resp.get_headers("set-cookie")[0].startswith(f"__Host-session={first_signed_cookie};")

        elevate_resp = client.post("/elevate")
        assert elevate_resp.status_code == 200
        assert elevate_resp.json() == {"old_sid": first_sid, "rotated": True}
        assert f"session:{first_sid}" in spy.delete_calls
        second_signed_cookie = client.cookies["__Host-session"]
        assert second_signed_cookie != first_signed_cookie

        me_after_rotate = client.get("/me")
        assert me_after_rotate.status_code == 200
        assert me_after_rotate.json()["data"] == {"user": "alice", "role": "admin"}
        second_sid = me_after_rotate.json()["sid"]
        assert second_sid != first_sid

        replay_old = client.get("/me", cookies={"__Host-session": first_signed_cookie})
        assert replay_old.status_code == 200
        assert replay_old.json() == {"data": {}, "sid": None}

        regen_resp = client.post("/regenerate")
        assert regen_resp.status_code == 200
        assert regen_resp.json() == {"old_sid": second_sid, "rotated": True}
        assert f"session:{second_sid}" in spy.delete_calls
        third_sid = client.get("/me").json()["sid"]
        assert third_sid is not None
        assert third_sid not in {first_sid, second_sid}

        logout_resp = client.post("/logout")
        assert logout_resp.status_code == 200
        assert logout_resp.json() == {"cleared": True}
        assert f"session:{third_sid}" in spy.delete_calls
        logout_cookies = logout_resp.get_headers("set-cookie")
        assert len(logout_cookies) == 1
        assert logout_cookies[0].startswith("__Host-session=;")
        assert "Max-Age=0" in logout_cookies[0]
        assert "Expires=Thu, 01 Jan 1970 00:00:00 GMT" in logout_cookies[0]
        assert "__Host-session" not in client.cookies

        after_logout = client.get("/me")
        assert after_logout.status_code == 200
        assert after_logout.json() == {"data": {}, "sid": None}


def test_emptying_existing_session_deletes_store_key_and_expires_cookie() -> None:
    """Deleting all keys from an existing session deletes the store entry and expires the cookie."""
    spy = _SpyStore()
    app = _build_session_app(spy, secure=False, renew_on_access=False)

    with SyncTestClient(app) as client:
        client.post("/login")
        sid = client.get("/me").json()["sid"]
        assert isinstance(sid, str)
        assert spy.get_calls[-1] == (f"session:{sid}", None)

        no_renew = client.get("/me")
        assert no_renew.get_headers("set-cookie") == []

        empty_resp = client.post("/empty-by-del")
        assert empty_resp.status_code == 200
        assert empty_resp.json() == {"remaining": 0}
        assert f"session:{sid}" in spy.delete_calls
        expired_headers = empty_resp.get_headers("set-cookie")
        assert len(expired_headers) == 1
        assert expired_headers[0].startswith("session=;")
        assert "Max-Age=0" in expired_headers[0]
        assert "Expires=Thu, 01 Jan 1970 00:00:00 GMT" in expired_headers[0]
        assert "session" not in client.cookies


def test_clear_and_repopulate_rotates_session_id() -> None:
    """Clearing an active session and writing new keys rotates the session ID and deletes the prior store key."""
    spy = _SpyStore()
    config = ServerSideSessionConfig(secret=_TEST_SECRET, secure=False, renew_on_access=False)

    @post("/login")
    async def login(session: TypeDependency[Session]) -> dict[str, str]:
        session["user"] = "alice"
        return {"user": "alice"}

    @post("/switch")
    async def switch_user(session: TypeDependency[Session]) -> dict[str, Any]:
        old_sid = session.session_id
        session.clear()
        session["user"] = "bob"
        return {"old_sid": old_sid, "rotated": session.rotated}

    @get("/me")
    async def me(session: TypeDependency[Session]) -> dict[str, Any]:
        return {"data": session.to_dict(), "sid": session.session_id}

    app = Vertebra(
        route_handlers=[login, switch_user, me],
        plugins=[StoresPlugin({"sessions": spy}), SessionPlugin(config)],
    )

    with SyncTestClient(app) as client:
        client.post("/login")
        first_sid = client.get("/me").json()["sid"]
        assert isinstance(first_sid, str)

        switch_resp = client.post("/switch")
        assert switch_resp.status_code == 200
        assert switch_resp.json() == {"old_sid": first_sid, "rotated": True}
        assert f"session:{first_sid}" in spy.delete_calls

        after = client.get("/me").json()
        assert after["data"] == {"user": "bob"}
        assert isinstance(after["sid"], str)
        assert after["sid"] != first_sid


@pytest.mark.parametrize(
    "cookie_case",
    [
        pytest.param("tampered-sig", id="tampered-sig"),
        pytest.param("forged-sid", id="forged-sid"),
        pytest.param("unsigned", id="unsigned"),
        pytest.param("missing-sid", id="missing-sid"),
        pytest.param("missing-sig", id="missing-sig"),
        pytest.param("empty", id="empty"),
    ],
)
def test_tampered_and_malformed_cookies_ignored_without_store_lookup(cookie_case: str) -> None:
    """Tampered, unsigned, or malformed cookies are silently ignored and never passed to store.get."""
    spy = _SpyStore()
    app = _build_session_app(spy, secure=False)

    with SyncTestClient(app) as client:
        client.post("/login")
        valid_cookie = client.cookies["session"]
        valid_sid, _dot, valid_sig = valid_cookie.rpartition(".")
        tampered_sig = ("0" if valid_sig[0] != "0" else "1") + valid_sig[1:]
        cookie_values = {
            "tampered-sig": f"{valid_sid}.{tampered_sig}",
            "forged-sid": f"forged-sid.{valid_sig}",
            "unsigned": "unsigned-only-value",
            "missing-sid": ".missing-sid",
            "missing-sig": "missing-sig.",
            "empty": "",
        }
        spy.get_calls.clear()
        resp = client.get("/me", headers={"cookie": f"session={cookie_values[cookie_case]}"})
        assert resp.status_code == 200
        assert resp.json() == {"data": {}, "sid": None}
        assert resp.get_headers("set-cookie") == []
        assert spy.get_calls == []


def test_exclude_paths_skips_session_loading_and_writes() -> None:
    """Requests matching exact or wildcard exclude_paths skip store access and cookie headers."""
    spy = _SpyStore()
    app = _build_session_app(spy, secure=False, exclude_paths=("/healthz", "/static/*"))

    with SyncTestClient(app) as client:
        client.post("/login")
        spy.get_calls.clear()
        spy.set_calls.clear()

        health_resp = client.get("/healthz")
        assert health_resp.status_code == 200
        assert health_resp.json() == {"has_session_in_state": False}
        assert health_resp.get_headers("set-cookie") == []

        static_resp = client.get("/static/app.js")
        assert static_resp.status_code == 200
        assert static_resp.json() == {"has_session_in_state": False}
        assert static_resp.get_headers("set-cookie") == []

        assert spy.get_calls == []
        assert spy.set_calls == []


def test_multiple_set_cookie_headers_preserved() -> None:
    """Appending the session cookie preserves every Set-Cookie header emitted by the route handler."""
    store = MemoryStore()
    app = _build_session_app(store, secure=False)

    with SyncTestClient(app) as client:
        resp = client.post("/multi-cookie")
        assert resp.status_code == 200
        set_cookies = resp.get_headers("set-cookie")
        assert len(set_cookies) == 3
        assert set_cookies[0] == "theme=dark; Path=/"
        assert set_cookies[1] == "locale=en-US; Path=/"
        assert set_cookies[2].startswith("session=")
        assert client.cookies["theme"] == "dark"
        assert client.cookies["locale"] == "en-US"
        assert "session" in client.cookies

        me_resp = client.get("/me")
        assert me_resp.json()["data"] == {"user": "bob"}


def test_di_injection_supports_typedependency_nameddependency_and_dependency_marker() -> None:
    """Handlers inject the same Session via TypeDependency, NamedDependency, Dependency, and request.state."""
    store = MemoryStore()
    config = ServerSideSessionConfig(secret=_TEST_SECRET, store=store, secure=False)

    @post("/set")
    async def set_value(session: TypeDependency[Session]) -> dict[str, Any]:
        session["via"] = "typed-di"
        return {"modified": session.modified}

    @get("/read-all")
    async def read_all(
        typed: TypeDependency[Session],
        session: NamedDependency[Session],
        explicit: Annotated[Session, vertebra.Dependency(key="session")],
        request: Request,
    ) -> dict[str, Any]:
        assert typed is session
        assert typed is explicit
        assert request.state["session"] is typed
        return {"via": typed.get("via")}

    app = Vertebra(
        route_handlers=[set_value, read_all],
        plugins=[SessionPlugin(config)],
    )

    with SyncTestClient(app) as client:
        set_resp = client.post("/set")
        assert set_resp.status_code == 200
        assert set_resp.json() == {"modified": True}

        read_resp = client.get("/read-all")
        assert read_resp.status_code == 200
        assert read_resp.json() == {"via": "typed-di"}


def test_cookie_attributes_domain_path_samesite_and_httponly() -> None:
    """Set-Cookie formatting reflects domain, path, secure, httponly, and SameSite settings."""
    store = MemoryStore()
    config = ServerSideSessionConfig(
        secret=_TEST_SECRET,
        store=store,
        cookie_name="__Secure-sid",
        max_age=600,
        path="/portal",
        domain="app.example.com",
        secure=True,
        httponly=False,
        samesite="strict",
    )

    @post("/portal/start")
    async def start(session: TypeDependency[Session]) -> dict[str, bool]:
        session["started"] = True
        return {"ok": True}

    @post("/portal/stop")
    async def stop(session: TypeDependency[Session]) -> dict[str, bool]:
        session.clear()
        return {"ok": True}

    app = Vertebra(route_handlers=[start, stop], plugins=[SessionPlugin(config)])

    with SyncTestClient(app, base_url="https://app.example.com") as client:
        start_resp = client.post("/portal/start")
        assert start_resp.status_code == 200
        set_header = start_resp.get_headers("set-cookie")[0]
        assert set_header.startswith("__Secure-sid=")
        assert "Path=/portal" in set_header
        assert "Max-Age=600" in set_header
        assert "Domain=app.example.com" in set_header
        assert "Secure" in set_header
        assert "HttpOnly" not in set_header
        assert "SameSite=Strict" in set_header

        stop_resp = client.post("/portal/stop")
        assert stop_resp.status_code == 200
        expired_header = stop_resp.get_headers("set-cookie")[0]
        assert expired_header.startswith("__Secure-sid=;")
        assert "Path=/portal" in expired_header
        assert "Domain=app.example.com" in expired_header
        assert "Max-Age=0" in expired_header
        assert "Expires=Thu, 01 Jan 1970 00:00:00 GMT" in expired_header
        assert "Secure" in expired_header
        assert "HttpOnly" not in expired_header
        assert "SameSite=Strict" in expired_header


def test_plugin_registration_ordering_and_missing_store_errors() -> None:
    """SessionPlugin works whether registered before or after StoresPlugin and fails loudly if alias missing."""
    config = ServerSideSessionConfig(secret=_TEST_SECRET, store="sessions", secure=False)

    @post("/set")
    async def set_val(session: TypeDependency[Session]) -> dict[str, str]:
        session["k"] = "v"
        return {"status": "ok"}

    @get("/get")
    async def get_val(session: TypeDependency[Session]) -> dict[str, Any]:
        return {"k": session.get("k")}

    app_before = Vertebra(
        route_handlers=[set_val, get_val],
        plugins=[SessionPlugin(config), StoresPlugin({"sessions": MemoryStore()})],
    )
    app_after = Vertebra(
        route_handlers=[set_val, get_val],
        plugins=[StoresPlugin({"sessions": MemoryStore()}), SessionPlugin(config)],
    )
    app_direct_stores = Vertebra(
        route_handlers=[set_val, get_val],
        stores={"sessions": MemoryStore()},
        plugins=[SessionPlugin(config)],
    )

    for app in (app_before, app_after, app_direct_stores):
        with SyncTestClient(app) as client:
            assert client.post("/set").status_code == 200
            assert client.get("/get").json() == {"k": "v"}

    with pytest.raises(ImproperConfigurationError, match="sessions"):
        Vertebra(route_handlers=[get_val], plugins=[SessionPlugin(config)])

    with pytest.raises(ImproperConfigurationError, match="KeyValueStoreProtocol"):
        Vertebra(
            route_handlers=[get_val],
            stores={"sessions": object()},
            plugins=[SessionPlugin(config)],
        )

    unbound_mw = ServerSideSessionConfig(secret=_TEST_SECRET, store="sessions").middleware()
    with pytest.raises(ImproperConfigurationError, match="store_resolver"):
        asyncio.run(unbound_mw(Request.from_parts("GET", "/"), _dummy_next))


async def _dummy_next(request: Request) -> Response:
    """Minimal NextHandler stub for testing middleware misconfiguration."""
    return Response(status=200, body=b"", request_id=request.request_id)


async def _run_async_session_roundtrip(store: KeyValueStoreProtocol) -> None:
    """Exercise full async session lifecycle in AsyncTestClient against any KeyValueStoreProtocol."""
    app = _build_session_app(store, secure=True, renew_on_access=True, max_age=1800)

    async with AsyncTestClient(app, base_url="https://testserver") as client:
        initial = await client.get("/noop")
        assert initial.status_code == 200
        assert initial.json() == {"empty": True, "sid": None}
        assert initial.get_headers("set-cookie") == []

        login_resp = await client.post("/login")
        assert login_resp.status_code == 200
        assert "__Host-session" in client.cookies
        first_cookie = client.cookies["__Host-session"]

        me_resp = await client.get("/me")
        assert me_resp.status_code == 200
        first_sid = me_resp.json()["sid"]
        assert me_resp.json()["data"] == {"user": "alice", "role": "member"}
        assert isinstance(first_sid, str)
        assert await store.exists(f"session:{first_sid}") is True

        elevate_resp = await client.post("/elevate")
        assert elevate_resp.status_code == 200
        assert await store.exists(f"session:{first_sid}") is False
        assert client.cookies["__Host-session"] != first_cookie

        me_after = await client.get("/me")
        assert me_after.status_code == 200
        second_sid = me_after.json()["sid"]
        assert me_after.json()["data"] == {"user": "alice", "role": "admin"}
        assert isinstance(second_sid, str)
        assert second_sid != first_sid
        assert await store.exists(f"session:{second_sid}") is True

        logout_resp = await client.post("/logout")
        assert logout_resp.status_code == 200
        assert await store.exists(f"session:{second_sid}") is False
        assert "__Host-session" not in client.cookies

        after_logout = await client.get("/me")
        assert after_logout.status_code == 200
        assert after_logout.json() == {"data": {}, "sid": None}


async def test_async_test_client_with_memory_store() -> None:
    """Verify full async session lifecycle in AsyncTestClient backed by MemoryStore."""
    await _run_async_session_roundtrip(MemoryStore())


async def test_async_test_client_with_sqlspec_sqlite_store() -> None:
    """Verify full async session lifecycle in AsyncTestClient backed by SQLSpecStore (async SQLite)."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        async with SQLSpecStore(sqlspec_config, table_name="test_sessions") as store:
            await store.create_table()
            await _run_async_session_roundtrip(store)
    finally:
        await sqlspec_config.close_pool()


async def test_async_test_client_with_sqlalchemy_sqlite_store() -> None:
    """Verify full async session lifecycle in AsyncTestClient backed by SQLAlchemyStore (async SQLite)."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with SQLAlchemyStore(engine, table_name="sa_sessions", create_table_if_not_exists=True) as store:
            await _run_async_session_roundtrip(store)
    finally:
        await engine.dispose()


class _YieldingNonAtomicKVStore:
    """MemoryStore wrapper injecting async yield points without atomic set_if_absent."""

    def __init__(self, inner: MemoryStore | None = None) -> None:
        self._inner: MemoryStore = inner if inner is not None else MemoryStore()

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Yield before delegating get to expose read-modify-write races."""
        await asyncio.sleep(0)
        return await self._inner.get(key, renew_for=renew_for)

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Yield before delegating set to widen concurrent write windows."""
        await asyncio.sleep(0)
        await self._inner.set(key, value, expires_in=expires_in)

    async def delete(self, key: str) -> None:
        """Yield before delegating delete."""
        await asyncio.sleep(0)
        await self._inner.delete(key)

    async def delete_all(self) -> None:
        """Delegate delete_all to the underlying MemoryStore."""
        await self._inner.delete_all()

    async def exists(self, key: str) -> bool:
        """Yield before delegating exists."""
        await asyncio.sleep(0)
        return await self._inner.exists(key)

    async def expires_in(self, key: str) -> int | None:
        """Delegate expires_in to the underlying MemoryStore."""
        return await self._inner.expires_in(key)


class _YieldingAtomicKVStore(_YieldingNonAtomicKVStore):
    """AtomicKeyValueStoreProtocol double injecting async yields around atomic set_if_absent."""

    async def set_if_absent(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> bool:
        """Yield around an atomic MemoryStore.set_if_absent call."""
        await asyncio.sleep(0)
        claimed = await self._inner.set_if_absent(key, value, expires_in=expires_in)
        await asyncio.sleep(0)
        return claimed


class _AlwaysBusyLeaseKVStore(_YieldingAtomicKVStore):
    """AtomicKeyValueStoreProtocol double whose lease key never becomes claimable."""

    async def set_if_absent(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> bool:
        """Always return False for lease claims to exercise retry exhaustion."""
        _ = (key, value, expires_in)
        await asyncio.sleep(0)
        return False


def _make_auth_session(
    session_id: str,
    account_id: str,
    now: datetime,
    *,
    ttl: timedelta = timedelta(hours=1),
    epoch: int = 1,
) -> AuthSession:
    """Build a deterministic AuthSession fixture for concurrency tests."""
    return AuthSession(
        session_id=session_id,
        account_id=account_id,
        security_epoch=epoch,
        created_at=now,
        authenticated_at=now,
        last_seen_at=now,
        expires_at=now + ttl,
    )


@pytest.mark.parametrize(
    "mode",
    [
        "single_store_non_atomic",
        "single_store_atomic",
        "multi_worker_atomic",
        "namespaced_atomic",
    ],
)
async def test_kv_session_store_concurrent_creates_preserve_account_index(mode: str) -> None:
    """Concurrent creates for one account preserve every sibling session and revoke cleanly."""
    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)

    def clock() -> datetime:
        return now

    session_count = 10
    account_id = "acct-concurrent"

    if mode == "single_store_non_atomic":
        backend: KeyValueStoreProtocol = _YieldingNonAtomicKVStore()
        stores = [KVSessionStore(backend, clock=clock) for _ in range(session_count)]
        shared_store = stores[0]
        stores = [shared_store] * session_count
    elif mode == "single_store_atomic":
        backend = _YieldingAtomicKVStore()
        shared_store = KVSessionStore(backend, clock=clock)
        stores = [shared_store] * session_count
    elif mode == "multi_worker_atomic":
        backend = _YieldingAtomicKVStore()
        stores = [KVSessionStore(backend, clock=clock) for _ in range(session_count)]
    else:
        raw_backend = _YieldingAtomicKVStore()
        backend = NamespacedStore(raw_backend, "tenant-a")
        stores = [KVSessionStore(backend, clock=clock) for _ in range(session_count)]

    async def _create_one(idx: int) -> None:
        await stores[idx].create(_make_auth_session(f"sid-{idx}", account_id, now))

    async with TaskGroup() as tg:
        for idx in range(session_count):
            tg.start_soon(_create_one, idx)

    listed = await stores[0].list_for_account(account_id)
    assert {item.session_id for item in listed} == {f"sid-{idx}" for idx in range(session_count)}
    assert await backend.exists(stores[0]._account_lease_key(account_id)) is False

    revoked = await stores[0].revoke_all_for_account(account_id)
    assert revoked == session_count
    assert await stores[0].list_for_account(account_id) == ()
    for idx in range(session_count):
        assert await stores[0].get(f"sid-{idx}") is None
    for store_instance in stores:
        assert store_instance._locks.active_entries() == {}


@pytest.mark.parametrize("multi_worker", [False, True])
async def test_kv_session_store_concurrent_create_rebind_and_revoke_no_lost_updates(multi_worker: bool) -> None:
    """Concurrent create, rebind, revoke, and list_for_account preserve exact index membership."""
    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)

    def clock() -> datetime:
        return now

    account_id = "acct-mixed-race"
    backend = _YieldingAtomicKVStore()

    def _worker() -> KVSessionStore:
        return KVSessionStore(backend, clock=clock)

    seed_store = _worker()
    for idx in range(4):
        await seed_store.create(_make_auth_session(f"rebind-src-{idx}", account_id, now))
        await seed_store.create(_make_auth_session(f"revoke-src-{idx}", account_id, now))

    workers = [_worker() if multi_worker else seed_store for _ in range(14)]

    async def _do_create(idx: int) -> None:
        await workers[idx].create(_make_auth_session(f"created-{idx}", account_id, now))

    async def _do_rebind(idx: int) -> None:
        rebound = await workers[4 + idx].rebind(
            f"rebind-src-{idx}",
            _make_auth_session(f"rebound-{idx}", account_id, now, epoch=2),
        )
        assert rebound is not None

    async def _do_revoke(idx: int) -> None:
        assert await workers[8 + idx].revoke(f"revoke-src-{idx}") is True

    async def _do_list(idx: int) -> None:
        await workers[12 + idx].list_for_account(account_id)

    async with TaskGroup() as tg:
        for idx in range(4):
            tg.start_soon(_do_create, idx)
            tg.start_soon(_do_rebind, idx)
            tg.start_soon(_do_revoke, idx)
        for idx in range(2):
            tg.start_soon(_do_list, idx)

    expected_active = {f"created-{idx}" for idx in range(4)} | {f"rebound-{idx}" for idx in range(4)}
    remaining = await seed_store.list_for_account(account_id)
    assert {item.session_id for item in remaining} == expected_active

    for idx in range(4):
        assert await seed_store.get(f"rebind-src-{idx}") is None
        assert await seed_store.get(f"revoke-src-{idx}") is None

    assert await seed_store.revoke_all_for_account(account_id) == 8
    assert await seed_store.list_for_account(account_id) == ()


async def test_kv_session_store_rebind_and_revoke_all_never_orphans_session() -> None:
    """Concurrent rebind and revoke_all_for_account never leave an orphaned active session."""
    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)

    def clock() -> datetime:
        return now

    backend = _YieldingAtomicKVStore()

    for round_idx in range(6):
        worker_rebind = KVSessionStore(backend, clock=clock)
        worker_revoke = KVSessionStore(backend, clock=clock)
        account_id = f"acct-orphan-{round_idx}"
        prior = _make_auth_session(f"prior-{round_idx}", account_id, now)
        replacement = _make_auth_session(f"replacement-{round_idx}", account_id, now, epoch=2)
        await worker_rebind.create(prior)

        async with TaskGroup() as tg:
            tg.start_soon(worker_rebind.rebind, prior.session_id, replacement)
            tg.start_soon(worker_revoke.revoke_all_for_account, account_id)

        assert await worker_rebind.list_for_account(account_id) == ()
        assert await worker_rebind.get(prior.session_id) is None
        assert await worker_rebind.get(replacement.session_id) is None

    acct_a = "acct-cross-a"
    acct_b = "acct-cross-b"
    cross_1 = KVSessionStore(backend, clock=clock)
    cross_2 = KVSessionStore(backend, clock=clock)
    await cross_1.create(_make_auth_session("sid-ab", acct_a, now))
    await cross_2.create(_make_auth_session("sid-ba", acct_b, now))

    async with TaskGroup() as tg:
        tg.start_soon(cross_1.rebind, "sid-ab", _make_auth_session("sid-ab-2", acct_b, now, epoch=2))
        tg.start_soon(cross_2.rebind, "sid-ba", _make_auth_session("sid-ba-2", acct_a, now, epoch=2))

    assert [s.session_id for s in await cross_1.list_for_account(acct_a)] == ["sid-ba-2"]
    assert [s.session_id for s in await cross_2.list_for_account(acct_b)] == ["sid-ab-2"]


async def test_kv_session_store_lease_ttl_recovery_exhaustion_and_non_atomic_namespaced() -> None:
    """Dead lease keys expire by TTL, exhausted retries raise RuntimeError, and non-atomic NamespacedStore works."""
    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)

    def clock() -> datetime:
        return now

    recovery_backend = MemoryStore()
    recovery_store = KVSessionStore(
        recovery_backend,
        clock=clock,
        lease_ttl_seconds=1,
        lease_max_attempts=50,
        lease_backoff_base=0.05,
        lease_backoff_max=0.1,
    )
    dead_account = "acct-dead-lease"
    await recovery_backend.set(recovery_store._account_lease_key(dead_account), b"dead-holder", expires_in=1)
    recovered_session = _make_auth_session("sid-recovered", dead_account, now)
    await recovery_store.create(recovered_session)
    assert [s.session_id for s in await recovery_store.list_for_account(dead_account)] == ["sid-recovered"]

    busy_backend = _AlwaysBusyLeaseKVStore()
    existing_session = _make_auth_session("sid-existing", "acct-busy", now)
    seed_store = KVSessionStore(_YieldingAtomicKVStore(busy_backend._inner), clock=clock)
    await seed_store.create(existing_session)

    contended_store = KVSessionStore(
        busy_backend,
        clock=clock,
        lease_max_attempts=3,
        lease_backoff_base=0.001,
        lease_backoff_max=0.005,
    )
    with pytest.raises(RuntimeError, match="lease"):
        await contended_store.create(_make_auth_session("sid-contended", "acct-busy", now))
    assert [s.session_id for s in await seed_store.list_for_account("acct-busy")] == ["sid-existing"]

    non_atomic_ns = NamespacedStore(_YieldingNonAtomicKVStore(), "ns-non-atomic")
    ns_store = KVSessionStore(non_atomic_ns, clock=clock)
    await ns_store.create(_make_auth_session("sid-ns", "acct-ns", now))
    assert [s.session_id for s in await ns_store.list_for_account("acct-ns")] == ["sid-ns"]


@pytest.mark.parametrize(
    ("kwargs", "error_match"),
    [
        ({"lease_ttl_seconds": 0}, "lease_ttl_seconds"),
        ({"lease_ttl_seconds": True}, "lease_ttl_seconds"),
        ({"lease_max_attempts": 0}, "lease_max_attempts"),
        ({"lease_backoff_base": -0.1}, "lease_backoff_base"),
        ({"lease_backoff_base": True}, "lease_backoff_base"),
        ({"lease_backoff_base": 0.1, "lease_backoff_max": 0.05}, "lease_backoff_max"),
    ],
)
def test_kv_session_store_rejects_invalid_lease_config(kwargs: dict[str, Any], error_match: str) -> None:
    """KVSessionStore validates lease TTL, retry attempts, and backoff bounds."""
    with pytest.raises(ImproperConfigurationError, match=error_match):
        KVSessionStore(MemoryStore(), **kwargs)


async def test_kv_session_store_read_only_listing_cas_release_and_cross_loop_locks() -> None:
    """Verify read-only list_for_account skips write leases, lease release uses atomic CAS when available, and locks are loop-scoped."""
    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)

    def clock() -> datetime:
        return now

    busy_backend = _AlwaysBusyLeaseKVStore()
    seed_store = KVSessionStore(_YieldingAtomicKVStore(busy_backend._inner), clock=clock)
    seeded = _make_auth_session("sid-ro-list", "acct-ro-list", now)
    await seed_store.create(seeded)

    ro_store = KVSessionStore(busy_backend, clock=clock, lease_max_attempts=1)
    assert [s.session_id for s in await ro_store.list_for_account("acct-ro-list")] == ["sid-ro-list"]

    class _CasLeaseStore:
        def __init__(self) -> None:
            self._inner = MemoryStore()
            self.cas_deletes: list[tuple[str, bytes]] = []

        async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
            return await self._inner.get(key, renew_for=renew_for)

        async def set(
            self,
            key: str,
            value: str | bytes,
            expires_in: int | timedelta | None = None,
        ) -> None:
            await self._inner.set(key, value, expires_in=expires_in)

        async def set_if_absent(
            self,
            key: str,
            value: str | bytes,
            expires_in: int | timedelta | None = None,
        ) -> bool:
            return await self._inner.set_if_absent(key, value, expires_in=expires_in)

        async def delete(self, key: str) -> None:
            await self._inner.delete(key)

        async def delete_all(self) -> None:
            await self._inner.delete_all()

        async def exists(self, key: str) -> bool:
            return await self._inner.exists(key)

        async def expires_in(self, key: str) -> int | None:
            return await self._inner.expires_in(key)

        async def delete_if_equal(self, key: str, expected: bytes) -> bool:
            self.cas_deletes.append((key, expected))
            if await self._inner.get(key) == expected:
                await self._inner.delete(key)
                return True
            return False

    cas_backend = _CasLeaseStore()
    cas_store = KVSessionStore(cas_backend, clock=clock)
    await cas_store.create(_make_auth_session("sid-cas", "acct-cas", now))
    assert len(cas_backend.cas_deletes) == 1
    assert cas_backend.cas_deletes[0][0] == cas_store._account_lease_key("acct-cas")

    shared_loop_store = KVSessionStore(MemoryStore(), clock=clock)

    def _run_on_fresh_loop(idx: int) -> None:
        async def _op() -> None:
            await shared_loop_store.create(_make_auth_session(f"sid-loop-{idx}", "acct-cross-loop", now))

        contextvars.Context().run(run_async, _op())

    t1 = threading.Thread(target=_run_on_fresh_loop, args=(1,))
    t2 = threading.Thread(target=_run_on_fresh_loop, args=(2,))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    listed = await shared_loop_store.list_for_account("acct-cross-loop")
    assert {item.session_id for item in listed} == {"sid-loop-1", "sid-loop-2"}


async def test_memory_session_store_bounded_heap_pruning_and_purge_expired() -> None:
    """MemorySessionStore prunes via heap heads without scanning 5,000 live sessions and reports exact purge counts."""
    now = [datetime(2026, 12, 17, 0, 0, tzinfo=UTC)]
    store = MemorySessionStore(clock=lambda: now[0])
    for idx in range(5000):
        await store.create(_make_auth_session(f"live-sid-{idx}", "acct-live", now[0], ttl=timedelta(hours=2)))
    for idx in range(6):
        await store.create(_make_auth_session(f"exp-sid-{idx}", "acct-exp", now[0], ttl=timedelta(seconds=30)))

    now[0] = now[0] + timedelta(seconds=45)
    assert await store.purge_expired() == 6
    assert len(store._sessions) == 5000
    assert await store.list_for_account("acct-exp") == ()


async def test_kv_session_store_touch_respects_concurrent_revoke_and_strict_base64() -> None:
    """KVSessionStore.touch does not resurrect revoked sessions and _decode_auth_session validates base64."""
    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    backend = MemoryStore()
    store = KVSessionStore(backend, clock=lambda: now)
    session = _make_auth_session("sid-race", "acct-race", now)
    await store.create(session)

    entered_lock = asyncio.Event()
    allow_touch = asyncio.Event()

    class _RaceStore(MemoryStore):
        def __init__(self, inner: MemoryStore) -> None:
            self._inner = inner
            self._triggered = False

        async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
            value = await self._inner.get(key, renew_for=renew_for)
            if key == store._session_key("sid-race") and not self._triggered:
                self._triggered = True
                entered_lock.set()
                await allow_touch.wait()
            return value

        async def set(
            self,
            key: str,
            value: str | bytes,
            expires_in: int | timedelta | None = None,
        ) -> None:
            await self._inner.set(key, value, expires_in=expires_in)

        async def set_if_absent(
            self,
            key: str,
            value: str | bytes,
            expires_in: int | timedelta | None = None,
        ) -> bool:
            return await self._inner.set_if_absent(key, value, expires_in=expires_in)

        async def delete(self, key: str) -> None:
            await self._inner.delete(key)

        async def delete_all(self) -> None:
            await self._inner.delete_all()

        async def exists(self, key: str) -> bool:
            return await self._inner.exists(key)

        async def expires_in(self, key: str) -> int | None:
            return await self._inner.expires_in(key)

    race_store = KVSessionStore(_RaceStore(backend), clock=lambda: now)
    touch_task = asyncio.create_task(race_store.touch("sid-race", now=now + timedelta(seconds=10)))
    await entered_lock.wait()
    assert await store.revoke("sid-race") is True
    allow_touch.set()
    assert await touch_task is None
    assert await store.get("sid-race") is None

    invalid_payload = encode_json_bytes(
        {
            "session_id": "sid-bad",
            "account_id": "acct-bad",
            "security_epoch": 1,
            "created_at": now.isoformat(),
            "authenticated_at": now.isoformat(),
            "last_seen_at": now.isoformat(),
            "expires_at": (now + timedelta(hours=1)).isoformat(),
            "binding_digest": "not!valid@base64",
        }
    )
    assert _decode_auth_session(invalid_payload) is None
