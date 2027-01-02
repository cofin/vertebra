"""Unit tests for SnowflakeTokenProvider caching, callbacks, OAuth2 exchange, and redirect refusal."""

import base64
import io
import time
import urllib.error
import urllib.request
from http.client import HTTPMessage
from typing import Any

import pytest

from vertebra._vertebra import OperationalError
from vertebra.db.adapters.snowflake.auth import (
    _MAX_OAUTH_RESPONSE_BYTES,
    SnowflakeTokenProvider,
    _RefuseOAuthRedirectHandler,
    validate_bearer_token,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json


class _FakeHTTPResponse:
    """Minimal context-managed response double returned by patched urllib openers."""

    def __init__(self, body: bytes) -> None:
        self._body = body

    def read(self, amt: int | None = None) -> bytes:
        return self._body if amt is None else self._body[:amt]

    def __enter__(self) -> "_FakeHTTPResponse":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        _ = (exc_type, exc_val, exc_tb)


def test_snowflake_token_provider_static_pat_and_redaction() -> None:
    """Verify static PAT/bearer token resolution and redacted repr."""
    provider = SnowflakeTokenProvider(token="pat-secret-999", environ={})
    assert provider.is_static() is True
    assert provider.get_token() == "pat-secret-999"
    assert provider.get_token(force_refresh=True) == "pat-secret-999"
    assert "pat-secret-999" not in repr(provider)

    with pytest.raises(ImproperConfigurationError, match="CR, LF, or NUL"):
        validate_bearer_token("bad\ntoken")

    with pytest.raises(ImproperConfigurationError, match="empty"):
        validate_bearer_token("   ")


def test_snowflake_token_provider_callbacks_and_ttl_caching() -> None:
    """Verify 0-arg, 1-arg positional, keyword-only callbacks, TTL caching, and force_refresh."""
    zero_calls = 0

    def zero_arg() -> str:
        nonlocal zero_calls
        zero_calls += 1
        return f"fed-zero-{zero_calls}"

    p_zero = SnowflakeTokenProvider(token_callback=zero_arg, callback_ttl_s=600.0, expiry_margin_s=10.0, environ={})
    assert p_zero.is_static() is False
    assert p_zero.get_token() == "fed-zero-1"
    assert p_zero.get_token() == "fed-zero-1"
    assert zero_calls == 1
    assert p_zero.get_token(force_refresh=True) == "fed-zero-2"
    assert zero_calls == 2

    p_zero.clear_cache()
    assert p_zero.get_token() == "fed-zero-3"

    pos_flags: list[bool] = []

    def pos_cb(force: bool) -> str:
        pos_flags.append(force)
        return f"aws-wif-{len(pos_flags)}"

    p_pos = SnowflakeTokenProvider(token_callback=pos_cb, environ={})
    cb = p_pos.make_callback()
    assert cb(False) == "aws-wif-1"
    assert cb(True) == "aws-wif-2"
    assert pos_flags == [False, True]

    kw_flags: list[bool] = []

    def kw_cb(*, force_refresh: bool = False) -> str:
        kw_flags.append(force_refresh)
        return f"gcp-wif-{len(kw_flags)}"

    p_kw = SnowflakeTokenProvider(token_callback=kw_cb, environ={})
    assert p_kw.get_token() == "gcp-wif-1"
    assert p_kw.get_token(force_refresh=True) == "gcp-wif-2"
    assert kw_flags == [False, True]


def test_snowflake_token_provider_env_resolution() -> None:
    """Verify environment variable credential resolution without ambient leakage."""
    p_token = SnowflakeTokenProvider(environ={"SNOWFLAKE_TOKEN": "env-tok-1"})
    assert p_token.is_static() is True
    assert p_token.get_token() == "env-tok-1"

    p_pat = SnowflakeTokenProvider(environ={"SNOWFLAKE_PAT": "env-pat-2"})
    assert p_pat.get_token() == "env-pat-2"

    p_oauth_tok = SnowflakeTokenProvider(environ={"SNOWFLAKE_OAUTH_TOKEN": "env-oauth-3"})
    assert p_oauth_tok.get_token() == "env-oauth-3"

    with pytest.raises(ImproperConfigurationError, match="No Snowflake token credentials"):
        SnowflakeTokenProvider(environ={})


def test_snowflake_token_provider_oauth_exchange_caching_and_redirect_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify OAuth2 client-credentials caching, expiry refresh, redirect refusal, and secret redaction."""
    state: dict[str, Any] = {
        "calls": 0,
        "mode": "ok",
        "auth_headers": [],
        "content_types": [],
        "bodies": [],
        "handlers_seen": [],
    }
    clock = [1_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    def _fake_build_opener(*handlers: urllib.request.BaseHandler) -> Any:
        state["handlers_seen"].append(tuple(type(h) for h in handlers))

        class _FakeOpener:
            def open(self, req: urllib.request.Request, *, timeout: float) -> _FakeHTTPResponse:
                _ = timeout
                state["auth_headers"].append(req.get_header("Authorization"))
                state["content_types"].append(req.get_header("Content-type"))
                state["bodies"].append(req.data)
                state["calls"] += 1
                mode = state["mode"]
                if mode == "redirect":
                    redirect_handler = next(h for h in handlers if isinstance(h, _RefuseOAuthRedirectHandler))
                    redirect_handler.redirect_request(
                        req,
                        io.BytesIO(b""),
                        302,
                        "Found",
                        HTTPMessage(),
                        "https://evil.example/steal",
                    )
                if mode == "unauthorized":
                    raise urllib.error.HTTPError(
                        req.full_url,
                        401,
                        "Unauthorized",
                        HTTPMessage(),
                        io.BytesIO(b'{"error": "invalid_client"}'),
                    )
                if mode == "bad_json":
                    return _FakeHTTPResponse(b"not-json")
                if mode == "oversized":
                    return _FakeHTTPResponse(b"x" * (_MAX_OAUTH_RESPONSE_BYTES + 16))
                payload = encode_json({"access_token": f"oauth-access-{state['calls']}", "expires_in": 300}).encode(
                    "utf-8"
                )
                return _FakeHTTPResponse(payload)

        return _FakeOpener()

    monkeypatch.setattr(urllib.request, "build_opener", _fake_build_opener)

    provider = SnowflakeTokenProvider(
        oauth_token_url="https://idp.example.com/oauth/token",
        client_id="sf-client",
        client_secret="super-secret-oauth-pw",
        oauth_scope="session:role:ANALYST",
        expiry_margin_s=60.0,
        environ={},
    )
    assert provider.is_static() is False
    assert "super-secret-oauth-pw" not in repr(provider)

    assert provider.get_token() == "oauth-access-1"
    assert state["calls"] == 1
    assert _RefuseOAuthRedirectHandler in state["handlers_seen"][0]
    expected_basic = "Basic " + base64.b64encode(b"sf-client:super-secret-oauth-pw").decode("ascii")
    assert state["auth_headers"][0] == expected_basic
    assert state["content_types"][0] == "application/x-www-form-urlencoded"
    assert state["bodies"][0] == b"grant_type=client_credentials&scope=session%3Arole%3AANALYST"

    clock[0] += 100.0
    assert provider.get_token() == "oauth-access-1"
    assert state["calls"] == 1

    clock[0] += 150.0
    assert provider.get_token() == "oauth-access-2"
    assert state["calls"] == 2

    assert provider.get_token(force_refresh=True) == "oauth-access-3"
    assert state["calls"] == 3

    state["mode"] = "redirect"
    with pytest.raises(OperationalError, match="redirects are not permitted") as redir_exc:
        provider.get_token(force_refresh=True)
    assert "super-secret-oauth-pw" not in str(redir_exc.value)

    state["mode"] = "unauthorized"
    with pytest.raises(OperationalError, match="HTTP 401") as err_exc:
        provider.get_token(force_refresh=True)
    assert "super-secret-oauth-pw" not in str(err_exc.value)

    state["mode"] = "bad_json"
    with pytest.raises(OperationalError, match="Malformed JSON"):
        provider.get_token(force_refresh=True)

    state["mode"] = "oversized"
    with pytest.raises(OperationalError, match="exceeded"):
        provider.get_token(force_refresh=True)


def test_snowflake_token_provider_rejects_non_loopback_http_oauth() -> None:
    """Verify OAuth token exchange rejects cleartext HTTP for non-loopback hosts."""
    with pytest.raises(ImproperConfigurationError, match="HTTPS"):
        SnowflakeTokenProvider(
            oauth_token_url="http://idp.example.com/oauth/token",
            client_id="cid",
            client_secret="csec",
            environ={},
        )
