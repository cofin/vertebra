"""Tests for PyO3 `Request` (`client`, `scheme`, `host`) and `Response` header mutation extensions."""

from __future__ import annotations

import pytest

from vertebra._vertebra import Request, Response


def test_request_from_parts_defaults_for_client_scheme_and_host() -> None:
    """`Request.from_parts` defaults to `client=None`, `scheme='http'`, and `host=''`."""
    req = Request.from_parts("GET", "/items?page=1")

    assert req.client is None
    assert req.scheme == "http"
    assert req.host == ""


def test_request_from_parts_propagates_ipv4_and_ipv6_client_and_scopes() -> None:
    """`Request.from_parts(..., client=...)` encodes IPv4 and IPv6 peer addresses into `client` and ASGI/WSGI/RSGI scopes."""
    req_v4 = Request.from_parts(
        "POST",
        "/orders",
        b"{}",
        headers=[("Host", "api.example.com:8443")],
        tls=True,
        client=("203.0.113.5", 54321),
    )

    assert req_v4.client == ("203.0.113.5", 54321)
    assert req_v4.scheme == "https"
    assert req_v4.host == "api.example.com:8443"
    assert req_v4.asgi_scope()["client"] == ("203.0.113.5", 54321)
    assert req_v4.wsgi_environ()["REMOTE_ADDR"] == "203.0.113.5"
    assert req_v4.wsgi_environ()["REMOTE_PORT"] == "54321"

    req_v6 = Request.from_parts(
        "GET",
        "/v6",
        headers=[("host", "[::1]:8000")],
        client=("::1", 9000),
    )

    assert req_v6.client == ("::1", 9000)
    assert req_v6.scheme == "http"
    assert req_v6.host == "[::1]:8000"
    assert req_v6.asgi_scope()["client"] == ("::1", 9000)


def test_request_from_parts_rejects_invalid_client_ip() -> None:
    """Passing a malformed IP string in `client` raises `ValueError`."""
    with pytest.raises(ValueError, match="invalid client IP"):
        Request.from_parts("GET", "/", client=("not-an-ip", 80))


def test_response_append_header_allows_duplicates_and_preserves_order() -> None:
    """`Response.append_header` appends multiple values for duplicate header names such as `set-cookie`."""
    resp = Response(200, b"ok", headers=[("content-type", "text/plain")])

    resp.append_header("set-cookie", "a=1; Path=/")
    resp.append_header("set-cookie", "b=2; HttpOnly")
    resp.append_header(name="vary", value="Origin")

    assert resp.headers == [
        (b"content-type", b"text/plain"),
        (b"set-cookie", b"a=1; Path=/"),
        (b"set-cookie", b"b=2; HttpOnly"),
        (b"vary", b"Origin"),
    ]


@pytest.mark.parametrize(
    "bad_name",
    ["", "bad\r\nname", "bad:name", "bad name", "bad\0name"],
)
def test_response_append_header_rejects_invalid_names(bad_name: str) -> None:
    """`Response.append_header` rejects empty or syntactically invalid header names."""
    resp = Response(200, b"ok")
    with pytest.raises(ValueError, match="invalid header name"):
        resp.append_header(bad_name, "value")


@pytest.mark.parametrize(
    "bad_value",
    ["ok\r\nX-Injected: 1", "line1\nline2", "line1\rline2", "null\0byte"],
)
def test_response_append_header_rejects_crlf_and_nul_values(bad_value: str) -> None:
    """`Response.append_header` rejects control bytes such as CR, LF, and NUL in header values."""
    resp = Response(200, b"ok")
    with pytest.raises(ValueError, match="header value must not contain control bytes"):
        resp.append_header("x-test", bad_value)


def test_response_set_header_inserts_new_header() -> None:
    """`Response.set_header` appends a new header when no matching name exists."""
    resp = Response(200, b"ok", headers=[("content-type", "text/plain")])

    resp.set_header("x-frame-options", "DENY")
    resp.set_header(name="referrer-policy", value="no-referrer")

    assert resp.headers == [
        (b"content-type", b"text/plain"),
        (b"x-frame-options", b"DENY"),
        (b"referrer-policy", b"no-referrer"),
    ]


def test_response_set_header_replaces_case_insensitively_and_collapses_duplicates() -> None:
    """`Response.set_header` removes all ASCII case-insensitive matches before inserting."""
    resp = Response(
        200,
        b"ok",
        headers=[
            ("Content-Security-Policy", "default-src 'none'"),
            ("content-type", "text/html"),
            ("content-security-policy", "script-src 'self'"),
        ],
    )

    resp.set_header("Content-Security-Policy", "default-src 'self'; script-src 'nonce-abc'")

    assert resp.headers == [
        (b"content-type", b"text/html"),
        (b"Content-Security-Policy", b"default-src 'self'; script-src 'nonce-abc'"),
    ]


@pytest.mark.parametrize(
    "bad_name",
    ["", "bad\r\nname", "bad:name", "bad name", "bad\0name"],
)
def test_response_set_header_rejects_invalid_names(bad_name: str) -> None:
    """`Response.set_header` rejects empty or syntactically invalid header names without mutating."""
    resp = Response(200, b"ok", headers=[("x-existing", "1")])
    with pytest.raises(ValueError, match="invalid header name"):
        resp.set_header(bad_name, "value")
    assert resp.headers == [(b"x-existing", b"1")]


@pytest.mark.parametrize(
    "bad_value",
    ["ok\r\nX-Injected: 1", "line1\nline2", "line1\rline2", "null\0byte"],
)
def test_response_set_header_rejects_crlf_and_nul_values(bad_value: str) -> None:
    """`Response.set_header` rejects control bytes without removing existing headers."""
    resp = Response(200, b"ok", headers=[("Content-Security-Policy", "default-src 'self'")])
    with pytest.raises(ValueError, match="header value must not contain control bytes"):
        resp.set_header("content-security-policy", bad_value)
    assert resp.headers == [(b"Content-Security-Policy", b"default-src 'self'")]
