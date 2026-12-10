"""Tests for PyO3 `Request` (`client`, `scheme`, `host`), `Headers`, `RsgiScope`, and `Response` extensions."""

from __future__ import annotations

import gc
import weakref

import pytest

from vertebra._vertebra import Request, Response, RsgiScope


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


@pytest.mark.parametrize(
    ("lookup_key", "expected_value"),
    [
        ("host", "api.example.com"),
        ("HOST", "api.example.com"),
        ("content-type", "application/json"),
        ("Content-Type", "application/json"),
        ("x-forwarded-for", "203.0.113.1"),
        ("x-very-long-mixed-case-custom-header-name-over-32", "long-value"),
        ("X-VERY-LONG-MIXED-CASE-CUSTOM-HEADER-NAME-OVER-32", "long-value"),
        ("x-unicode-note", "café-🚀"),
    ],
)
def test_request_headers_lookup_hits_and_misses(lookup_key: str, expected_value: str) -> None:
    """`Request.headers` resolves case-insensitive hits and returns defaults on misses without raising."""
    req = Request.from_parts(
        "GET",
        "/headers",
        headers=[
            ("Host", "api.example.com"),
            ("Content-Type", "application/json"),
            ("X-Forwarded-For", "203.0.113.1"),
            ("x-forwarded-for", "203.0.113.2"),
            ("X-Very-Long-Mixed-Case-Custom-Header-Name-Over-32", "long-value"),
            ("X-Unicode-Note", "café-🚀"),
        ],
    )
    headers = req.headers

    assert lookup_key in headers
    assert headers[lookup_key] == expected_value
    assert headers.get(lookup_key) == expected_value
    assert headers.get(lookup_key, "fallback") == expected_value

    assert "x-missing" not in headers
    assert headers.get("x-missing") is None
    assert headers.get("x-missing", "fallback") == "fallback"
    with pytest.raises(KeyError, match="x-missing"):
        _ = headers["x-missing"]


def test_request_headers_materialization_and_snapshot_lifetime_after_gc() -> None:
    """A `Headers` proxy and its iterator keep snapshot bytes alive after the parent `Request` is collected."""
    raw_headers = [
        ("Host", "api.example.com"),
        ("X-Forwarded-For", "203.0.113.1"),
        ("x-forwarded-for", "203.0.113.2"),
        ("X-Very-Long-Mixed-Case-Custom-Header-Name-Over-32", "long-value"),
        ("X-Unicode-Note", "café-🚀"),
        ("X-Empty", ""),
    ]
    req = Request.from_parts("GET", "/headers", headers=raw_headers)
    req_ref = weakref.ref(req)
    headers = req.headers
    retained_iter = iter(headers)

    del req
    gc.collect()
    assert req_ref() is None

    expected_keys = [
        "host",
        "x-forwarded-for",
        "x-forwarded-for",
        "x-very-long-mixed-case-custom-header-name-over-32",
        "x-unicode-note",
        "x-empty",
    ]
    expected_values = [
        "api.example.com",
        "203.0.113.1",
        "203.0.113.2",
        "long-value",
        "café-🚀",
        "",
    ]

    assert len(headers) == len(raw_headers)
    assert headers.keys() == expected_keys
    assert headers.values() == expected_values
    assert headers.items() == list(zip(expected_keys, expected_values, strict=True))
    assert list(headers) == expected_keys
    assert list(retained_iter) == expected_keys
    assert headers.get_all("X-Forwarded-For") == ["203.0.113.1", "203.0.113.2"]
    assert headers.get_all("x-missing") == []
    assert headers.asgi_items() == [
        (b"host", b"api.example.com"),
        (b"x-forwarded-for", b"203.0.113.1"),
        (b"x-forwarded-for", b"203.0.113.2"),
        (b"x-very-long-mixed-case-custom-header-name-over-32", b"long-value"),
        (b"x-unicode-note", "café-🚀".encode()),
        (b"x-empty", b""),
    ]
    assert headers.as_dict() == {
        "host": "api.example.com",
        "x-forwarded-for": "203.0.113.2",
        "x-very-long-mixed-case-custom-header-name-over-32": "long-value",
        "x-unicode-note": "café-🚀",
        "x-empty": "",
    }


def test_rsgi_scope_headers_matches_request_and_survives_parent_drop() -> None:
    """`RsgiScope.headers` shares snapshot-backed semantics with `Request.headers` and survives scope drop."""
    raw_headers = [
        ("Host", "api.example.com"),
        ("Content-Type", "application/json"),
        ("X-Forwarded-For", "203.0.113.1"),
        ("x-forwarded-for", "203.0.113.2"),
        ("X-Very-Long-Mixed-Case-Custom-Header-Name-Over-32", "long-value"),
        ("X-Unicode-Note", "café-🚀"),
    ]
    req = Request.from_parts("GET", "/rsgi", headers=raw_headers)
    scope = RsgiScope(method="GET", path="/rsgi", headers=raw_headers)

    scope_headers = scope.headers
    scope_iter = iter(scope_headers)
    req_headers = req.headers

    del scope
    gc.collect()

    assert scope_headers.keys() == req_headers.keys()
    assert scope_headers.values() == req_headers.values()
    assert scope_headers.items() == req_headers.items()
    assert scope_headers.asgi_items() == req_headers.asgi_items()
    assert scope_headers.as_dict() == {
        "Host": "api.example.com",
        "Content-Type": "application/json",
        "X-Forwarded-For": "203.0.113.1",
        "x-forwarded-for": "203.0.113.2",
        "X-Very-Long-Mixed-Case-Custom-Header-Name-Over-32": "long-value",
        "X-Unicode-Note": "café-🚀",
    }
    assert scope_headers.get_all("x-forwarded-for") == req_headers.get_all("x-forwarded-for")
    assert list(scope_headers) == list(req_headers)
    assert list(scope_iter) == list(req_headers)
    assert scope_headers.get("x-missing") is None
    assert scope_headers.get("x-missing", "fallback") == "fallback"
    assert scope_headers["X-Unicode-Note"] == "café-🚀"
    with pytest.raises(KeyError, match="x-missing"):
        _ = scope_headers["x-missing"]
