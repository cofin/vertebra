"""Tests for the HTTP version and raw headers of requests built with ``Request.from_parts``."""

import pytest

from vertebra._vertebra import Request


def test_from_parts_defaults_to_http_1_1() -> None:
    """A request built without ``http_version`` reports HTTP/1.1."""
    assert Request.from_parts("GET", "/").http_version == "1.1"


@pytest.mark.parametrize("version", ["1.0", "1.1", "2", "3"])
def test_from_parts_reports_given_http_version(version: str) -> None:
    """Each accepted version round-trips through ``http_version``."""
    assert Request.from_parts("GET", "/", http_version=version).http_version == version


@pytest.mark.parametrize("version", ["1.0", "1.1", "2", "3"])
def test_from_parts_http_version_reaches_asgi_scope(version: str) -> None:
    """The ASGI scope of a rebuilt request carries its HTTP version."""
    scope = Request.from_parts("GET", "/", http_version=version).asgi_scope()
    assert scope["http_version"] == version


@pytest.mark.parametrize("version", ["2.5", "HTTP/2", "", "1"])
def test_from_parts_rejects_unknown_http_version(version: str) -> None:
    """An unsupported version raises ``ValueError`` naming the value."""
    with pytest.raises(ValueError, match="http_version"):
        Request.from_parts("GET", "/", http_version=version)


def test_from_parts_rebuild_keeps_raw_header_bytes_and_order() -> None:
    """Rebuilding from ``asgi_items`` keeps non-UTF-8 values and duplicate names in order."""
    original = Request.from_parts(
        "GET",
        "/",
        headers=[(b"x-raw", b"caf\xe9"), (b"x-dup", b"one"), (b"x-dup", b"two")],
        http_version="2",
        tls=True,
        client=("203.0.113.7", 5150),
    )
    rebuilt = Request.from_parts(
        "GET",
        "/sub",
        headers=original.headers.asgi_items(),
        http_version=original.http_version,
        tls=original.scheme == "https",
        client=original.client,
    )
    assert rebuilt.headers.asgi_items() == [(b"x-raw", b"caf\xe9"), (b"x-dup", b"one"), (b"x-dup", b"two")]
    assert rebuilt.http_version == "2"
    assert rebuilt.scheme == "https"
    assert rebuilt.client == ("203.0.113.7", 5150)


@pytest.mark.parametrize("method", ["PROPFIND", "PURGE", "TRACE", "CONNECT"])
def test_from_parts_preserves_custom_http_methods(method: str) -> None:
    """Custom HTTP methods round-trip through Request.method and its ASGI scope."""
    req = Request.from_parts(method, "/dav/items")
    assert req.method == method
    assert req.asgi_scope()["method"] == method


def test_from_parts_normalizes_path_while_preserving_raw_path() -> None:
    """Request.path applies Litestar normalization while Request.raw_path keeps original wire bytes."""
    req = Request.from_parts("GET", "/users//42/")
    assert req.path == "/users/42"
    assert req.raw_path == b"/users//42/"
