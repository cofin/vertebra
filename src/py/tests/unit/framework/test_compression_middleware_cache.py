"""Check compression negotiation and backend binding on the Python middleware path."""

import gzip
from typing import Any

import pytest

from vertebra._vertebra import Request, Response
from vertebra.framework.middleware import builtin as _builtin
from vertebra.framework.middleware.config import CompressionConfig


@pytest.mark.anyio
@pytest.mark.parametrize(("backend", "encoding"), [("gzip", "gzip"), ("brotli", "br"), ("zstd", "zstd")])
async def test_compression_binds_codec_once(backend: Any, encoding: str, monkeypatch: pytest.MonkeyPatch) -> None:
    if backend == "gzip":
        decompress = gzip.decompress
    elif backend == "brotli":
        decompress = pytest.importorskip("brotli").decompress
    else:
        decompress = pytest.importorskip("zstandard").decompress
    middleware = _builtin.CompressionMiddleware(CompressionConfig(backend=backend, minimum_size=10))
    monkeypatch.setattr(_builtin, "_resolve_compression_backend", lambda *_: pytest.fail("codec lookup during request"))
    body = b"compress me" * 200

    async def respond(request: Request) -> Response:
        return Response(200, body, [("content-type", "text/plain")], request.request_id)

    for accepted in [encoding, encoding, "identity"]:
        req = Request.from_parts("GET", "/", b"", headers=[("accept-encoding", accepted)])
        response = await middleware(req, respond)
        if accepted == encoding:
            assert decompress(bytes(response.body)) == body
        else:
            assert bytes(response.body) == body
    body = b"tiny"
    assert (
        bytes(
            (
                await middleware(Request.from_parts("GET", "/", b"", headers=[("accept-encoding", encoding)]), respond)
            ).body
        )
        == body
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("backend", "expected_encoding", "accept_encoding", "should_compress"),
    [
        ("gzip", "gzip", "x-gzip", True),
        ("gzip", "gzip", "x-gzip;q=0.7", True),
        ("gzip", "gzip", "*", True),
        ("gzip", "gzip", "gzip;q=0, *", False),
        ("gzip", "gzip", "*;q=0", False),
        ("gzip", "gzip", "gzip;q=2.0", False),
        ("gzip", "gzip", "gzip;q=nan", False),
        ("zstd", "zstd", "*", True),
        ("zstd", "zstd", "zstd;q=0, *", False),
        ("zstd", "zstd", "*;q=0", False),
        ("zstd", "zstd", "zstd;q=2.0", False),
        ("zstd", "zstd", "zstd;q=nan", False),
        ("brotli", "br", "*", True),
        ("brotli", "br", "br;q=0, *", False),
        ("brotli", "br", "*;q=0", False),
        ("brotli", "br", "br;q=2.0", False),
        ("brotli", "br", "br;q=nan", False),
    ],
)
async def test_compression_middleware_rfc9110_negotiation(
    backend: Any,
    expected_encoding: str,
    accept_encoding: str,
    should_compress: bool,
) -> None:
    """Verify CompressionMiddleware enforces RFC 9110 negotiation and preserves Vary: Accept-Encoding."""
    if backend == "gzip":
        decompress = gzip.decompress
    elif backend == "brotli":
        decompress = pytest.importorskip("brotli").decompress
    else:
        decompress = pytest.importorskip("zstandard").decompress
    middleware = _builtin.CompressionMiddleware(CompressionConfig(backend=backend, minimum_size=10))
    body = b"compress me" * 200

    async def respond(request: Request) -> Response:
        return Response(200, body, [("content-type", "text/plain")], request.request_id)

    req = Request.from_parts("GET", "/", b"", headers=[("accept-encoding", accept_encoding)])
    response = await middleware(req, respond)
    decoded_headers = [(name.decode("latin-1").lower(), value.decode("latin-1")) for name, value in response.headers]
    vary_headers = [value for name, value in decoded_headers if name == "vary"]
    assert any("Accept-Encoding" in value for value in vary_headers)

    content_encodings = [value for name, value in decoded_headers if name == "content-encoding"]
    if should_compress:
        assert content_encodings == [expected_encoding]
        assert decompress(bytes(response.body)) == body
    else:
        assert content_encodings == []
        assert bytes(response.body) == body
