"""Check compression negotiation and backend binding on the Python middleware path."""

import gzip
from typing import Any

import pytest

from vertebra._vertebra import Request, Response
from vertebra.framework.middleware import _builtin
from vertebra.framework.middleware._config import CompressionConfig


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
