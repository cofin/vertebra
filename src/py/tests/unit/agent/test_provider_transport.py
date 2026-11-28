"""Shared model transport and SSE stream framing tests."""

from collections.abc import AsyncIterator
from typing import Any

import pytest

from vertebra.agent.providers import _http
from vertebra.agent.providers._http import HttpProviderTransport, ProviderHTTPError, iter_sse


@pytest.mark.anyio
async def test_provider_transport_decodes_events_and_preserves_injected_client() -> None:
    """Join SSE data lines and leave an injected client under caller ownership."""
    httpx = pytest.importorskip("httpx")

    async def handle(request: Any) -> Any:
        assert request.method == "POST"
        assert request.headers["Content-Type"] == "application/json"
        assert request.content == b'{"model":"fixture"}'
        return httpx.Response(
            200,
            text=': keepalive\r\nevent: stream\r\ndata: {"value":\r\ndata: 42}\r\n\r\ndata: [DONE]\n\n'
            "data: incomplete terminal should be ignored",
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        transport = HttpProviderTransport(client)
        async with transport.post("https://model.test/chat", headers={}, payload={"model": "fixture"}) as response:
            assert [frame async for frame in iter_sse(response)] == [("stream", '{"value":\n42}'), (None, "[DONE]")]
        await transport.aclose()
        assert not client.is_closed


@pytest.mark.anyio
async def test_provider_transport_http_errors_are_redacted() -> None:
    """Expose retryable status without including raw response or URL data."""
    httpx = pytest.importorskip("httpx")

    async def handle(request: Any) -> Any:
        return httpx.Response(429, text="private provider response")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        transport = HttpProviderTransport(client)
        with pytest.raises(ProviderHTTPError) as error:
            async with transport.post("https://model.test/chat?key=secret", headers={}, payload={}):
                pytest.fail("HTTP errors must terminate the model stream")
        assert error.value.status_code == 429
        assert str(error.value) == "Model provider returned HTTP 429"


@pytest.mark.anyio
async def test_provider_transport_handles_split_line_endings_and_utf8() -> None:
    """Handle fragmented UTF-8 and distinguish CRLF from an empty event separator."""

    class Response:
        async def aiter_bytes(self) -> AsyncIterator[bytes]:
            for chunk in (b"\xef", b"\xbb\xbfdata: \xc3", b"\xa9\r", b"\ndata: x\r", b"\r\n"):
                yield chunk

    assert [frame async for frame in iter_sse(Response())] == [(None, "é\nx")]


@pytest.mark.anyio
async def test_provider_transport_stops_an_oversize_unterminated_line(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject an oversized line while it is still arriving."""
    monkeypatch.setattr(_http, "_MAX_FRAME_BYTES", 16)

    class Response:
        async def aiter_bytes(self) -> AsyncIterator[bytes]:
            yield b"data: 01234"
            yield b"567890"
            pytest.fail("The oversized line must be rejected without draining the response")

    with pytest.raises(ValueError, match="line exceeds the size limit"):
        _ = [frame async for frame in iter_sse(Response())]
