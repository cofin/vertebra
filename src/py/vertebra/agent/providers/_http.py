"""Optional async HTTP transport and SSE framing for model provider adapters."""

import re
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

_MAX_FRAME_BYTES = 16 * 1024 * 1024
_LINE_END = re.compile(rb"\r\n|[\r\n]")


class ProviderHTTPError(Exception):
    """Provider HTTP failure with an observable retry status and redacted message."""

    def __init__(self, status_code: int) -> None:
        self.status_code = status_code
        super().__init__(f"Model provider returned HTTP {status_code}")


class HttpProviderTransport:
    """Reuse an HTTPX client and keep injected clients under caller ownership."""

    def __init__(self, client: Any | None = None) -> None:
        self._client = client
        self._owns_client = client is None

    @asynccontextmanager
    async def post(self, url: str, *, headers: Mapping[str, str], payload: Mapping[str, Any]) -> AsyncIterator[Any]:
        """POST a JSON model request and close its response when the consumer leaves."""
        httpx = ensure_module("httpx", package="httpx", extra="httpx")
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=10.0))
        try:
            async with self._client.stream(
                "POST",
                url,
                headers={"Content-Type": "application/json", **headers},
                content=encode_json_bytes(payload),
            ) as response:
                if not 200 <= response.status_code < 300:
                    raise ProviderHTTPError(response.status_code)
                yield response
        except httpx.TimeoutException:
            raise TimeoutError("Model provider transport timed out") from None
        except httpx.TransportError:
            raise ConnectionError("Model provider connection failed") from None

    async def aclose(self) -> None:
        """Close and release an internally created client."""
        if self._client is not None and self._owns_client:
            client, self._client = self._client, None
            await client.aclose()


async def iter_provider_lines(response: Any) -> AsyncIterator[str]:
    """Decode UTF-8 lines with a limit that also applies to unterminated lines."""
    pending = bytearray()
    split_crlf = False
    first_line = True
    async for chunk in response.aiter_bytes():
        if not chunk:
            continue
        offset = int(split_crlf and chunk.startswith(b"\n"))
        for delimiter in _LINE_END.finditer(chunk, offset):
            end = delimiter.start()
            if len(pending) + end - offset > _MAX_FRAME_BYTES:
                raise ValueError("Model provider stream line exceeds the size limit")
            pending.extend(chunk[offset:end])
            yield pending.decode("utf-8-sig" if first_line else "utf-8", errors="replace")
            first_line = False
            pending.clear()
            offset = delimiter.end()
        split_crlf = chunk.endswith(b"\r")
        if len(pending) + len(chunk) - offset > _MAX_FRAME_BYTES:
            raise ValueError("Model provider stream line exceeds the size limit")
        pending.extend(chunk[offset:])
    if pending:
        yield pending.decode("utf-8-sig" if first_line else "utf-8", errors="replace")


async def iter_sse(response: Any) -> AsyncIterator[tuple[str | None, str]]:
    """Decode complete SSE events, keeping event names and multiline data."""
    event: str | None = None
    parts: list[str] = []
    size = 0
    async for line in iter_provider_lines(response):
        if not line:
            if parts:
                yield event, "\n".join(parts)
            event = None
            parts.clear()
            size = 0
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "event":
            event = value
        elif field == "data":
            size += len(value.encode()) + 1
            if size > _MAX_FRAME_BYTES:
                raise ValueError("Model provider SSE event exceeds the size limit")
            parts.append(value)
