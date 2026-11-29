"""Loopback HTTP/1.1 server and in-process requesters for native HTTP client tests."""

import asyncio
import inspect
from collections.abc import Awaitable, Buffer, Callable, Mapping, Sequence
from types import TracebackType
from typing import Self

import msgspec

from vertebra._vertebra import HttpResponse

__all__ = ("StubRequester", "SyncStubRequester", "WireRequest", "WireResponse", "WireServer")

type Headers = Mapping[str, str] | Sequence[tuple[str, str]]


class WireRequest(msgspec.Struct, frozen=True, gc=False):
    """One request received by `WireServer`."""

    method: str
    target: str
    headers: tuple[tuple[str, str], ...]
    body: bytes

    def header(self, name: str) -> str | None:
        """Return the first header value named `name`, ignoring case."""
        lowered = name.lower()
        return next((value for key, value in self.headers if key.lower() == lowered), None)


class WireResponse(msgspec.Struct, frozen=True, gc=False):
    """Scripted response: chunked body, one chunk per item, optional pacing and hold-open."""

    status: int = 200
    headers: tuple[tuple[str, str], ...] = ()
    chunks: tuple[bytes, ...] = ()
    delay_s: float = 0.0
    hold_open: bool = False


type Handler = Callable[[WireRequest], WireResponse | Awaitable[WireResponse]]


class WireServer:
    """Async context manager serving `handler` on `127.0.0.1:0` with keep-alive."""

    def __init__(self, handler: Handler) -> None:
        self.handler = handler
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self.url = ""
        self.port = 0
        self.requests: list[WireRequest] = []
        self.connections = 0
        self.disconnects = 0
        self.disconnected = asyncio.Event()

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        if self._server is not None:
            self._server.close()
            for writer in list(self._writers):
                writer.close()
            await self._server.wait_closed()

    async def wait_disconnect(self, timeout_s: float = 2.0) -> None:
        """Wait until a client closes a connection."""
        await asyncio.wait_for(self.disconnected.wait(), timeout_s)

    async def _read_request(self, reader: asyncio.StreamReader) -> WireRequest | None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (asyncio.IncompleteReadError, ConnectionError):
            return None
        request_line, *header_lines = head[:-4].decode("latin-1").split("\r\n")
        method, target, _ = request_line.split(" ", 2)
        headers = tuple(
            (name.strip(), value.strip()) for name, _, value in (line.partition(":") for line in header_lines)
        )
        length = next((int(v) for k, v in headers if k.lower() == "content-length"), 0)
        body = await reader.readexactly(length) if length else b""
        return WireRequest(method=method, target=target, headers=headers, body=body)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        self._writers.add(writer)
        try:
            while (request := await self._read_request(reader)) is not None:
                self.requests.append(request)
                response = self.handler(request)
                if inspect.isawaitable(response):
                    response = await response
                if not await self._write(reader, writer, response):
                    return
        except (ConnectionError, asyncio.IncompleteReadError):
            return
        finally:
            self._writers.discard(writer)
            self.disconnects += 1
            self.disconnected.set()
            writer.close()

    async def _write(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, response: WireResponse) -> bool:
        head = [f"HTTP/1.1 {response.status} X"]
        head.extend(f"{name}: {value}" for name, value in response.headers)
        bodiless = response.status in (204, 304)
        if not bodiless:
            head.append("transfer-encoding: chunked")
        writer.write(("\r\n".join(head) + "\r\n\r\n").encode("latin-1"))
        await writer.drain()
        if bodiless and not response.hold_open:
            return True
        for chunk in response.chunks:
            if response.delay_s:
                await asyncio.sleep(response.delay_s)
            if chunk:
                writer.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                await writer.drain()
        if response.hold_open:
            await reader.read()
            return False
        writer.write(b"0\r\n\r\n")
        await writer.drain()
        return True


type RequestHandler = Callable[[str, str, list[tuple[str, str]], bytes], HttpResponse]
type AsyncRequestHandler = Callable[[str, str, list[tuple[str, str]], bytes], HttpResponse | Awaitable[HttpResponse]]


def _pairs(headers: Headers | None) -> list[tuple[str, str]]:
    if headers is None:
        return []
    if isinstance(headers, Mapping):
        return list(headers.items())
    return list(headers)


class StubRequester:
    """In-process `AsyncHttpRequester` that answers through `handler` and records calls.

    The handler may return an `HttpResponse` or an awaitable of one.
    """

    def __init__(self, handler: AsyncRequestHandler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, str, list[tuple[str, str]], bytes]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Headers | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse:
        """Record the call and return the handler's response."""
        call = (method, url, _pairs(headers), bytes(body) if body is not None else b"")
        self.calls.append(call)
        response = self._handler(*call)
        if inspect.isawaitable(response):
            return await response
        return response


class SyncStubRequester:
    """In-process `SyncHttpRequester` that answers through `handler` and records calls."""

    def __init__(self, handler: RequestHandler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, str, list[tuple[str, str]], bytes]] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Headers | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse:
        """Record the call and return the handler's response."""
        call = (method, url, _pairs(headers), bytes(body) if body is not None else b"")
        self.calls.append(call)
        return self._handler(*call)
