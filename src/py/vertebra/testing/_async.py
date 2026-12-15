"""Asynchronous in-process HTTP and WebSocket test client."""

import asyncio
import contextlib
from collections.abc import AsyncIterator, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self

from vertebra.testing._capture import _max_unread_frames
from vertebra.testing._common import (
    _BaseTestClient,
    _BodyContentInput,
    _CookiesInput,
    _FilesInput,
    _FormDataInput,
    _HeadersInput,
    _QueryParamsInput,
)
from vertebra.testing._response import TestResponse
from vertebra.testing._websocket import AsyncWebSocketTestSession

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra

__all__ = ("AsyncTestClient", "create_async_test_client")


class AsyncTestClient(_BaseTestClient):
    """Asynchronous in-process HTTP test client driving Vertebra's compiled dispatch pipeline."""

    __slots__ = ()

    async def __aenter__(self) -> Self:
        """Execute application and mount startups when ``run_lifespan=True`` and return ``self``."""
        if self._run_lifespan and not self._lifespan_entered:
            await self._startup_lifespans()
            self._lifespan_entered = True
        if self._realtime_transport == "ingress":
            try:
                self._open_ingress(asyncio.get_running_loop())
            except BaseException:
                await self.aclose()
                raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Execute mount and application shutdowns when lifespan was entered."""
        del exc_type, exc, tb
        await self.aclose()

    async def aclose(self) -> None:
        """Close ingress LiveState sockets, then shut down mount and application lifespans if entered."""
        try:
            await self._close_ingress()
        finally:
            if self._lifespan_entered:
                self._lifespan_entered = False
                await self._shutdown_lifespans()

    async def recheck_realtime_sockets(self) -> int:
        """Run one authorization recheck over every open ingress LiveState socket.

        Returns:
            The number of sockets the recheck closed: ``1012`` when the worker no longer knows the
            socket, ``1008`` when authorization is revoked or the session expired.

        Raises:
            RuntimeError: Outside ``realtime_transport="ingress"`` or outside the ``async with`` block.
        """
        return await self._require_ingress("recheck_realtime_sockets()").recheck()

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        files: "_FilesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Dispatch a single HTTP request asynchronously and return a ``TestResponse``."""
        method_upper, resolution, request, scheme, netloc = self._prepare_request(
            method,
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            files=files,
            client=client,
        )
        return await self._dispatch_async(
            method_upper,
            resolution,
            request,
            scheme=scheme,
            netloc=netloc,
        )

    async def get(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``GET`` request."""
        return await self.request("GET", url, params=params, headers=headers, cookies=cookies, client=client)

    async def post(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        files: "_FilesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``POST`` request."""
        return await self.request(
            "POST",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            files=files,
            client=client,
        )

    async def put(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        files: "_FilesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``PUT`` request."""
        return await self.request(
            "PUT",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            files=files,
            client=client,
        )

    async def patch(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        files: "_FilesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``PATCH`` request."""
        return await self.request(
            "PATCH",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            files=files,
            client=client,
        )

    async def delete(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        files: "_FilesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``DELETE`` request."""
        return await self.request(
            "DELETE",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            files=files,
            client=client,
        )

    async def head(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``HEAD`` request."""
        return await self.request("HEAD", url, params=params, headers=headers, cookies=cookies, client=client)

    async def options(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``OPTIONS`` request."""
        return await self.request("OPTIONS", url, params=params, headers=headers, cookies=cookies, client=client)

    async def query(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        files: "_FilesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``QUERY`` request."""
        return await self.request(
            "QUERY",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            files=files,
            client=client,
        )

    @contextlib.asynccontextmanager
    async def websocket_connect(
        self,
        url: str,
        *,
        subprotocols: Sequence[str] = (),
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
        extensions: Mapping[str, Mapping[str, Any]] | None = None,
        handshake_timeout: float | None = 5.0,
    ) -> AsyncIterator[AsyncWebSocketTestSession]:
        """Open an asynchronous in-process WebSocket session against a native route or a mounted ASGI or RSGI application.

        Args:
            url: Absolute or base-relative URL; the scheme selects ``ws`` or ``wss``.
            subprotocols: Offered subprotocols, sent as ``Sec-WebSocket-Protocol``.
            params: Query parameters appended to ``url``.
            headers: Request headers merged over client defaults.
            cookies: Cookies merged over the client cookie jar for this handshake.
            client: Peer address placed in the scope; defaults to the client setting.
            extensions: ASGI scope extensions. ``None`` advertises ``websocket.http.response``; a mapping
                without that key makes applications deny with close codes instead of HTTP responses.
                Ingress LiveState sockets deny with HTTP statuses only and need the extension.
            handshake_timeout: Seconds to wait for accept, close, or denial; ``None`` waits forever.

        Yields:
            The accepted ``AsyncWebSocketTestSession``, closed with code ``1000`` on exit.

        Raises:
            WebSocketDenialError: The path matches no native route or ASGI or RSGI mount, the server denied the
                upgrade with an HTTP response, or the application raised before accepting with
                ``raise_server_exceptions=False`` (status ``500``, code ``1011``).
            WebSocketDisconnect: The server closed before accepting, or the application raised before accepting
                with ``raise_server_exceptions=False`` and without the ``websocket.http.response`` extension
                (code ``1011``).
            Exception: The application raised before accepting with ``raise_server_exceptions=True``;
                the original exception propagates unchanged.
            RuntimeError: Called with ``realtime_transport="ingress"`` outside the client context.
            TimeoutError: The handshake did not finish within ``handshake_timeout``.
            ValueError: An ingress LiveState socket was opened with ``extensions`` lacking
                ``websocket.http.response`` (raised when ``raise_server_exceptions=True``).
        """
        target, scope = self._prepare_websocket_target(
            url,
            subprotocols=subprotocols,
            params=params,
            headers=headers,
            cookies=cookies,
            client=client,
            extensions=extensions,
        )
        session = AsyncWebSocketTestSession(
            target,
            scope,
            cookie_jar=self._cookies,
            raise_server_exceptions=self._raise_server_exceptions,
            handshake_timeout=handshake_timeout,
            max_unread_frames=_max_unread_frames(target),
        )
        await session.connect()
        caller_failed = False
        try:
            yield session
        except BaseException:
            caller_failed = True
            raise
        finally:
            await session.aclose(suppress_server_error=caller_failed)


def create_async_test_client(
    app: "Vertebra",
    *,
    base_url: str = "http://testserver",
    headers: Mapping[str, str] | None = None,
    cookies: Mapping[str, str] | None = None,
    client: tuple[str, int] | None = ("127.0.0.1", 0),
    raise_server_exceptions: bool = False,
    run_lifespan: bool = True,
    realtime_transport: Literal["asgi", "ingress"] = "asgi",
) -> AsyncTestClient:
    """Create an asynchronous in-process ``AsyncTestClient`` bound to ``app``."""
    return AsyncTestClient(
        app,
        base_url=base_url,
        headers=headers,
        cookies=cookies,
        client=client,
        raise_server_exceptions=raise_server_exceptions,
        run_lifespan=run_lifespan,
        realtime_transport=realtime_transport,
    )
