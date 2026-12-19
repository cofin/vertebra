"""Synchronous in-process HTTP and WebSocket test client."""

import asyncio
import contextlib
from collections.abc import Coroutine, Iterator, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Self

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
from vertebra.testing._websocket import AsyncWebSocketTestSession, SyncWebSocketTestSession
from vertebra.utils.concurrency import create_runner, run_async

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra

__all__ = ("SyncTestClient", "create_test_client")


class SyncTestClient(_BaseTestClient):
    """Synchronous in-process HTTP test client driving Vertebra's compiled dispatch pipeline."""

    __test__: ClassVar[bool] = False
    __slots__ = ("_runner",)

    def __init__(
        self,
        app: "Vertebra",
        *,
        base_url: str = "http://testserver",
        headers: Mapping[str, str] | None = None,
        cookies: Mapping[str, str] | None = None,
        client: tuple[str, int] | None = ("127.0.0.1", 0),
        raise_server_exceptions: bool = False,
        run_lifespan: bool = True,
        realtime_transport: Literal["asgi", "ingress"] = "asgi",
    ) -> None:
        """Initialize a synchronous ``SyncTestClient`` for ``app``.

        Args:
            app: Application under test.
            base_url: Base URL that relative request paths resolve against.
            headers: Default headers sent with every request.
            cookies: Initial cookie jar.
            client: Peer address placed in request scopes.
            raise_server_exceptions: Propagate unexpected handler exceptions instead of answering 500.
            run_lifespan: Run application and mount startup and shutdown with the client context.
            realtime_transport: ``"asgi"`` serves LiveState sockets through the mount's ASGI path;
                ``"ingress"`` serves them through an in-process copy of the Vertebra ingress, with its
                ticket grants, admission checks, close codes, and room fan-out, inside the client context.

        Raises:
            ValueError: When ``realtime_transport`` is neither ``"asgi"`` nor ``"ingress"``.
        """
        super().__init__(
            app,
            base_url=base_url,
            headers=headers,
            cookies=cookies,
            client=client,
            raise_server_exceptions=raise_server_exceptions,
            run_lifespan=run_lifespan,
            realtime_transport=realtime_transport,
        )
        self._runner: asyncio.Runner | None = None

    def __enter__(self) -> Self:
        """Start the dedicated event loop runner and execute ``app.startup()`` when ``run_lifespan=True``."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            msg = "Cannot enter synchronous SyncTestClient inside a running event loop; use AsyncTestClient instead"
            raise RuntimeError(msg)
        if self._runner is None:
            runner = create_runner()
            runner.__enter__()
            self._runner = runner
        if self._run_lifespan and not self._lifespan_entered:
            try:
                self._runner.run(self._startup_lifespans())
            except BaseException:
                self._runner.close()
                self._runner = None
                raise
            self._lifespan_entered = True
        if self._realtime_transport == "ingress":
            try:
                self._open_ingress(self._runner.get_loop())
            except BaseException:
                self.close()
                raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Run mount and application shutdown (if started) and close the dedicated event loop runner."""
        del exc_type, exc, tb
        self.close()

    def close(self) -> None:
        """Shut down mount and application lifespans (if entered) and release the event loop runner."""
        runner = self._runner
        lifespan_entered = self._lifespan_entered
        self._lifespan_entered = False
        self._runner = None
        try:
            try:
                if runner is not None and self._ingress_harness is not None:
                    runner.run(self._close_ingress())
            finally:
                if lifespan_entered:
                    if runner is not None:
                        runner.run(self._shutdown_lifespans())
                    else:
                        run_async(self._shutdown_lifespans())
        finally:
            if runner is not None:
                runner.close()

    def recheck_realtime_sockets(self) -> int:
        """Run one authorization recheck over every open ingress LiveState socket.

        Returns:
            The number of sockets the recheck closed: ``1012`` when the worker no longer knows the
            socket, ``1008`` when authorization is revoked or the session expired.

        Raises:
            RuntimeError: Outside ``realtime_transport="ingress"`` or outside the ``with`` block.
        """
        return self._run_coro(self._require_ingress("recheck_realtime_sockets()").recheck())

    def request(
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
        """Dispatch a single HTTP request synchronously and return a ``TestResponse``."""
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
        return self._dispatch_sync(
            method_upper,
            resolution,
            request,
            self._run_coro,
            scheme=scheme,
            netloc=netloc,
        )

    def get(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``GET`` request."""
        return self.request("GET", url, params=params, headers=headers, cookies=cookies, client=client)

    def post(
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
        """Send an HTTP ``POST`` request."""
        return self.request(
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

    def put(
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
        """Send an HTTP ``PUT`` request."""
        return self.request(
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

    def patch(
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
        """Send an HTTP ``PATCH`` request."""
        return self.request(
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

    def delete(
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
        """Send an HTTP ``DELETE`` request."""
        return self.request(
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

    def head(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``HEAD`` request."""
        return self.request("HEAD", url, params=params, headers=headers, cookies=cookies, client=client)

    def options(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``OPTIONS`` request."""
        return self.request("OPTIONS", url, params=params, headers=headers, cookies=cookies, client=client)

    def query(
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
        """Send an HTTP ``QUERY`` request."""
        return self.request(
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

    @contextlib.contextmanager
    def websocket_connect(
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
    ) -> Iterator[SyncWebSocketTestSession]:
        """Open a synchronous in-process WebSocket session against a native route or a mounted ASGI or RSGI application.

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
            The accepted session, closed with code ``1000`` on exit.

        Raises:
            WebSocketDenialError: The path matches no native route or ASGI or RSGI mount, the server denied the
                upgrade with an HTTP response, or the application raised before accepting with
                ``raise_server_exceptions=False`` (status ``500``, code ``1011``).
            WebSocketDisconnect: The server closed before accepting, or the application raised before accepting
                with ``raise_server_exceptions=False`` and without the ``websocket.http.response`` extension
                (code ``1011``).
            Exception: The application raised before accepting with ``raise_server_exceptions=True``;
                the original exception propagates unchanged.
            RuntimeError: Called inside a running event loop, or with ``realtime_transport="ingress"`` outside
                the client context.
            TimeoutError: The handshake did not finish within ``handshake_timeout``.
            ValueError: An ingress LiveState socket was opened with ``extensions`` lacking
                ``websocket.http.response`` (raised when ``raise_server_exceptions=True``).
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            msg = "Cannot open synchronous WebSocket session inside a running event loop; use AsyncTestClient instead"
            raise RuntimeError(msg)
        target, scope = self._prepare_websocket_target(
            url,
            subprotocols=subprotocols,
            params=params,
            headers=headers,
            cookies=cookies,
            client=client,
            extensions=extensions,
        )
        temp_runner: asyncio.Runner | None = None
        runner = self._runner
        if runner is None:
            temp_runner = create_runner()
            temp_runner.__enter__()
            runner = temp_runner
        try:
            async_session = AsyncWebSocketTestSession(
                target,
                scope,
                cookie_jar=self._cookies,
                raise_server_exceptions=self._raise_server_exceptions,
                handshake_timeout=handshake_timeout,
                max_unread_frames=_max_unread_frames(target),
            )
            runner.run(async_session.connect())
            sync_session = SyncWebSocketTestSession(async_session, runner)
            caller_failed = False
            try:
                yield sync_session
            except BaseException:
                caller_failed = True
                raise
            finally:
                runner.run(async_session.aclose(suppress_server_error=caller_failed))
        finally:
            if temp_runner is not None:
                temp_runner.close()

    def _run_coro[T](self, coro: Coroutine[Any, Any, T], /) -> T:
        """Run ``coro`` on the context-scoped ``asyncio.Runner`` or an ephemeral loop outside ``with``."""
        if self._runner is not None:
            return self._runner.run(coro)
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return run_async(coro)
        coro.close()
        msg = "Cannot run async handler via synchronous SyncTestClient inside an active event loop; use AsyncTestClient"
        raise RuntimeError(msg)


def create_test_client(
    app: "Vertebra",
    *,
    base_url: str = "http://testserver",
    headers: Mapping[str, str] | None = None,
    cookies: Mapping[str, str] | None = None,
    client: tuple[str, int] | None = ("127.0.0.1", 0),
    raise_server_exceptions: bool = False,
    run_lifespan: bool = True,
    realtime_transport: Literal["asgi", "ingress"] = "asgi",
) -> SyncTestClient:
    """Create a synchronous in-process ``SyncTestClient`` bound to ``app``."""
    return SyncTestClient(
        app,
        base_url=base_url,
        headers=headers,
        cookies=cookies,
        client=client,
        raise_server_exceptions=raise_server_exceptions,
        run_lifespan=run_lifespan,
        realtime_transport=realtime_transport,
    )
