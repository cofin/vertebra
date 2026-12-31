"""RSGI 2.0 application adapter for Vertebra."""

import asyncio
import inspect
import logging
from collections.abc import Callable, Iterable, Sequence
from typing import Any, cast

from vertebra._vertebra import (
    Request,
    RequestBatch,
    Response,
    drive_rsgi_batch,
    drive_rsgi_sync_batch,
)
from vertebra.server.protocols.detect import InterfaceMode, detect_interface, is_rsgi_app
from vertebra.utils.concurrency import run_async

__all__ = (
    "InterfaceMode",
    "RsgiAdapter",
    "detect_interface",
    "is_rsgi_app",
)

_logger = logging.getLogger(__name__)


class RsgiAdapter:
    """Adapter that drives an RSGI 2.0 application callable `(scope, protocol)`."""

    __slots__ = (
        "_app",
        "_client",
        "_inherit_before_send",
        "_inherit_state",
        "_is_async",
        "_mount_prefix",
        "_scheme",
        "_server",
        "_sync",
        "_target",
        "_ws_middlewares",
    )

    def __init__(
        self,
        app: Callable[..., Any],
        *,
        mount_prefix: str = "",
        server: str = "127.0.0.1:8000",
        client: str = "127.0.0.1:0",
        scheme: str = "http",
        sync: bool = False,
    ) -> None:
        self._app = app
        self._target: Callable[..., Any] = getattr(app, "__rsgi__", app)
        self._mount_prefix = mount_prefix.rstrip("/")
        self._server = server
        self._client = client
        self._scheme = scheme
        self._sync = bool(sync)
        self._inherit_before_send = True
        self._inherit_state = True
        self._ws_middlewares: tuple[Any, ...] = ()
        call_attr = type(app).__dict__.get("__call__")
        self._is_async = (not self._sync) and (
            inspect.iscoroutinefunction(self._target)
            or inspect.iscoroutinefunction(app)
            or inspect.iscoroutinefunction(call_attr)
        )

    @property
    def is_sync(self) -> bool:
        """Return whether this adapter dispatches using the synchronous RSGI 2.0 binding."""
        return self._sync

    async def run_single(self, request: Request) -> Response:
        """Execute a single HTTP request against the RSGI 2.0 application."""
        scope = request.rsgi_scope(
            scheme=self._scheme,
            server=self._server,
            client=self._client,
            root_path=self._mount_prefix,
        )
        protocol: Any = request.rsgi_sync_protocol() if self._sync else request.rsgi_protocol()

        try:
            if self._sync:
                await asyncio.to_thread(self._target, scope, protocol)
            else:
                res = self._target(scope, protocol)
                if inspect.isawaitable(res):
                    await res
        except Exception:
            _logger.exception("RSGI application raised an unhandled exception")
        finally:
            protocol.close()
        return cast("Response", protocol.take_response())

    def run_batch(self, requests: Sequence[Request], loop: asyncio.AbstractEventLoop | None = None) -> list[Response]:
        """Execute a batch of requests against the RSGI application."""

        async def _gather() -> list[Response]:
            return list(await asyncio.gather(*(self.run_single(r) for r in requests)))

        if loop is not None and loop.is_running():
            fut = asyncio.run_coroutine_threadsafe(_gather(), loop)
            return fut.result()
        return run_async(_gather())

    def spawn_batch(
        self,
        requests: RequestBatch | Iterable[Request],
        *,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> int:
        """Drive a batch of RSGI 2.0 HTTP requests via native batch dispatch."""
        target_batch: RequestBatch | list[Request] | tuple[Request, ...]
        if isinstance(requests, RequestBatch):
            if len(requests) == 0:
                return 0
            target_batch = requests
        else:
            req_list = requests if isinstance(requests, list | tuple) else list(requests)
            if not req_list:
                return 0
            target_batch = req_list

        if self._sync:
            return drive_rsgi_sync_batch(
                self._target,
                target_batch,
                root_path=self._mount_prefix,
                scheme=self._scheme,
                server=self._server,
                client=self._client,
            )

        return drive_rsgi_batch(
            self._target,
            target_batch,
            loop_obj=loop,
            root_path=self._mount_prefix,
            scheme=self._scheme,
            server=self._server,
            client=self._client,
        )

    async def handle_http(
        self,
        *,
        method: str = "GET",
        path: str = "/",
        query_string: str = "",
        headers: list[tuple[str, str]] | None = None,
        body: bytes = b"",
        request_id: int = 0,
    ) -> Response:
        """Convenience helper to invoke the RSGI app directly with explicit HTTP fields."""
        full_path = f"{path}?{query_string}" if query_string else path
        raw_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in (headers or ())]
        req = Request.from_parts(
            method,
            full_path,
            body=body,
            request_id=request_id,
            headers=raw_headers or None,
        )
        return await self.run_single(req)
