"""WsgiAdapter: executes PEP 3333 WSGI callables on the Rust-backed environment."""

from collections.abc import Callable, Iterable
from typing import Any, cast

from vertebra._vertebra import (
    Request,
    RequestBatch,
    Response,
    WsgiEnviron,
    drive_wsgi_batch,
    run_wsgi_callable,
)
from vertebra.server.dispatch.batch import split_mount_prefix_as_sent
from vertebra.server.routing.direct import attach_framework_fastpath

__all__ = (
    "WsgiAdapter",
    "WsgiError",
)


class WsgiError(RuntimeError):
    """Raised when a WSGI application violates PEP 3333."""


class WsgiAdapter:
    """Adapts a PEP 3333 WSGI callable to Vertebra's request/response pipeline."""

    __slots__ = ("_app", "_inherit_before_send", "_inherit_state", "_mount_prefix", "_mount_segments")

    def __init__(
        self,
        app: Callable[..., Iterable[bytes]] | Any,
        *,
        mount_prefix: str = "",
    ) -> None:
        self._mount_prefix = mount_prefix.rstrip("/")
        self._inherit_before_send = True
        self._inherit_state = True
        self._mount_segments = self._mount_prefix.split("/")[1:] if "{" in self._mount_prefix else ()
        wrapped = attach_framework_fastpath(app, mount_prefix=self._mount_prefix, protocol="wsgi")
        wsgi_app = getattr(wrapped, "wsgi_app", None)
        if callable(wsgi_app) and (not callable(wrapped) or getattr(wsgi_app, "__vertebra_fastpath_attached__", False)):
            wrapped = wsgi_app
        self._app: Callable[..., Iterable[bytes]] = cast("Callable[..., Iterable[bytes]]", wrapped)

    @property
    def __vertebra_fastpath_attached__(self) -> bool:
        """Return True when a zero-copy DirectRouteDispatcher wrapper is attached to this adapter."""
        return bool(getattr(self._app, "__vertebra_fastpath_attached__", False))

    @property
    def app(self) -> Callable[..., Iterable[bytes]]:
        """Return the underlying PEP 3333 WSGI callable."""
        return self._app

    @property
    def mount_prefix(self) -> str:
        """Return the normalized mount prefix for ``SCRIPT_NAME``."""
        return self._mount_prefix

    def __call__(
        self,
        request: Request,
        *,
        server_name: str = "localhost",
        server_port: int = 8000,
        url_scheme: str = "http",
    ) -> Response:
        """Invoke ``handle_request`` when ``WsgiAdapter`` is called directly."""
        return self.handle_request(
            request,
            server_name=server_name,
            server_port=server_port,
            url_scheme=url_scheme,
        )

    def spawn_batch(
        self,
        requests: RequestBatch | Iterable[Request],
        *,
        server_name: str = "localhost",
        server_port: int = 8000,
        url_scheme: str = "http",
    ) -> int:
        """Execute a batch of WSGI requests via the adaptive inline/concurrent Rust WSGI executor."""
        if isinstance(requests, RequestBatch):
            if len(requests) == 0:
                return 0
            return drive_wsgi_batch(
                self._app,
                requests,
                root_path=self._mount_prefix,
                server_name=server_name,
                server_port=server_port,
                url_scheme=url_scheme,
            )

        req_list = requests if isinstance(requests, list | tuple) else list(requests)
        if not req_list:
            return 0
        return drive_wsgi_batch(
            self._app,
            req_list,
            root_path=self._mount_prefix,
            server_name=server_name,
            server_port=server_port,
            url_scheme=url_scheme,
        )

    def handle_request(
        self,
        request: Request,
        *,
        server_name: str = "localhost",
        server_port: int = 8000,
        url_scheme: str = "http",
    ) -> Response:
        """Execute the WSGI application for ``request`` and return a ``Response``."""
        request_id = request.request_id
        environ = request.wsgi_environ(
            server_name=server_name,
            server_port=server_port,
            url_scheme=url_scheme,
            root_path=self._mount_prefix,
        )
        try:
            return run_wsgi_callable(self._app, environ, request_id)
        except RuntimeError as exc:
            raise WsgiError(str(exc)) from exc

    def run_environ(
        self,
        environ: WsgiEnviron,
        request_id: int = 0,
    ) -> Response:
        """Execute the WSGI application against an existing ``WsgiEnviron``."""
        if self._mount_prefix:
            self._apply_mount_prefix(environ)
        try:
            return run_wsgi_callable(self._app, environ, request_id)
        except RuntimeError as exc:
            raise WsgiError(str(exc)) from exc

    def _apply_mount_prefix(self, environ: WsgiEnviron) -> None:
        """Adjust SCRIPT_NAME and PATH_INFO on a WsgiEnviron for mounted apps at segment boundaries."""
        prefix = self._mount_prefix
        path_info = str(environ.get("PATH_INFO", "/"))
        if not self._mount_segments and (path_info == prefix or path_info.startswith(f"{prefix}/")):
            environ["SCRIPT_NAME"] = prefix
            environ["PATH_INFO"] = path_info[len(prefix) :] or "/"
            return

        concrete, remainder = split_mount_prefix_as_sent(path_info, prefix.count("/"))
        if self._mount_segments:
            parts = concrete.split("/")[1:]
            if len(parts) != len(self._mount_segments) or any(
                expected != actual and not expected.startswith("{")
                for expected, actual in zip(self._mount_segments, parts, strict=True)
            ):
                return
        elif concrete != prefix:
            return
        environ["SCRIPT_NAME"] = concrete
        environ["PATH_INFO"] = remainder
