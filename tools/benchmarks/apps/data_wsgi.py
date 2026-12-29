"""WSGI TechEmpower data, cache, and object-storage benchmark application.

Exports both a raw WSGI callable and a ``Vertebra`` app mounting the WSGI
callable at ``/``.
"""

from collections.abc import Callable
from typing import Any

from tools.benchmarks.apps._data_backend import (
    HTTP_STATUS_TEXT,
    BenchHttpResponse,
    DataBackend,
    assert_free_threaded_runtime,
    dispatch_http_sync,
    get_default_backend,
)
from vertebra.framework.app import Vertebra

__all__ = (
    "StartResponse",
    "create_vertebra_wsgi_app",
    "create_wsgi_data_app",
    "vertebra_wsgi_app",
    "wsgi_app",
)

StartResponse = Any


def _respond(start_response: StartResponse, response: BenchHttpResponse, *, server_header: str = "") -> list[bytes]:
    """Emit WSGI status, headers, and response body."""
    headers = [("Content-Type", response.media_type), ("Content-Length", str(len(response.body)))]
    if server_header:
        headers.append(("Server", server_header))
    start_response(HTTP_STATUS_TEXT[response.status], headers)
    return [response.body]


def _read_wsgi_body(environ: dict[str, Any]) -> bytes:
    """Read the request body from ``wsgi.input`` honoring ``CONTENT_LENGTH``."""
    stream = environ.get("wsgi.input")
    if stream is None:
        return b""
    raw_length = environ.get("CONTENT_LENGTH")
    if raw_length is not None and str(raw_length).strip() != "":
        length = int(str(raw_length).strip())
        if length <= 0:
            return b""
        return bytes(stream.read(length))
    return bytes(stream.read())


def create_wsgi_data_app(backend: DataBackend | None = None) -> Callable[[dict[str, Any], Any], list[bytes]]:
    """Create a synchronous WSGI callable backed by ``DataBackend``.

    Args:
        backend: Optional ``DataBackend`` instance. Uses the process-local
            default backend when omitted.

    Returns:
        WSGI callable handling TechEmpower data, cache, object-storage, and
        health routes via ``DataBackend`` sync methods.
    """
    resolved_backend = get_default_backend() if backend is None else backend
    server_header = resolved_backend.config.server_header.strip()

    def _wsgi_data_app(environ: dict[str, Any], start_response: StartResponse) -> list[bytes]:
        """Dispatch WSGI requests to ``DataBackend`` sync operations."""
        response = dispatch_http_sync(
            resolved_backend,
            str(environ.get("PATH_INFO", "/")),
            str(environ.get("REQUEST_METHOD", "GET")),
            str(environ.get("QUERY_STRING", "") or ""),
            lambda: _read_wsgi_body(environ),
        )
        return _respond(start_response, response, server_header=server_header)

    return _wsgi_data_app


def create_vertebra_wsgi_app(backend: DataBackend | None = None) -> Vertebra:
    """Create a ``Vertebra`` app mounting the WSGI data callable at ``/``.

    Args:
        backend: Optional ``DataBackend`` instance. Uses the process-local
            default backend when omitted.

    Returns:
        Configured ``Vertebra`` app with a free-threaded startup check and root WSGI mount.
    """
    resolved_backend = get_default_backend() if backend is None else backend
    app = Vertebra()

    @app.on_startup
    def _verify_free_threaded_startup() -> None:
        """Enforce strict free-threading when configured on the backend."""
        assert_free_threaded_runtime(strict=resolved_backend.config.strict_free_threading)

    app.mount("/", create_wsgi_data_app(resolved_backend), protocol="wsgi")
    return app


wsgi_app: Callable[[dict[str, Any], Any], list[bytes]] = create_wsgi_data_app()
vertebra_wsgi_app: Vertebra = create_vertebra_wsgi_app()
