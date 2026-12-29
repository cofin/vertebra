"""ASGI 3.0 TechEmpower data, cache, and object-storage benchmark application.

Exports both a raw ASGI callable for Granian and Uvicorn baselines and a
``Vertebra`` application mounting the ASGI callable at ``/``.
"""

from collections.abc import Awaitable, Callable
from typing import Any

from tools.benchmarks.apps._data_backend import (
    BenchHttpResponse,
    DataBackend,
    assert_free_threaded_runtime,
    dispatch_http_async,
    get_default_backend,
)
from vertebra.framework.app import Vertebra

__all__ = (
    "ASGIReceive",
    "ASGIScope",
    "ASGISend",
    "asgi_app",
    "create_asgi_data_app",
    "create_vertebra_asgi_app",
    "vertebra_asgi_app",
)

ASGIScope = dict[str, Any]
ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


async def _send_response(
    send: ASGISend,
    response: BenchHttpResponse,
    server_header: bytes | None = None,
) -> None:
    """Send a complete ASGI HTTP response."""
    headers: list[list[bytes]] = [
        [b"content-type", response.media_type.encode("latin-1")],
        [b"content-length", str(len(response.body)).encode("ascii")],
    ]
    if server_header:
        headers.append([b"server", server_header])
    await send(
        {
            "type": "http.response.start",
            "status": response.status,
            "headers": headers,
        }
    )
    await send({"type": "http.response.body", "body": response.body})


async def _receive_body(receive: ASGIReceive) -> bytes:
    """Collect the complete ASGI HTTP request body."""
    chunks = bytearray()
    while True:
        message = await receive()
        chunks.extend(message.get("body", b""))
        if not message.get("more_body", False):
            break
    return bytes(chunks)


def create_asgi_data_app(
    backend: DataBackend | None = None,
) -> Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]]:
    """Create an ASGI 3.0 callable backed by ``DataBackend``.

    Args:
        backend: Optional ``DataBackend`` instance. Uses the process-local
            default backend when omitted.

    Returns:
        ASGI callable handling ``lifespan`` events and HTTP requests for
        TechEmpower data, cache, object-storage, and health routes.
    """
    resolved_backend = get_default_backend() if backend is None else backend
    server_header_text = resolved_backend.config.server_header.strip()
    server_header = server_header_text.encode("latin-1") if server_header_text else None

    async def _asgi_data_app(scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        """Dispatch ASGI lifespan and HTTP requests."""
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            while True:
                message = await receive()
                msg_type = message.get("type")
                if msg_type == "lifespan.startup":
                    try:
                        assert_free_threaded_runtime(strict=resolved_backend.config.strict_free_threading)
                    except RuntimeError as exc:
                        await send({"type": "lifespan.startup.failed", "message": str(exc)})
                        return
                    await send({"type": "lifespan.startup.complete"})
                elif msg_type == "lifespan.shutdown":
                    try:
                        await resolved_backend.aclose()
                    except (OSError, RuntimeError, TimeoutError, ValueError) as exc:
                        await send({"type": "lifespan.shutdown.failed", "message": str(exc)})
                        return
                    await send({"type": "lifespan.shutdown.complete"})
                    return

        if scope_type != "http":
            return

        response = await dispatch_http_async(
            resolved_backend,
            str(scope.get("path", "/")),
            str(scope.get("method", "GET")),
            scope.get("query_string", b""),
            lambda: _receive_body(receive),
        )
        await _send_response(send, response, server_header)

    return _asgi_data_app


def create_vertebra_asgi_app(backend: DataBackend | None = None) -> Vertebra:
    """Create a ``Vertebra`` app mounting the ASGI data callable at ``/``.

    Args:
        backend: Optional ``DataBackend`` instance. Uses the process-local
            default backend when omitted.

    Returns:
        Configured ``Vertebra`` app with a free-threaded startup check and root ASGI mount.
    """
    resolved_backend = get_default_backend() if backend is None else backend
    app = Vertebra()

    @app.on_startup
    def _verify_free_threaded_startup() -> None:
        """Enforce strict free-threading when configured on the backend."""
        assert_free_threaded_runtime(strict=resolved_backend.config.strict_free_threading)

    @app.on_shutdown
    async def _close_backend() -> None:
        """Release pooled database connections, brokers, and object stores on shutdown."""
        await resolved_backend.aclose()

    app.mount("/", create_asgi_data_app(resolved_backend), protocol="asgi")
    return app


asgi_app: Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]] = create_asgi_data_app()
vertebra_asgi_app: Vertebra = create_vertebra_asgi_app()
