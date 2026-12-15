"""WSGI TechEmpower data, cache, and object-storage benchmark application.

Exports both a raw WSGI callable and a ``Vertebra`` app mounting the WSGI
callable at ``/``.
"""

from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs

from tools.benchmarks.apps._data_backend import (
    AsyncDbResponse,
    DataBackend,
    assert_free_threaded_runtime,
    clamp_query_count,
    encode_json_hello,
    get_default_backend,
    render_fortunes_html,
)
from vertebra.framework.app import Vertebra
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "StartResponse",
    "create_vertebra_wsgi_app",
    "create_wsgi_data_app",
    "vertebra_wsgi_app",
    "wsgi_app",
)

StartResponse = Any

_OBJECT_PREFIX = "/object/"


def _query_count(query_string: str, key: str) -> int:
    """Extract and clamp a TechEmpower count parameter from a WSGI query string."""
    if not query_string:
        return 1
    values = parse_qs(query_string).get(key)
    return clamp_query_count(values[0] if values else None)


def _parse_int_param(raw: str | None, default: int) -> int:
    """Parse an integer query parameter with safe fallback."""
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def _async_db_params(query_string: str) -> tuple[int, int, int]:
    """Extract ``min``, ``max``, and clamped ``limit`` parameters for ``/async-db``."""
    if not query_string:
        return 0, 10_000, 50
    params = parse_qs(query_string)
    min_values = params.get("min") or params.get("min_price")
    max_values = params.get("max") or params.get("max_price")
    limit_values = params.get("limit")
    min_price = _parse_int_param(min_values[0] if min_values else None, 0)
    max_price = _parse_int_param(max_values[0] if max_values else None, 10_000)
    limit = clamp_query_count(limit_values[0] if limit_values else None, default=50, maximum=50)
    return min_price, max_price, limit


def _respond(
    start_response: StartResponse,
    body: bytes,
    content_type: str,
    status: str = "200 OK",
    *,
    server_header: str = "",
) -> list[bytes]:
    """Emit WSGI status, headers, and response body."""
    headers = [("Content-Type", content_type), ("Content-Length", str(len(body)))]
    if server_header:
        headers.append(("Server", server_header))
    start_response(status, headers)
    return [body]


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
        path = str(environ.get("PATH_INFO", "/"))
        method = str(environ.get("REQUEST_METHOD", "GET")).upper()
        query_string = str(environ.get("QUERY_STRING", "") or "")

        if path == "/json":
            return _respond(start_response, encode_json_hello(), "application/json", server_header=server_header)

        if path == "/plaintext":
            return _respond(start_response, b"Hello, World!", "text/plain", server_header=server_header)

        if path == "/db":
            row = resolved_backend.get_world_sync()
            return _respond(start_response, encode_json_bytes(row), "application/json", server_header=server_header)

        if path == "/queries":
            count = _query_count(query_string, "queries")
            rows = resolved_backend.get_worlds_sync(count)
            return _respond(start_response, encode_json_bytes(rows), "application/json", server_header=server_header)

        if path == "/updates":
            count = _query_count(query_string, "queries")
            rows = resolved_backend.update_worlds_sync(count)
            return _respond(start_response, encode_json_bytes(rows), "application/json", server_header=server_header)

        if path == "/cached-queries":
            count = _query_count(query_string, "count")
            rows = resolved_backend.get_cached_worlds_sync(count)
            return _respond(start_response, encode_json_bytes(rows), "application/json", server_header=server_header)

        if path == "/fortunes":
            fortunes = resolved_backend.get_fortunes_sync()
            return _respond(
                start_response,
                render_fortunes_html(fortunes),
                "text/html; charset=utf-8",
                server_header=server_header,
            )

        if path == "/async-db":
            min_price, max_price, limit = _async_db_params(query_string)
            items = resolved_backend.query_items_sync(min_price, max_price, limit)
            return _respond(
                start_response,
                encode_json_bytes(AsyncDbResponse(items=items, count=len(items))),
                "application/json",
                server_header=server_header,
            )

        if path == "/health":
            return _respond(start_response, b"ok", "text/plain", server_header=server_header)

        if path.startswith(_OBJECT_PREFIX):
            key = path.removeprefix(_OBJECT_PREFIX)
            if not key:
                return _respond(
                    start_response, b"Not Found", "text/plain", "404 Not Found", server_header=server_header
                )
            if method == "GET":
                payload = resolved_backend.get_object_sync(key)
                if payload is None:
                    return _respond(
                        start_response, b"Not Found", "text/plain", "404 Not Found", server_header=server_header
                    )
                return _respond(start_response, payload, "application/octet-stream", server_header=server_header)
            if method == "PUT":
                body = _read_wsgi_body(environ)
                size = resolved_backend.put_object_sync(key, body)
                return _respond(
                    start_response,
                    encode_json_bytes({"key": key, "size": size}),
                    "application/json",
                    server_header=server_header,
                )
            return _respond(
                start_response,
                b"Method Not Allowed",
                "text/plain",
                "405 Method Not Allowed",
                server_header=server_header,
            )

        return _respond(start_response, b"Not Found", "text/plain", "404 Not Found", server_header=server_header)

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
