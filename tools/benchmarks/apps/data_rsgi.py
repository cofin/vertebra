"""RSGI v1.6 TechEmpower data, cache, and object-storage benchmark application.

Exports both a raw RSGI v1.6 callable for Granian baselines and a ``Vertebra``
application mounting the RSGI callable at ``/``.
"""

from collections.abc import Awaitable, Callable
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
    "create_rsgi_data_app",
    "create_vertebra_rsgi_app",
    "rsgi_app",
    "vertebra_rsgi_app",
)

_OBJECT_PREFIX = "/object/"


def _build_headers(content_type: str, server_header: str) -> list[tuple[str, str]]:
    """Build response header pairs with an optional ``Server`` header."""
    headers: list[tuple[str, str]] = [("content-type", content_type)]
    if server_header:
        headers.append(("server", server_header))
    return headers


def _query_count(query_string: str, key: str) -> int:
    """Extract and clamp a TechEmpower count parameter from a query string."""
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


def create_rsgi_data_app(backend: DataBackend | None = None) -> Callable[[Any, Any], Awaitable[None]]:
    """Create an RSGI v1.6 async callable backed by ``DataBackend``.

    Args:
        backend: Optional ``DataBackend`` instance. Uses the process-local
            default backend when omitted.

    Returns:
        RSGI v1.6 async callable handling HTTP requests for TechEmpower data,
        cache, object-storage, and health routes.
    """
    resolved_backend = get_default_backend() if backend is None else backend
    server_header = resolved_backend.config.server_header.strip()
    json_headers = _build_headers("application/json", server_header)
    text_headers = _build_headers("text/plain", server_header)
    html_headers = _build_headers("text/html; charset=utf-8", server_header)
    binary_headers = _build_headers("application/octet-stream", server_header)

    async def _rsgi_data_app(scope: Any, protocol: Any) -> None:
        """Dispatch RSGI HTTP requests to ``DataBackend`` operations."""
        if getattr(scope, "proto", "http") != "http":
            return

        path = str(scope.path)
        method = str(getattr(scope, "method", "GET")).upper()
        query_string = str(getattr(scope, "query_string", "") or "")

        if path == "/json":
            protocol.response_bytes(200, json_headers, encode_json_hello())
            return

        if path == "/plaintext":
            protocol.response_bytes(200, text_headers, b"Hello, World!")
            return

        if path == "/db":
            row = await resolved_backend.get_world()
            protocol.response_bytes(200, json_headers, encode_json_bytes(row))
            return

        if path == "/queries":
            count = _query_count(query_string, "queries")
            rows = await resolved_backend.get_worlds(count)
            protocol.response_bytes(200, json_headers, encode_json_bytes(rows))
            return

        if path == "/updates":
            count = _query_count(query_string, "queries")
            rows = await resolved_backend.update_worlds(count)
            protocol.response_bytes(200, json_headers, encode_json_bytes(rows))
            return

        if path == "/cached-queries":
            count = _query_count(query_string, "count")
            rows = await resolved_backend.get_cached_worlds(count)
            protocol.response_bytes(200, json_headers, encode_json_bytes(rows))
            return

        if path == "/fortunes":
            fortunes = await resolved_backend.get_fortunes()
            protocol.response_bytes(200, html_headers, render_fortunes_html(fortunes))
            return

        if path == "/async-db":
            min_price, max_price, limit = _async_db_params(query_string)
            items = await resolved_backend.query_items(min_price, max_price, limit)
            protocol.response_bytes(
                200, json_headers, encode_json_bytes(AsyncDbResponse(items=items, count=len(items)))
            )
            return

        if path == "/health":
            protocol.response_bytes(200, text_headers, b"ok")
            return

        if path.startswith(_OBJECT_PREFIX):
            key = path.removeprefix(_OBJECT_PREFIX)
            if not key:
                protocol.response_bytes(404, text_headers, b"Not Found")
                return
            if method == "GET":
                payload = await resolved_backend.get_object(key)
                if payload is None:
                    protocol.response_bytes(404, text_headers, b"Not Found")
                    return
                protocol.response_bytes(200, binary_headers, payload)
                return
            if method == "PUT":
                body = bytes(await protocol())
                size = await resolved_backend.put_object(key, body)
                protocol.response_bytes(200, json_headers, encode_json_bytes({"key": key, "size": size}))
                return
            protocol.response_bytes(405, text_headers, b"Method Not Allowed")
            return

        protocol.response_bytes(404, text_headers, b"Not Found")

    return _rsgi_data_app


def create_vertebra_rsgi_app(backend: DataBackend | None = None) -> Vertebra:
    """Create a ``Vertebra`` app mounting the RSGI data callable at ``/``.

    Args:
        backend: Optional ``DataBackend`` instance. Uses the process-local
            default backend when omitted.

    Returns:
        Configured ``Vertebra`` app with a free-threaded startup check and root RSGI mount.
    """
    resolved_backend = get_default_backend() if backend is None else backend
    app = Vertebra()

    @app.on_startup
    def _verify_free_threaded_startup() -> None:
        """Enforce strict free-threading when configured on the backend."""
        assert_free_threaded_runtime(strict=resolved_backend.config.strict_free_threading)

    app.mount("/", create_rsgi_data_app(resolved_backend), protocol="rsgi")
    return app


rsgi_app: Callable[[Any, Any], Awaitable[None]] = create_rsgi_data_app()
vertebra_rsgi_app: Vertebra = create_vertebra_rsgi_app()
