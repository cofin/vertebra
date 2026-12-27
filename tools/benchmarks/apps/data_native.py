"""Vertebra Native data, cache, and object-storage benchmark application.

Exposes standardized TechEmpower and object-storage endpoints over Vertebra's
native ``Vertebra`` router backed by the shared ``DataBackend``.
"""

from tools.benchmarks.apps._data_backend import (
    AsyncDbResponse,
    DataBackend,
    assert_free_threaded_runtime,
    clamp_query_count,
    encode_json_hello,
    get_default_backend,
    parse_async_db_params,
    render_fortunes_html,
)
from vertebra._vertebra import Response
from vertebra.framework.app import Vertebra
from vertebra.framework.params import FromPath, RequestBody
from vertebra.utils.serializers import encode_json_bytes

__all__ = ("create_native_data_app", "native_data_app")


def _build_headers(content_type: str, server_header: str) -> list[tuple[str, str]]:
    """Build response header pairs with an optional ``Server`` header."""
    headers: list[tuple[str, str]] = [("content-type", content_type)]
    if server_header:
        headers.append(("server", server_header))
    return headers


def create_native_data_app(backend: DataBackend | None = None) -> Vertebra:
    """Create a native ``Vertebra`` app wired to a pluggable ``DataBackend``.

    Args:
        backend: Optional ``DataBackend`` instance. Uses the process-local
            default backend when omitted.

    Returns:
        Configured ``Vertebra`` app with TechEmpower data, cache, object-storage, and
        health endpoints plus a free-threading startup check.
    """
    resolved_backend = get_default_backend() if backend is None else backend
    server_header = resolved_backend.config.server_header.strip()
    json_headers = _build_headers("application/json", server_header)
    text_headers = _build_headers("text/plain", server_header)
    html_headers = _build_headers("text/html; charset=utf-8", server_header)
    binary_headers = _build_headers("application/octet-stream", server_header)
    app = Vertebra()

    @app.on_startup
    async def _verify_and_seed_startup() -> None:
        """Enforce strict free-threading and seed object and cache benchmark fixtures."""
        assert_free_threaded_runtime(strict=resolved_backend.config.strict_free_threading)
        await resolved_backend.seed_bench_fixtures()

    @app.on_shutdown
    async def _close_backend() -> None:
        """Release pooled database connections, brokers, and object stores on shutdown."""
        await resolved_backend.aclose()

    @app.get("/json")
    def json_endpoint() -> Response:
        """Return the TechEmpower JSON hello payload."""
        return Response(200, encode_json_hello(), json_headers)

    @app.get("/plaintext")
    def plaintext_endpoint() -> Response:
        """Return the TechEmpower plaintext payload."""
        return Response(200, b"Hello, World!", text_headers)

    @app.get("/db")
    async def db_endpoint() -> Response:
        """Return a single randomly selected World row as JSON."""
        row = await resolved_backend.get_world()
        return Response(200, encode_json_bytes(row), json_headers)

    @app.get("/queries")
    async def queries_endpoint(queries: str | None = None) -> Response:
        """Return ``queries`` randomly selected World rows as JSON."""
        count = clamp_query_count(queries)
        rows = await resolved_backend.get_worlds(count)
        return Response(200, encode_json_bytes(rows), json_headers)

    @app.get("/updates")
    async def updates_endpoint(queries: str | None = None) -> Response:
        """Read and update ``queries`` random World rows and return them as JSON."""
        count = clamp_query_count(queries)
        rows = await resolved_backend.update_worlds(count)
        return Response(200, encode_json_bytes(rows), json_headers)

    @app.get("/cached-queries")
    async def cached_queries_endpoint(count: str | None = None) -> Response:
        """Return ``count`` cached World rows as JSON."""
        resolved_count = clamp_query_count(count)
        rows = await resolved_backend.get_cached_worlds(resolved_count)
        return Response(200, encode_json_bytes(rows), json_headers)

    @app.get("/fortunes")
    async def fortunes_endpoint() -> Response:
        """Return the TechEmpower / HttpArena Fortunes HTML table."""
        rows = await resolved_backend.get_fortunes()
        return Response(200, render_fortunes_html(rows), html_headers)

    @app.get("/async-db")
    async def async_db_endpoint(
        min: str | None = None,
        max: str | None = None,
        min_price: str | None = None,
        max_price: str | None = None,
        limit: str | None = None,
    ) -> Response:
        """Query filtered catalog items and return an ``{items, count}`` JSON response."""
        resolved_min, resolved_max, resolved_limit = parse_async_db_params(
            min_value=min,
            max_value=max,
            min_price=min_price,
            max_price=max_price,
            limit=limit,
        )
        items = await resolved_backend.query_items(resolved_min, resolved_max, resolved_limit)
        return Response(200, encode_json_bytes(AsyncDbResponse(items=items, count=len(items))), json_headers)

    @app.get("/object/{key}")
    async def get_object_endpoint(key: str) -> Response:
        """Fetch an object payload by key or return HTTP 404 when absent."""
        payload = await resolved_backend.get_object(key)
        if payload is None:
            return Response(404, b"Not Found", text_headers)
        return Response(200, payload, binary_headers)

    @app.put("/object/{key}")
    async def put_object_endpoint(key: FromPath[str], body: RequestBody[bytes] = b"") -> Response:
        """Store an object payload by key and return its persisted byte length."""
        size = await resolved_backend.put_object(key, body)
        return Response(200, encode_json_bytes({"key": key, "size": size}), json_headers)

    @app.get("/redis-get")
    async def redis_get_endpoint() -> Response:
        """Fetch the seeded benchmark cache key or return HTTP 404 when absent."""
        payload = await resolved_backend.get_cache_key("bench:key")
        if payload is None:
            return Response(404, b"Not Found", text_headers)
        return Response(200, payload, text_headers)

    @app.get("/health")
    def health_endpoint() -> Response:
        """Return a lightweight readiness payload."""
        return Response(200, b"ok", text_headers)

    return app


native_data_app: Vertebra = create_native_data_app()
