"""Vertebra Native data, cache, and object-storage benchmark application.

Exposes standardized TechEmpower and object-storage endpoints over Vertebra's
native ``Vertebra`` router backed by the shared ``DataBackend``.
"""

import asyncio
import contextlib
import logging
import os
import threading
import weakref
from typing import Protocol, cast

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
from tools.benchmarks.apps.db.core import WorldDriver, aclose_loop_resources
from vertebra._vertebra import RawJsonResponse, Response
from vertebra.framework.app import Vertebra
from vertebra.framework.params import FromPath, RequestBody
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

__all__ = ("create_native_data_app", "native_data_app")

logger = logging.getLogger(__name__)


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
    aux_clients = _AuxiliaryClients(resolved_backend)
    app = Vertebra()

    @app.on_startup
    async def _verify_and_seed_startup() -> None:
        """Enforce strict free-threading, verify active loop class, and seed benchmark fixtures."""
        assert_free_threaded_runtime(strict=resolved_backend.config.strict_free_threading)
        loop_name = _assert_expected_loop(asyncio.get_running_loop())
        logger.info("native_data_app active event loop: %s", loop_name)
        await resolved_backend.seed_bench_fixtures()

    @app.on_shutdown
    async def _close_backend() -> None:
        """Release pooled database connections, HTTP clients, brokers, and object stores on shutdown."""
        await aux_clients.aclose_all()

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

    @app.get("/async-db-json")
    async def async_db_json_endpoint(
        min: str | None = None,
        max: str | None = None,
        min_price: str | None = None,
        max_price: str | None = None,
        limit: str | None = None,
    ) -> RawJsonResponse | Response:
        """Query filtered catalog items directly via native ``fetch_json_bytes``."""
        resolved_min, resolved_max, resolved_limit = parse_async_db_params(
            min_value=min,
            max_value=max,
            min_price=min_price,
            max_price=max_price,
            limit=limit,
        )
        raw = await resolved_backend.query_items_json_bytes(resolved_min, resolved_max, resolved_limit)
        if server_header:
            return Response(200, bytes(raw.body), json_headers)
        return raw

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

    _register_auxiliary_routes(app, resolved_backend, aux_clients, json_headers, text_headers)
    return app


class _HttpResponseProtocol(Protocol):
    """Minimal response surface returned by ``httpx2.AsyncClient.get``."""

    status_code: int
    content: bytes


class _HttpClientProtocol(Protocol):
    """Minimal async HTTP client surface used by ``/httpx-get``."""

    async def get(self, url: str) -> _HttpResponseProtocol:
        """Send an HTTP GET request to ``url``."""
        ...

    async def aclose(self) -> None:
        """Close the client's underlying connection pool."""
        ...


class _AuxiliaryClients:
    """Thread-safe cache and loop-aware teardown for auxiliary benchmark clients."""

    __slots__ = ("_asyncpg_driver", "_backend", "_httpx_clients", "_lock")

    def __init__(self, backend: DataBackend) -> None:
        self._backend = backend
        self._lock = threading.Lock()
        self._httpx_clients: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _HttpClientProtocol] = (
            weakref.WeakKeyDictionary()
        )
        self._asyncpg_driver: WorldDriver | None = None

    def ensure_httpx_client(self, loop: asyncio.AbstractEventLoop) -> _HttpClientProtocol:
        """Return the ``httpx2.AsyncClient`` bound to ``loop``, creating it on first use."""
        with self._lock:
            client = self._httpx_clients.get(loop)
            if client is None:
                httpx_mod = ensure_module("httpx2")
                logging.getLogger("httpx2").setLevel(logging.WARNING)
                logging.getLogger("httpcore2").setLevel(logging.WARNING)
                limits = httpx_mod.Limits(max_connections=128, max_keepalive_connections=128)
                client = cast("_HttpClientProtocol", httpx_mod.AsyncClient(trust_env=False, limits=limits))
                self._httpx_clients[loop] = client
            return client

    def ensure_asyncpg_driver(self) -> WorldDriver:
        """Return the shared ``AsyncpgWorldDriver``, creating it on first use."""
        with self._lock:
            if self._asyncpg_driver is None:
                pg_mod = ensure_module("tools.benchmarks.apps.db.postgres")
                self._asyncpg_driver = cast(
                    "WorldDriver",
                    pg_mod.AsyncpgWorldDriver(self._backend.config, pool_size=self._backend.pool_size),
                )
            return self._asyncpg_driver

    async def aclose_all(self) -> None:
        """Close auxiliary clients, the ``asyncpg`` driver, and the backing ``DataBackend``.

        Uses ``AsyncExitStack`` so a failure or cancellation in one step never skips
        closing the remaining resources.
        """
        current_loop = asyncio.get_running_loop()
        with self._lock:
            clients = list(self._httpx_clients.items())
            self._httpx_clients.clear()
            asyncpg_driver = self._asyncpg_driver
            self._asyncpg_driver = None
        async with contextlib.AsyncExitStack() as stack:
            stack.push_async_callback(self._backend.aclose)
            if asyncpg_driver is not None:
                stack.push_async_callback(asyncpg_driver.aclose)
            stack.push_async_callback(
                aclose_loop_resources,
                clients,
                self._close_httpx_client,
                current_loop=current_loop,
                label="httpx2.AsyncClient",
            )

    @staticmethod
    async def _close_httpx_client(client: _HttpClientProtocol) -> None:
        await client.aclose()


def _register_auxiliary_routes(
    app: Vertebra,
    backend: DataBackend,
    aux_clients: _AuxiliaryClients,
    json_headers: list[tuple[str, str]],
    text_headers: list[tuple[str, str]],
) -> None:
    """Register ``/httpx-get``, ``/asyncpg-get``, and ``/health`` on ``app``."""
    upstream_url = os.environ.get("VTB_BENCH_UPSTREAM_URL", "").strip()

    @app.get("/httpx-get")
    async def httpx_get_endpoint() -> Response:
        """Perform an outbound GET against ``VTB_BENCH_UPSTREAM_URL`` using ``httpx2``."""
        if not upstream_url:
            return Response(503, b"VTB_BENCH_UPSTREAM_URL is not configured", text_headers)
        client = aux_clients.ensure_httpx_client(asyncio.get_running_loop())
        upstream_response = await client.get(upstream_url)
        return Response(upstream_response.status_code, bytes(upstream_response.content), text_headers)

    @app.get("/asyncpg-get")
    async def asyncpg_get_endpoint() -> Response:
        """Fetch a single random World row directly through ``asyncpg``."""
        if not backend.config.db_dsn:
            return Response(503, b"VTB_BENCH_DB_DSN is not configured", text_headers)
        row = await aux_clients.ensure_asyncpg_driver().fetch_world_async(backend.next_world_id())
        return Response(200, encode_json_bytes(row), json_headers)

    @app.get("/health")
    async def health_endpoint() -> Response:
        """Return a lightweight JSON readiness payload reporting the verified active event loop."""
        loop_name = _assert_expected_loop(asyncio.get_running_loop())
        return Response(200, encode_json_bytes({"status": "ok", "loop": loop_name}), json_headers)


def _assert_expected_loop(loop: asyncio.AbstractEventLoop) -> str:
    """Verify ``loop`` matches ``VERTEBRA_LOOP`` when explicitly pinned and return its qualified name.

    ``module:factory`` selectors match when the running loop's module equals or sits
    under the factory module prefix. Named backend selectors match the running loop's
    top-level module name (consistent with built-in ``_LOOP_BACKEND_SPECS`` entries).

    Args:
        loop: Running asyncio event loop.

    Returns:
        Qualified module and class name of ``loop``.

    Raises:
        RuntimeError: When an explicit ``VERTEBRA_LOOP`` resolved to a different loop module.
    """
    raw = os.environ.get("VERTEBRA_LOOP", "").strip()
    lowered = raw.lower()
    loop_type = type(loop)
    loop_module = loop_type.__module__
    loop_name = f"{loop_module}.{loop_type.__qualname__}"
    if not lowered or lowered == "auto":
        return loop_name
    if ":" in raw:
        expected_module = raw.split(":", 1)[0].strip()
        matched = bool(expected_module) and (
            loop_module == expected_module or loop_module.startswith(f"{expected_module}.")
        )
    else:
        matched = loop_module.split(".", 1)[0].lower() == lowered
    if not matched:
        msg = f"Expected event loop matching VERTEBRA_LOOP={raw!r}, got {loop_name}"
        raise RuntimeError(msg)
    return loop_name


def _build_headers(content_type: str, server_header: str) -> list[tuple[str, str]]:
    """Build response header pairs with an optional ``Server`` header."""
    headers: list[tuple[str, str]] = [("content-type", content_type)]
    if server_header:
        headers.append(("server", server_header))
    return headers


native_data_app: Vertebra = create_native_data_app()
