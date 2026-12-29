"""RSGI v1.6 TechEmpower data, cache, and object-storage benchmark application.

Exports both a raw RSGI v1.6 callable for Granian baselines and a ``Vertebra``
application mounting the RSGI callable at ``/``.
"""

from collections.abc import Awaitable, Callable
from typing import Any

from tools.benchmarks.apps._data_backend import (
    DataBackend,
    assert_free_threaded_runtime,
    build_http_headers_map,
    dispatch_http_async,
    get_default_backend,
)
from vertebra.framework.app import Vertebra

__all__ = (
    "create_rsgi_data_app",
    "create_vertebra_rsgi_app",
    "rsgi_app",
    "vertebra_rsgi_app",
)


async def _read_rsgi_body(protocol: Any) -> bytes:
    """Collect the complete RSGI request body."""
    return bytes(await protocol())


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
    headers_by_type = build_http_headers_map(resolved_backend.config.server_header.strip())

    async def _rsgi_data_app(scope: Any, protocol: Any) -> None:
        """Dispatch RSGI HTTP requests to ``DataBackend`` operations."""
        if getattr(scope, "proto", "http") != "http":
            return

        response = await dispatch_http_async(
            resolved_backend,
            str(scope.path),
            str(getattr(scope, "method", "GET")),
            str(getattr(scope, "query_string", "") or ""),
            lambda: _read_rsgi_body(protocol),
        )
        protocol.response_bytes(response.status, headers_by_type[response.media_type], response.body)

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
