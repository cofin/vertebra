"""Shared Starlette and FastAPI OpenAPI and AsyncAPI portal route mounting helpers."""

from __future__ import annotations

from typing import Any

from vertebra.framework.openapi import OpenAPIConfig
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "mount_starlette_docs_routes",
    "mount_starlette_health_endpoint",
)


def mount_starlette_health_endpoint(app: Any, health_path: str) -> None:
    """Mount a lightweight JSON health route on a Starlette-compatible ``app`` if not already present."""
    routes = getattr(app, "routes", None)
    if not isinstance(routes, list):
        return
    for existing in routes:
        if getattr(existing, "path", None) == health_path:
            return

    routing_mod: Any = ensure_module("starlette.routing", package="starlette")
    responses_mod: Any = ensure_module("starlette.responses", package="starlette")

    async def _vertebra_health_endpoint(_request: Any) -> Any:
        return responses_mod.Response(
            content=encode_json_bytes({"status": "ok"}),
            media_type="application/json",
        )

    routes.append(
        routing_mod.Route(
            health_path,
            endpoint=_vertebra_health_endpoint,
            methods=["GET"],
            include_in_schema=False,
        )
    )


def mount_starlette_docs_routes(
    app: Any,
    config: OpenAPIConfig | None = None,
) -> dict[str, str]:
    """Mount configured Scalar, Swagger UI, AsyncAPI, Redoc, Elements, and RapiDoc routes onto ``app``."""
    resolved = config or OpenAPIConfig()
    rendered = resolved.render_docs_routes()
    routes = getattr(app, "routes", None)
    if not isinstance(routes, list):
        return rendered

    routing_mod: Any = ensure_module("starlette.routing", package="starlette")
    responses_mod: Any = ensure_module("starlette.responses", package="starlette")
    existing_paths = {getattr(r, "path", None) for r in routes}

    for path, html_body in rendered.items():
        if path in existing_paths:
            continue

        async def _serve_portal(_request: Any, _html: str = html_body) -> Any:
            return responses_mod.HTMLResponse(_html)

        routes.append(
            routing_mod.Route(
                path,
                endpoint=_serve_portal,
                methods=["GET"],
                include_in_schema=False,
            )
        )
    return rendered
