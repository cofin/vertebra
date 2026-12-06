"""Shared Starlette and FastAPI OpenAPI and AsyncAPI portal route mounting helpers."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from vertebra.framework.openapi import OpenAPIConfig
from vertebra.utils.module_loader import ensure_module, import_optional

__all__ = ("mount_starlette_docs_routes",)


def mount_starlette_docs_routes(
    app: Any,
    config: OpenAPIConfig | None = None,
    *,
    require_starlette: bool = True,
) -> dict[str, str]:
    """Mount configured Scalar, Swagger UI, AsyncAPI, Redoc, Elements, and RapiDoc routes onto ``app``."""
    resolved = config or OpenAPIConfig()
    rendered = resolved.render_docs_routes()
    routes = getattr(app, "routes", None)
    if not isinstance(routes, list):
        return rendered

    if require_starlette:
        routing_mod: Any = ensure_module("starlette.routing", package="starlette")
        responses_mod: Any = ensure_module("starlette.responses", package="starlette")
    else:
        routing_mod = import_optional("starlette.routing")
        responses_mod = import_optional("starlette.responses")
    existing_paths = {getattr(r, "path", None) for r in routes}

    for path, html_body in rendered.items():
        if path in existing_paths:
            continue

        async def _serve_portal(_request: Any, _html: str = html_body) -> Any:
            if responses_mod is not None and hasattr(responses_mod, "HTMLResponse"):
                return responses_mod.HTMLResponse(_html)
            return _html

        if routing_mod is not None and hasattr(routing_mod, "Route"):
            routes.append(
                routing_mod.Route(
                    path,
                    endpoint=_serve_portal,
                    methods=["GET"],
                    include_in_schema=False,
                )
            )
        else:
            routes.append(
                SimpleNamespace(
                    path=path,
                    endpoint=_serve_portal,
                    methods=["GET"],
                    name=f"_vertebra_docs_{path.strip('/')}",
                )
            )
    return rendered
