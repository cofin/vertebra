"""Manifest generation for route-driven frontend codegen across HTTP and WebSocket routes."""

from typing import TYPE_CHECKING, Any

from vertebra.build.codegen._emitter import allocate_safe_ts_identifier
from vertebra.build.codegen._ir import UnknownType
from vertebra.build.codegen.metadata import normalize_components, visible_parameters
from vertebra.utils.serializers import format_json

if TYPE_CHECKING:
    from collections.abc import Iterable

    from vertebra.build.codegen.metadata import RouteMetadata

__all__ = ("ManifestGenerator",)


class ManifestGenerator:
    """Generate a JSON manifest from collected HTTP and WebSocket routes."""

    def generate(self, routes: "Iterable[RouteMetadata]") -> str:
        """Render the version 2 route manifest as formatted JSON."""
        visible_routes = [route for route in routes if route.include_in_schema or route.codegen_opt_in]
        normalized_routes = normalize_components(visible_routes)
        route_entries: dict[str, dict[str, Any]] = {}
        ws_entries: dict[str, dict[str, Any]] = {}
        used_safe_ids: set[str] = set()
        for route in sorted(normalized_routes, key=lambda r: r.operation_id):
            if route.operation_id in route_entries:
                msg = f"Duplicate manifest operation key {route.operation_id!r}"
                raise ValueError(msg)
            safe_id = allocate_safe_ts_identifier(route.operation_id, used_safe_ids)
            parameters = [
                {
                    "location": res.location,
                    "name": res.external_name,
                    "required": res.required,
                }
                for res in visible_parameters(route)
            ]
            entry: dict[str, Any] = {
                "handlerName": route.handler_name,
                "method": route.method,
                "parameters": parameters,
                "paramsSchema": f"{safe_id}Params",
                "procedureId": route.operation_id,
                "protocol": route.protocol,
                "responseSchema": f"{safe_id}Response",
                "route": route.path,
            }
            if route.component is not None:
                entry["component"] = route.component
            if route.channel_key is not None:
                entry["channelKey"] = route.channel_key
            if route.receive_schema is not None and not isinstance(route.receive_schema, UnknownType):
                entry["receiveSchema"] = route.receive_schema.to_typescript()
            if route.send_schema is not None and not isinstance(route.send_schema, UnknownType):
                entry["sendSchema"] = route.send_schema.to_typescript()
            if route.protocol == "websocket":
                ws_key = route.channel_key or route.operation_id
                if ws_key in ws_entries:
                    msg = f"Duplicate manifest WebSocket channel key {ws_key!r}"
                    raise ValueError(msg)
                ws_entries[ws_key] = entry
            route_entries[route.operation_id] = entry
        payload: dict[str, Any] = {"routes": route_entries, "version": 2}
        if ws_entries:
            payload["websocketRoutes"] = ws_entries
        return format_json(payload, indent=2)
