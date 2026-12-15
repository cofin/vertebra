"""Shared native MCP route dispatcher and stateless request helpers."""

import inspect
from typing import Any

from tests.unit.agent.mcp._doubles import _stateless_request
from vertebra._vertebra import Request
from vertebra.agent.plugin import AgentPlugin
from vertebra.framework import Vertebra
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.routing.paths import RouterTable
from vertebra.utils.serializers import encode_json_bytes


class NativeRoutes:
    """Dispatch the registered native handler with a real native Request."""

    def __init__(self, plugin: AgentPlugin, *, app: Vertebra | None = None) -> None:
        if app is None:
            app = Vertebra()
            plugin.mount_native(app)
        self.app = app
        self.table = RouterTable()
        for entry in app.handler_index.values():
            self.table.add_route(entry.method, entry.path, app._handlers[entry.handler_id], handler_id=entry.handler_id)

    async def request(
        self, method: str, path: str, headers: dict[str, str] | list[tuple[str, str]] | None = None, body: bytes = b""
    ) -> tuple[int, dict[str, str], bytes]:
        entry = self.table.match(method, path)
        if entry is None:
            return 404, {}, b""
        pairs = headers if isinstance(headers, list) else list((headers or {}).items())
        request = Request.from_parts(method, path, body, handler_id=entry.handler_id, headers=pairs)
        result = compile_handler_spec(entry.handler).invoker(request)
        if inspect.isawaitable(result):
            result = await result
        if isinstance(result, dict):
            return 200, {"content-type": "application/json"}, encode_json_bytes(result)
        status, response_headers, content = result
        assert isinstance(content, bytes)
        return status, {key.lower(): value for key, value in response_headers.items()}, content


def stateless(method: str, params: dict[str, Any] | None = None, /, **headers: str) -> tuple[dict[str, str], bytes]:
    """Build a stateless JSON-RPC request with JSON content type and optional header overrides."""
    base_headers, body = _stateless_request(method, params=params)
    return {**base_headers, "Content-Type": "application/json", **headers}, body
