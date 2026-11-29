"""Explicit upstream Litestar A2A mount for applications that own an SDK handler."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import msgspec

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from a2a.server.agent_execution import AgentExecutor
    from a2a.server.request_handlers import RequestHandler
    from a2a.types import AgentCard
    from litestar_mcp.a2a.config import A2AConfig
    from litestar_mcp.a2a.plugin import LitestarA2A

__all__ = ["LitestarA2AMount"]


class LitestarA2AMount(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configure an upstream A2A mount using its protoc-generated AgentCard."""

    agent_card: AgentCard
    request_handler: RequestHandler | AgentExecutor
    config: A2AConfig | None = None

    def build_plugin(self) -> LitestarA2A:
        """Use Litestar's native SSE transport with the application's SDK handler."""
        ensure_module("litestar_mcp", package="litestar-mcp", extra="mcp")
        module = ensure_module("litestar_mcp.a2a.plugin", package="a2a-sdk", extra="a2a")
        return cast("LitestarA2A", module.LitestarA2A(self.agent_card, self.request_handler, self.config))
