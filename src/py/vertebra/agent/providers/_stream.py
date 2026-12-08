"""Shared batch-flattening stream mixin for model providers."""

from __future__ import annotations

from contextlib import aclosing
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Sequence

    from vertebra.agent.agents import AgentMessage
    from vertebra.agent.core.context import AgentContext
    from vertebra.agent.core.schema import Tool
    from vertebra.agent.runtime import ModelDelta

__all__ = ("BatchStreamMixin",)


class BatchStreamMixin:
    """Flatten a provider's batched delta stream into individual deltas."""

    __slots__ = ()

    if TYPE_CHECKING:

        def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncGenerator[Sequence[ModelDelta]]: ...

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream individual deltas by flattening ``stream_chat_batches``."""
        batches = self.stream_chat_batches(messages, tools, system_instruction, context=context)
        async with aclosing(batches):
            async for batch in batches:
                for delta in batch:
                    yield delta
