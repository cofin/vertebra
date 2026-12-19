"""Shared batch-flattening stream mixin for model providers."""

from contextlib import aclosing
from typing import TYPE_CHECKING, Any, Self, cast

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Sequence
    from types import TracebackType

    from vertebra.agent.agents import AgentMessage
    from vertebra.agent.core.context import AgentContext
    from vertebra.agent.core.schema import Tool
    from vertebra.agent.providers.types import ServiceTier
    from vertebra.agent.runtime import GenerationOptions, ModelDelta

__all__ = ("BatchStreamMixin",)


class BatchStreamMixin:
    """Flatten a provider's batched delta stream into individual deltas."""

    __slots__ = ()

    if TYPE_CHECKING:

        def stream_chat_batches(
            self,
            messages: "Sequence[AgentMessage]",
            tools: "Sequence[Tool]",
            system_instruction: str,
            *,
            context: "AgentContext | None" = None,
        ) -> "AsyncGenerator[Sequence[ModelDelta]]": ...

    async def stream_chat(
        self,
        messages: "Sequence[AgentMessage]",
        tools: "Sequence[Tool]",
        system_instruction: str,
        *,
        context: "AgentContext | None" = None,
        generation_options: "GenerationOptions | None" = None,
        service_tier: "ServiceTier | None" = None,
    ) -> "AsyncIterator[ModelDelta]":
        """Stream individual deltas by flattening ``stream_chat_batches``."""
        if generation_options is not None and service_tier is not None:
            batches = cast("Any", self.stream_chat_batches)(
                messages,
                tools,
                system_instruction,
                context=context,
                generation_options=generation_options,
                service_tier=service_tier,
            )
        elif generation_options is not None:
            batches = cast("Any", self.stream_chat_batches)(
                messages,
                tools,
                system_instruction,
                context=context,
                generation_options=generation_options,
            )
        elif service_tier is not None:
            batches = cast("Any", self.stream_chat_batches)(
                messages,
                tools,
                system_instruction,
                context=context,
                service_tier=service_tier,
            )
        else:
            batches = self.stream_chat_batches(messages, tools, system_instruction, context=context)
        async with aclosing(batches):
            async for batch in batches:
                for delta in batch:
                    yield delta

    async def aclose(self) -> None:
        """Release any underlying provider resources."""

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return this provider."""
        return self

    async def __aexit__(
        self,
        exc_type: "type[BaseException] | None",
        exc: "BaseException | None",
        tb: "TracebackType | None",
    ) -> None:
        """Close the provider when exiting the async context manager."""
        await self.aclose()
