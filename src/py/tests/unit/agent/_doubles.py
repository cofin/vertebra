"""Shared test doubles for agent runtime, confirmation, and controller unit tests."""

from collections.abc import AsyncIterator, Sequence

from vertebra.agent import (
    AgentContext,
    AgentMessage,
    ModelDelta,
    Tool,
)
from vertebra.agent.runtime import ModelProvider


class DummyMockModel(ModelProvider):
    """Deterministic scriptable model provider for testing turns and streaming."""

    def __init__(self, responses: Sequence[ModelDelta | list[ModelDelta]]) -> None:
        self.responses: list[ModelDelta | list[ModelDelta]] = list(responses)
        self.call_count: int = 0

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str = "",
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Yield scripted delta responses sequentially."""
        if not self.responses:
            yield ModelDelta(event_type="delta", text="Default response")
            return

        idx = min(self.call_count, len(self.responses) - 1)
        self.call_count += 1
        item = self.responses[idx]

        if isinstance(item, list):
            for delta in item:
                yield delta
        else:
            yield item
