"""Unit tests for FallbackModelProvider ContextVar handling and failover isolation."""

import contextvars
import gc
from collections.abc import AsyncIterator, Sequence

import pytest

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers.fallback import _ACTIVE_INDICES, FallbackModelProvider
from vertebra.agent.runtime import ModelDelta


class _StubProvider:
    """Minimal streaming provider yielding one delta or raising a retryable error."""

    def __init__(self, name: str, *, fail_with: Exception | None = None) -> None:
        self.provider_name = name
        self.model = f"{name}-model"
        self._fail_with = fail_with

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        if self._fail_with is not None:
            raise self._fail_with
        yield ModelDelta(event_type="delta", text=self.provider_name)


class _RetryableError(Exception):
    """Exception carrying a retryable HTTP status code."""

    def __init__(self, status_code: int) -> None:
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


async def _stream_once(messages: Sequence[AgentMessage], *, failover: bool) -> tuple[list[str], str, str]:
    primary = _StubProvider("primary", fail_with=_RetryableError(503) if failover else None)
    secondary = _StubProvider("secondary")
    provider = FallbackModelProvider((primary, secondary))
    seen_text: list[str] = []
    observed_replay_key = ""
    async for batch in provider.stream_chat_batches(messages, (), "sys"):
        observed_replay_key = provider.replay_key
        seen_text.extend(delta.text for delta in batch if delta.text)
    return seen_text, observed_replay_key, provider.replay_key


@pytest.mark.parametrize("failover", [False, True], ids=["primary-idx-0", "failover-idx-1"])
async def test_fallback_provider_contextvar_count_invariant_across_1000_instances(failover: bool) -> None:
    """Creating and streaming 1,000 FallbackModelProvider instances uses at most one ContextVar entry."""
    baseline_len = len(contextvars.copy_context())
    messages = (AgentMessage(role="user", content="ping"),)
    expected_provider = "secondary" if failover else "primary"
    expected_replay_prefix = "fallback:1:secondary:secondary-model" if failover else "fallback:0:primary:primary-model"
    expected_after_first = baseline_len + 1 if failover else baseline_len

    for idx in range(1000):
        seen_text, observed_replay_key, final_replay_key = await _stream_once(messages, failover=failover)
        assert seen_text == [expected_provider]
        assert observed_replay_key == expected_replay_prefix
        assert final_replay_key == expected_replay_prefix
        if idx == 0:
            assert len(contextvars.copy_context()) == expected_after_first

    assert len(contextvars.copy_context()) == expected_after_first
    if failover:
        gc.collect()
        await _stream_once(messages, failover=True)
        active_map = _ACTIVE_INDICES.get()
        assert active_map is not None
        assert len(active_map) == 1


async def test_fallback_provider_aclose_clears_active_index() -> None:
    """Closing a failed-over FallbackModelProvider drops its ContextVar entry immediately."""
    messages = (AgentMessage(role="user", content="ping"),)
    provider = FallbackModelProvider(
        (_StubProvider("primary", fail_with=_RetryableError(503)), _StubProvider("secondary"))
    )
    async for _ in provider.stream_chat_batches(messages, (), "sys"):
        pass
    assert provider.model == "secondary-model"
    assert _ACTIVE_INDICES.get() is not None
    await provider.aclose()
    assert _ACTIVE_INDICES.get() is None
    assert provider.model == "primary-model"
