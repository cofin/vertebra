"""Anthropic provider header protection, keyless custom endpoint, and transport limit tests."""

from typing import Any

import pytest

from vertebra.agent.agents import AgentMessage
from vertebra.agent.providers.anthropic import AnthropicProvider


class _FakeSummary:
    usage = (3, 2, 0, 0, None)
    cost_usd = None
    complete = True
    finish_reason = "end_turn"
    response_model = "claude-sonnet"
    tool_calls: list[Any] = []
    replay = None
    continuation_token = None


class _FakeBatch:
    def __init__(self) -> None:
        self.deltas = [("delta", "ok")]
        self.first = True
        self.summary = _FakeSummary()


class _FakeStream:
    def __init__(self) -> None:
        self.closed = False

    async def next_batch(self) -> _FakeBatch:
        return _FakeBatch()

    def close(self) -> None:
        self.closed = True


class _CapturingClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def provider_stream(self, url: str, **kwargs: Any) -> _FakeStream:
        self.calls.append({"url": url, **kwargs})
        return _FakeStream()

    def close(self) -> None:
        self.closed = True


async def test_anthropic_headers_are_validated_copied_and_protected() -> None:
    """Copy beta/extra headers, omit beta by default, reject reserved/invalid values without echoing them."""
    secret_val = "TOP_SECRET_HEADER_VALUE_42"
    with pytest.raises(ValueError) as bare_err:
        AnthropicProvider("claude", api_key="k", anthropic_beta="prompt-caching-2024-07-31")
    assert "prompt-caching" not in str(bare_err.value)

    for bad_beta in ([""], ["   "], ["a,b"], ["bad\r\nheader"]):
        with pytest.raises(ValueError) as beta_err:
            AnthropicProvider("claude", api_key="k", anthropic_beta=bad_beta)
        assert "bad" not in str(beta_err.value)

    for reserved in ("Host", "X-API-Key", "Anthropic-Version", "Anthropic-Beta", "Authorization", "Content-Type"):
        with pytest.raises(ValueError) as res_err:
            AnthropicProvider("claude", api_key="k", extra_headers={reserved: secret_val})
        assert secret_val not in str(res_err.value)

    with pytest.raises(ValueError) as dup_err:
        AnthropicProvider("claude", api_key="k", extra_headers={"X-Trace": secret_val, "x-trace": "other"})
    assert secret_val not in str(dup_err.value)

    with pytest.raises(ValueError) as crlf_err:
        AnthropicProvider("claude", api_key="k", extra_headers={"X-Custom": f"{secret_val}\r\nX-Injected: 1"})
    assert secret_val not in str(crlf_err.value)

    with pytest.raises(ValueError):
        AnthropicProvider("claude", api_key="k", extra_headers={"Bad Header": "ok"})

    betas = ["beta-one", "beta-two", "beta-one"]
    extras = {"X-Tenant": "acme"}
    client = _CapturingClient()
    async with AnthropicProvider(
        "claude",
        base_url="http://127.0.0.1:9999/v1",
        anthropic_beta=betas,
        extra_headers=extras,
        client=client,  # type: ignore[arg-type]
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=3.0,
        max_hops=4,
    ) as provider:
        betas.append("mutated-beta")
        extras["X-Tenant"] = "mutated"

        with pytest.raises(ValueError, match="tool_call_id"):
            [
                b
                async for b in provider.stream_chat_batches(
                    (AgentMessage(role="tool", tool_call_id="  ", content="x"),), (), ""
                )
            ]
        assert client.calls == []

        batches = [b async for b in provider.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
        assert batches
        assert len(client.calls) == 1
        call = client.calls[0]
        assert call["headers"]["anthropic-beta"] == "beta-one,beta-two"
        assert call["headers"]["X-Tenant"] == "acme"
        assert "x-api-key" not in call["headers"]
        assert call["max_frame_bytes"] == 4096
        assert call["max_buffered_bytes"] == 8192
        assert call["timeout_s"] == 3.0

    default_client = _CapturingClient()
    default_provider = AnthropicProvider("claude", base_url="http://127.0.0.1:9999/v1", client=default_client)  # type: ignore[arg-type]
    [b async for b in default_provider.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
    assert "anthropic-beta" not in default_client.calls[0]["headers"]
