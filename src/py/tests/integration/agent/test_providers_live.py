"""Opt-in smoke coverage for configured model endpoints."""

import os
from contextlib import aclosing

import pytest

from vertebra.agent import Agent, AgentRuntime, TurnRequest
from vertebra.agent.core import TurnBudget
from vertebra.agent.providers import (
    AnthropicProvider,
    AzureOpenAIProvider,
    BedrockProvider,
    GoogleGenAIProvider,
    OllamaProvider,
    OpenAICompatibleProvider,
    OpenAIProvider,
    OpenRouterProvider,
)


@pytest.mark.live_cloud
@pytest.mark.parametrize(
    "endpoint",
    [
        "anthropic",
        "azure",
        "bedrock",
        "deepseek",
        "gemini",
        "groq",
        "mistral",
        "ollama",
        "openai",
        "openrouter",
        "vertex",
        "vllm",
        "xai",
    ],
)
async def test_live_provider(endpoint: str) -> None:
    """Require one completed streamed turn on an explicitly selected real model."""
    variable = f"VERTEBRA_LIVE_{endpoint.upper()}_MODEL"
    if not (model := os.getenv(variable)):
        pytest.skip(f"Set {variable} to enable this provider smoke test")

    provider: (
        AnthropicProvider
        | AzureOpenAIProvider
        | BedrockProvider
        | GoogleGenAIProvider
        | OllamaProvider
        | OpenAICompatibleProvider
        | OpenAIProvider
    )
    match endpoint:
        case "anthropic":
            provider = AnthropicProvider(model)
        case "azure":
            provider = AzureOpenAIProvider(model)
        case "bedrock":
            provider = BedrockProvider(model)
        case "gemini" | "vertex":
            provider = GoogleGenAIProvider(model, vertexai=endpoint == "vertex")
        case "ollama":
            provider = OllamaProvider(model, base_url=os.getenv("OLLAMA_HOST", "http://localhost:11434"))
        case "openai":
            provider = OpenAIProvider(model)
        case "openrouter":
            provider = OpenRouterProvider(model)
        case "deepseek" | "groq" | "mistral" | "vllm" | "xai":
            provider = OpenAICompatibleProvider(model, profile=endpoint)
        case _:
            pytest.fail(f"Unknown provider smoke-test endpoint {endpoint}")

    async with aclosing(provider):
        runtime = AgentRuntime(agent=Agent(name="smoke"), model_provider=provider)
        result = await runtime.run_turn(
            TurnRequest(prompt="Reply with the single word Ready.", budget=TurnBudget(timeout_seconds=90))
        )

    assert result.status == "completed"
    assert "ready" in result.text.casefold()
