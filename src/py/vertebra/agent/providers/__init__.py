"""Model provider adapters on the native provider stream."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.agent._lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.providers.anthropic import AnthropicProvider
    from vertebra.agent.providers.bedrock import AwsCredentials, BedrockProvider
    from vertebra.agent.providers.chat import OpenAICompatibleProvider, OpenRouterProvider
    from vertebra.agent.providers.google import GoogleGenAIProvider
    from vertebra.agent.providers.ollama import OllamaProvider
    from vertebra.agent.providers.responses import AzureOpenAIProvider, OpenAIProvider

__all__ = (
    "AnthropicProvider",
    "AwsCredentials",
    "AzureOpenAIProvider",
    "BedrockProvider",
    "GoogleGenAIProvider",
    "OllamaProvider",
    "OpenAICompatibleProvider",
    "OpenAIProvider",
    "OpenRouterProvider",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AnthropicProvider": ("vertebra.agent.providers.anthropic", "AnthropicProvider"),
    "AwsCredentials": ("vertebra.agent.providers.bedrock", "AwsCredentials"),
    "AzureOpenAIProvider": ("vertebra.agent.providers.responses", "AzureOpenAIProvider"),
    "BedrockProvider": ("vertebra.agent.providers.bedrock", "BedrockProvider"),
    "GoogleGenAIProvider": ("vertebra.agent.providers.google", "GoogleGenAIProvider"),
    "OllamaProvider": ("vertebra.agent.providers.ollama", "OllamaProvider"),
    "OpenAICompatibleProvider": ("vertebra.agent.providers.chat", "OpenAICompatibleProvider"),
    "OpenAIProvider": ("vertebra.agent.providers.responses", "OpenAIProvider"),
    "OpenRouterProvider": ("vertebra.agent.providers.chat", "OpenRouterProvider"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
