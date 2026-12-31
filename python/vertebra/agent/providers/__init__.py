"""Model provider adapters on the native provider stream."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.providers.anthropic import AnthropicProvider
    from vertebra.agent.providers.bedrock import AWSCredentials, BedrockProvider
    from vertebra.agent.providers.chat import OpenAICompatibleProvider, OpenRouterProvider
    from vertebra.agent.providers.fallback import FallbackModelProvider
    from vertebra.agent.providers.google import GoogleGenAIProvider
    from vertebra.agent.providers.ollama import OllamaProvider
    from vertebra.agent.providers.responses import AzureOpenAIProvider, OpenAIProvider
    from vertebra.agent.providers.types import (
        BinaryPart,
        ContentPart,
        FileUriPart,
        ModelCapabilities,
        ServiceTier,
        TextPart,
    )
    from vertebra.agent.runtime import GenerationOptions

__all__ = (
    "AWSCredentials",
    "AnthropicProvider",
    "AzureOpenAIProvider",
    "BedrockProvider",
    "BinaryPart",
    "ContentPart",
    "FallbackModelProvider",
    "FileUriPart",
    "GenerationOptions",
    "GoogleGenAIProvider",
    "ModelCapabilities",
    "OllamaProvider",
    "OpenAICompatibleProvider",
    "OpenAIProvider",
    "OpenRouterProvider",
    "ServiceTier",
    "TextPart",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AWSCredentials": ("vertebra.agent.providers.bedrock", "AWSCredentials"),
    "AnthropicProvider": ("vertebra.agent.providers.anthropic", "AnthropicProvider"),
    "AzureOpenAIProvider": ("vertebra.agent.providers.responses", "AzureOpenAIProvider"),
    "BedrockProvider": ("vertebra.agent.providers.bedrock", "BedrockProvider"),
    "BinaryPart": ("vertebra.agent.providers.types", "BinaryPart"),
    "ContentPart": ("vertebra.agent.providers.types", "ContentPart"),
    "FallbackModelProvider": ("vertebra.agent.providers.fallback", "FallbackModelProvider"),
    "FileUriPart": ("vertebra.agent.providers.types", "FileUriPart"),
    "GenerationOptions": ("vertebra.agent.runtime", "GenerationOptions"),
    "GoogleGenAIProvider": ("vertebra.agent.providers.google", "GoogleGenAIProvider"),
    "ModelCapabilities": ("vertebra.agent.providers.types", "ModelCapabilities"),
    "OllamaProvider": ("vertebra.agent.providers.ollama", "OllamaProvider"),
    "OpenAICompatibleProvider": ("vertebra.agent.providers.chat", "OpenAICompatibleProvider"),
    "OpenAIProvider": ("vertebra.agent.providers.responses", "OpenAIProvider"),
    "OpenRouterProvider": ("vertebra.agent.providers.chat", "OpenRouterProvider"),
    "ServiceTier": ("vertebra.agent.providers.types", "ServiceTier"),
    "TextPart": ("vertebra.agent.providers.types", "TextPart"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
