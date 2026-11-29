"""Model provider adapters on the native provider stream."""

from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.agent.providers.anthropic import AnthropicProvider
    from vertebra.agent.providers.bedrock import AwsCredentials, BedrockProvider
    from vertebra.agent.providers.chat import OpenAICompatibleProvider, OpenRouterProvider
    from vertebra.agent.providers.ollama import OllamaProvider
    from vertebra.agent.providers.responses import AzureOpenAIProvider, OpenAIProvider

__all__ = (
    "AnthropicProvider",
    "AwsCredentials",
    "AzureOpenAIProvider",
    "BedrockProvider",
    "OllamaProvider",
    "OpenAICompatibleProvider",
    "OpenAIProvider",
    "OpenRouterProvider",
)

_EXPORT_MODULES = {
    "AnthropicProvider": "anthropic",
    "AwsCredentials": "bedrock",
    "AzureOpenAIProvider": "responses",
    "BedrockProvider": "bedrock",
    "OllamaProvider": "ollama",
    "OpenAICompatibleProvider": "chat",
    "OpenAIProvider": "responses",
    "OpenRouterProvider": "chat",
}


def __getattr__(name: str) -> Any:
    """Load the selected adapter when an application first refers to it."""
    if name not in _EXPORT_MODULES:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = ensure_module(f"{__name__}.{_EXPORT_MODULES[name]}")
    value = getattr(module, name)
    globals()[name] = value
    return value
