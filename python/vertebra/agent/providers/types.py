"""Shared model provider capabilities, service tiers, and multimodal content parts."""

from typing import Literal

import msgspec

__all__ = (
    "BinaryPart",
    "ContentPart",
    "FileUriPart",
    "ModelCapabilities",
    "ServiceTier",
    "TextPart",
)

type ServiceTier = Literal["standard", "flex", "priority", "deferred"]


class TextPart(msgspec.Struct, tag_field="type", tag="text", frozen=True, gc=False, kw_only=True):
    """Plain text content segment inside a multimodal ``AgentMessage``."""

    text: str
    """Text payload carried by this content part."""
    cache_control: Literal["ephemeral"] | None = None
    """Optional prompt caching directive attached to this text segment."""


class BinaryPart(msgspec.Struct, tag_field="type", tag="binary", frozen=True, gc=False, kw_only=True):
    """Inline binary attachment inside a multimodal ``AgentMessage``."""

    data: bytes
    """Raw binary bytes for the attachment."""
    mime_type: str
    """Non-empty MIME media type describing ``data``."""
    filename: str | None = None
    """Optional original filename associated with the binary payload."""

    def __post_init__(self) -> None:
        """Validate that ``mime_type`` is non-blank."""
        if not self.mime_type.strip():
            raise ValueError("BinaryPart.mime_type must not be blank")


class FileUriPart(msgspec.Struct, tag_field="type", tag="file_uri", frozen=True, gc=False, kw_only=True):
    """External or uploaded file URI reference inside a multimodal ``AgentMessage``."""

    uri: str
    """Non-empty resource URI pointing to the external file."""
    mime_type: str | None = None
    """Optional MIME media type hint for the referenced file."""
    filename: str | None = None
    """Optional display filename for the referenced file."""

    def __post_init__(self) -> None:
        """Validate that ``uri`` is non-blank."""
        if not self.uri.strip():
            raise ValueError("FileUriPart.uri must not be blank")


type ContentPart = TextPart | BinaryPart | FileUriPart


class ModelCapabilities(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Declared wire and runtime capabilities for a model provider endpoint."""

    supports_streaming: bool = True
    """Whether the provider supports incremental response streaming."""
    supports_tools: bool = True
    """Whether the provider supports tool/function declarations and calls."""
    supports_multimodal: bool = False
    """Whether the provider accepts binary or file URI content parts."""
    supports_structured_output: bool = False
    """Whether the provider enforces JSON Schema structured output responses."""
    supports_thinking: bool = False
    """Whether the provider emits reasoning or thinking trace deltas."""
    supports_prompt_caching: bool = False
    """Whether the provider honors prompt cache keys and cache-control markers."""
    supported_service_tiers: tuple[ServiceTier, ...] = ("standard",)
    """Service tiers accepted by this provider."""
    max_context_tokens: int | None = None
    """Maximum input context window in tokens when known."""
    max_output_tokens: int | None = None
    """Maximum output generation limit in tokens when known."""
