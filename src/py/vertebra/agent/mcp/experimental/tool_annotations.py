"""Pinned tool action and result trust metadata, projected only for opted-in peers."""

import inspect
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Literal

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.mcp.extensions import ExtensionBinding

ACTION_METADATA_EXTENSION = "io.modelcontextprotocol/action-metadata"
TRUST_ANNOTATIONS_EXTENSION = "io.modelcontextprotocol/trust-annotations"
TOOL_ANNOTATIONS_REVISION = "fecace78a9552f70ba735d750fc3c4b190e20429"
_SOURCE = (
    "https://github.com/modelcontextprotocol/experimental-ext-tool-annotations/blob/"
    f"{TOOL_ANNOTATIONS_REVISION}/specification/draft"
)


class EvidenceReference(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Point to application-owned evidence without resolving its locator."""

    type: str
    digest: str
    canonicalization: str
    schema: str | None = None
    ref: str | None = None

    def __post_init__(self) -> None:
        """Require the three fields needed to verify evidence independently."""
        if not (self.type and self.digest and self.canonicalization):
            msg = "Evidence requires a type, digest, and canonicalization"
            raise ValueError(msg)


class TrustAnnotation(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True, rename="camel"):
    """Classify returned data with optional security labels and evidence."""

    sensitive: bool | None = None
    untrusted: bool | None = None
    evidence_ref: EvidenceReference | None = None


class ActionMetadata(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True, rename="camel"):
    """Describe declared tool behavior without modifying runtime approval."""

    input_metadata: dict[str, str] | None = None
    return_metadata: dict[str, str] | None = None
    outcome: Literal["benign", "consequential", "irreversible"] | None = None
    requires_review: bool | None = None


type ResultClassifier = Callable[
    [Mapping[str, Any], AgentContext],
    TrustAnnotation | None | Awaitable[TrustAnnotation | None],
]


class ActionMetadataBinding:
    """Attach static operator-supplied metadata to matching tool definitions."""

    def __init__(self, tools: Mapping[str, ActionMetadata]) -> None:
        if not tools:
            msg = "Action Metadata requires explicitly annotated tools"
            raise ValueError(msg)
        self._tools: dict[str, dict[str, Any]] = {
            name: msgspec.to_builtins(metadata) for name, metadata in tools.items()
        }

    def binding(self) -> ExtensionBinding:
        """Register the projection for negotiated clients."""
        return ExtensionBinding(
            identifier=ACTION_METADATA_EXTENSION,
            revision=TOOL_ANNOTATIONS_REVISION,
            source=f"{_SOURCE}/action-metadata.mdx",
            project_tool=self._project,
            experimental=True,
        )

    def _project(self, tool: dict[str, Any], context: AgentContext) -> dict[str, Any]:
        metadata = self._tools.get(tool["name"])
        if metadata:
            return {
                **tool,
                "annotations": {**(tool.get("annotations") or {}), ACTION_METADATA_EXTENSION: metadata},
            }
        return tool


class TrustAnnotationsBinding:
    """Classify tool results using application-owned callables."""

    def __init__(self, tools: Mapping[str, ResultClassifier]) -> None:
        if not tools or not all(callable(classifier) for classifier in tools.values()):
            msg = "Trust Annotations requires an implemented result classifier"
            raise ValueError(msg)
        self._tools = dict(tools)

    def binding(self) -> ExtensionBinding:
        """Attach classification only to opted-in tool calls."""
        return ExtensionBinding(
            identifier=TRUST_ANNOTATIONS_EXTENSION,
            revision=TOOL_ANNOTATIONS_REVISION,
            source=f"{_SOURCE}/trust-annotations.mdx",
            project_tool_result=self._project,
            experimental=True,
        )

    async def _project(self, name: str, result: dict[str, Any], context: AgentContext) -> dict[str, Any]:
        classifier = self._tools.get(name)
        if classifier is None:
            return result
        classified = classifier(result, context)
        annotation = await classified if inspect.isawaitable(classified) else classified
        if annotation is None:
            return result
        return {
            **result,
            "_meta": {**result.get("_meta", {}), TRUST_ANNOTATIONS_EXTENSION: msgspec.to_builtins(annotation)},
        }


__all__ = [
    "ACTION_METADATA_EXTENSION",
    "TOOL_ANNOTATIONS_REVISION",
    "TRUST_ANNOTATIONS_EXTENSION",
    "ActionMetadata",
    "ActionMetadataBinding",
    "EvidenceReference",
    "ResultClassifier",
    "TrustAnnotation",
    "TrustAnnotationsBinding",
]
