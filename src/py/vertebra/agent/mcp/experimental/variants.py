"""Modern discovery and selection for the pinned Variants Go reference subset."""

from collections.abc import Callable, Mapping, Sequence
from types import MappingProxyType
from typing import Any, Literal

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionCatalogScope

SERVER_VARIANTS_EXTENSION = "io.modelcontextprotocol/server-variants"
SERVER_VARIANTS_REVISION = "cfc05d6f5eb8829f9896d44a6d47360bd15c3b5c"
SERVER_VARIANT_META = "io.modelcontextprotocol/server-variant"
_VARIANTS_SOURCE = (
    "https://github.com/modelcontextprotocol/experimental-ext-variants/blob/"
    f"{SERVER_VARIANTS_REVISION}/go/sdk/variants/server_test.go"
)

type VariantAuthorizer = Callable[[str, AgentContext], bool]


class ServerVariant(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """An application-defined subset of the registered tools and resource URIs."""

    identifier: str
    description: str
    tools: Mapping[str, str | None]
    resources: frozenset[str] = frozenset()
    priority: int = 0
    hints: Mapping[str, str] = msgspec.field(default_factory=dict)
    status: Literal["stable", "experimental", "deprecated"] = "stable"


class VariantsBinding:
    """Select one registered catalog profile while retaining tool and resource guards.

    The Go reference advertises the ranked list on initialize. This subset
    carries the same settings in modern server/discover and preserves its
    singular per-request selection key. Tool and resource URI entries only
    narrow capabilities already supplied by the core catalog.
    """

    def __init__(
        self,
        variants: Sequence[ServerVariant],
        *,
        authorize: VariantAuthorizer | None = None,
    ) -> None:
        if not variants:
            msg = "Server Variants requires at least one installed profile"
            raise ValueError(msg)
        self._profiles: dict[str, ServerVariant] = {}
        for variant in sorted(variants, key=lambda entry: (entry.priority, entry.identifier)):
            if not variant.identifier or variant.identifier in self._profiles or not variant.description:
                msg = "Server Variants requires unique non-empty IDs and descriptions"
                raise ValueError(msg)
            self._profiles[variant.identifier] = msgspec.structs.replace(
                variant,
                tools=MappingProxyType(dict(variant.tools)),
                resources=frozenset(variant.resources),
                hints=MappingProxyType(dict(variant.hints)),
            )
        self._default = next(iter(self._profiles))
        self._authorize = authorize

    def binding(self) -> ExtensionBinding:
        """Bind pinned selection to the stateless modern MCP catalog."""
        available = [
            {
                "id": profile.identifier,
                "description": profile.description,
                "status": profile.status,
                **({"hints": dict(profile.hints)} if profile.hints else {}),
            }
            for profile in self._profiles.values()
        ]
        return ExtensionBinding(
            identifier=SERVER_VARIANTS_EXTENSION,
            revision=SERVER_VARIANTS_REVISION,
            source=_VARIANTS_SOURCE,
            advertised_settings={"availableVariants": available, "moreVariantsAvailable": False},
            catalog_scope=self._select,
            experimental=True,
        )

    def _select(self, params: Mapping[str, Any], context: AgentContext, negotiated: bool) -> ExtensionCatalogScope:
        meta = params.get("_meta")
        selected: Any = self._default
        if isinstance(meta, Mapping) and SERVER_VARIANT_META in meta:
            if not negotiated:
                raise JSONRPCException(
                    JSONRPCError(
                        code=-32021,
                        message="Missing required client capability",
                        data={
                            "requiredCapabilities": {
                                "extensions": {SERVER_VARIANTS_EXTENSION: {"revision": SERVER_VARIANTS_REVISION}}
                            }
                        },
                    )
                )
            selected = meta[SERVER_VARIANT_META]
        profile = self._profiles.get(selected) if isinstance(selected, str) else None
        if profile is None or (self._authorize is not None and not self._authorize(profile.identifier, context)):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Unknown server variant"))
        return ExtensionCatalogScope(tools=profile.tools, resources=profile.resources)


__all__ = [
    "SERVER_VARIANTS_EXTENSION",
    "SERVER_VARIANTS_REVISION",
    "SERVER_VARIANT_META",
    "ServerVariant",
    "VariantsBinding",
]
