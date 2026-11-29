"""Immutable, request-scoped registration and negotiation of MCP extensions."""

from __future__ import annotations

import math
import re
from collections.abc import Awaitable, Callable, Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, SUPPORTED_PROTOCOL_VERSIONS, UI_EXTENSION, UI_MIME_TYPE

if TYPE_CHECKING:
    from vertebra.agent.mcp.protocol import MCPParameterHeaders
    from vertebra.agent.mcp.tasks import TaskRecord

__all__ = (
    "ExtensionBinding",
    "ExtensionCatalogScope",
    "ExtensionMethod",
    "ExtensionToolHook",
    "ExtensionToolStep",
    "MCPExtensionRegistry",
)

type ExtensionMethod = Callable[
    [Mapping[str, Any], AgentContext],
    dict[str, Any] | Awaitable[dict[str, Any]],
]
type ExtensionToolHook = Callable[
    [str, Mapping[str, Any], AgentContext],
    Mapping[str, Any] | None | Awaitable[Mapping[str, Any] | None],
]
type ExtensionPeerValidator = Callable[[Mapping[str, Any]], bool]
type ExtensionToolProjector = Callable[[dict[str, Any], AgentContext], dict[str, Any]]
type ExtensionResultProjector = Callable[
    [str, dict[str, Any], AgentContext],
    dict[str, Any] | Awaitable[dict[str, Any]],
]
type ExtensionToolPrerequisite = Callable[
    [str, Mapping[str, Any], Mapping[str, Any], AgentContext, bool],
    ExtensionToolStep | None | Awaitable[ExtensionToolStep | None],
]
type ExtensionCatalogSelector = Callable[[Mapping[str, Any], AgentContext, bool], ExtensionCatalogScope | None]

_EXTENSION_NAME = re.compile(r"[a-z0-9]+(?:[.-][a-z0-9]+)+/[A-Za-z0-9][A-Za-z0-9._/-]*")
_METHOD_NAME = re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+")
_CORE_METHODS = frozenset(
    {
        "completion/complete",
        "elicitation/create",
        "initialize",
        "logging/setLevel",
        "notifications/cancelled",
        "notifications/initialized",
        "notifications/message",
        "notifications/progress",
        "notifications/prompts/list_changed",
        "notifications/resources/list_changed",
        "notifications/resources/updated",
        "notifications/roots/list_changed",
        "notifications/tools/list_changed",
        "ping",
        "prompts/get",
        "prompts/list",
        "resources/list",
        "resources/read",
        "resources/subscribe",
        "resources/templates/list",
        "resources/unsubscribe",
        "roots/list",
        "sampling/createMessage",
        "server/discover",
        "subscriptions/listen",
        "tools/call",
        "tools/list",
    }
)
_UNPINNED_REVISIONS = frozenset({"beta", "draft", "head", "latest", "main", "master", "stable"})


class ExtensionToolStep(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Report an extension prerequisite or admit a verified continuation."""

    result: dict[str, Any] | None = None
    consumed_request_state: bool = False
    allow_background: bool = True
    allow_continuation: bool = True


class ExtensionCatalogScope(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Narrow an existing catalog and optionally describe its selected tools."""

    tools: Mapping[str, str | None]
    resources: frozenset[str]


class ExtensionBinding(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Bind one pinned extension to explicit server-owned operations and policy.

    Handlers and hooks receive the verified request context supplied by the host.
    Peer settings admit protocol capabilities. Application guards still authorize
    effects. Capability-only descriptors represent implemented features whose
    wire surface is outside JSON-RPC dispatch, such as an Apps catalog or auth.
    """

    identifier: str
    revision: str
    source: str
    protocol_versions: tuple[str, ...] = (MCP_PROTOCOL_VERSION,)
    advertised_settings: Mapping[str, Any] = msgspec.field(default_factory=dict)
    methods: Mapping[str, ExtensionMethod] = msgspec.field(default_factory=dict)
    require_peer_opt_in: bool = True
    peer_validator: ExtensionPeerValidator | None = None
    routing_targets: Mapping[str, str] = msgspec.field(default_factory=dict)
    parameter_headers: Callable[[str, str], MCPParameterHeaders] | None = None
    before_tool_call: ExtensionToolHook | None = None
    prepare_tool_call: ExtensionToolPrerequisite | None = None
    project_tool: ExtensionToolProjector | None = None
    project_tool_result: ExtensionResultProjector | None = None
    catalog_scope: ExtensionCatalogSelector | None = None
    format_task: Callable[[TaskRecord], dict[str, Any]] | None = None
    capability_only: bool = False
    experimental: bool = False

    def __post_init__(self) -> None:
        """Check admission and detach registration data from caller-owned maps."""
        if not _EXTENSION_NAME.fullmatch(self.identifier):
            msg = f"Invalid MCP extension identifier {self.identifier!r}"
            raise ValueError(msg)
        if (
            not self.revision.strip()
            or self.revision != self.revision.strip()
            or self.revision.lower() in _UNPINNED_REVISIONS
        ):
            msg = f"MCP extension {self.identifier!r} requires an exact revision"
            raise ValueError(msg)
        source = urlsplit(self.source)
        if source.scheme != "https" or not source.hostname:
            msg = f"MCP extension {self.identifier!r} requires an HTTPS specification source"
            raise ValueError(msg)

        versions = tuple(self.protocol_versions)
        if not versions or len(set(versions)) != len(versions) or set(versions) - set(SUPPORTED_PROTOCOL_VERSIONS):
            msg = f"MCP extension {self.identifier!r} has invalid protocol versions"
            raise ValueError(msg)

        methods = dict(self.methods)
        routing = dict(self.routing_targets)
        for name, handler in methods.items():
            if name in _CORE_METHODS:
                msg = f"MCP extension {self.identifier!r} cannot override core method {name!r}"
                raise ValueError(msg)
            if not isinstance(name, str) or not _METHOD_NAME.fullmatch(name) or not callable(handler):
                msg = f"MCP extension {self.identifier!r} has invalid method {name!r}"
                raise ValueError(msg)
        for name, field in routing.items():
            if name not in methods or not isinstance(field, str) or not field.strip():
                msg = f"MCP extension {self.identifier!r} has invalid routing target for {name!r}"
                raise ValueError(msg)
        if self.parameter_headers is not None and (not routing or not callable(self.parameter_headers)):
            msg = f"MCP extension {self.identifier!r} requires routing targets for parameter headers"
            raise ValueError(msg)
        if self.before_tool_call is not None and not callable(self.before_tool_call):
            msg = f"MCP extension {self.identifier!r} before_tool_call must be callable"
            raise ValueError(msg)
        hooks = (self.prepare_tool_call, self.project_tool, self.project_tool_result, self.catalog_scope)
        if any(hook is not None and not callable(hook) for hook in hooks):
            msg = f"MCP extension {self.identifier!r} has an invalid projection or prerequisite"
            raise ValueError(msg)
        implemented = bool(methods or self.before_tool_call or any(hooks))
        if self.format_task is not None and (
            self.identifier != "io.modelcontextprotocol/tasks" or not callable(self.format_task)
        ):
            msg = "Only the MCP Tasks extension can define a task result formatter"
            raise ValueError(msg)
        if self.peer_validator is not None and not callable(self.peer_validator):
            msg = f"MCP extension {self.identifier!r} peer_validator must be callable"
            raise ValueError(msg)
        if not (implemented or self.capability_only):
            msg = f"MCP extension {self.identifier!r} requires an implementation"
            raise ValueError(msg)

        settings = dict(self.advertised_settings)
        if self.experimental:
            if not implemented:
                msg = f"Experimental MCP extension {self.identifier!r} requires an implementation"
                raise ValueError(msg)
            if not self.require_peer_opt_in or settings.get("revision", self.revision) != self.revision:
                msg = f"Experimental MCP extension {self.identifier!r} requires exact peer revision opt-in"
                raise ValueError(msg)
            settings["revision"] = self.revision

        msgspec.structs.force_setattr(self, "protocol_versions", versions)
        msgspec.structs.force_setattr(self, "advertised_settings", _freeze_setting(settings))
        msgspec.structs.force_setattr(self, "methods", MappingProxyType(methods))
        msgspec.structs.force_setattr(self, "routing_targets", MappingProxyType(routing))

    def accepts(self, protocol_version: str, client_capabilities: Mapping[str, Any] | None = None) -> bool:
        """Return whether this implementation is active for the current peer."""
        if protocol_version not in self.protocol_versions:
            return False
        if not self.require_peer_opt_in:
            return True
        client = client_capabilities or {}
        extensions = client.get("extensions")
        settings = extensions.get(self.identifier) if isinstance(extensions, Mapping) else None
        if self.identifier == UI_EXTENSION and protocol_version != MCP_PROTOCOL_VERSION:
            if settings is None:
                settings = client.get(UI_EXTENSION)
            if isinstance(settings, Mapping) and not settings:
                settings = {"mimeTypes": [UI_MIME_TYPE]}
        if not isinstance(settings, Mapping):
            return False
        if self.experimental and settings.get("revision") != self.revision:
            return False
        if self.peer_validator is None:
            return True
        try:
            frozen_settings = _freeze_setting(settings)
        except ValueError:
            return False
        return self.peer_validator(frozen_settings)


class MCPExtensionRegistry(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """An immutable collection of complete extension bindings in registration order."""

    bindings: tuple[ExtensionBinding, ...] = ()

    def __post_init__(self) -> None:
        """Validate uniqueness of IDs and ownership of extension methods."""
        bindings = tuple(self.bindings)
        identifiers: set[str] = set()
        methods: set[str] = set()
        for binding in bindings:
            if binding.identifier in identifiers:
                msg = f"Duplicate MCP extension identifier {binding.identifier!r}"
                raise ValueError(msg)
            overlap = methods.intersection(binding.methods)
            if overlap:
                msg = f"Duplicate MCP extension method {min(overlap)!r}"
                raise ValueError(msg)
            identifiers.add(binding.identifier)
            methods.update(binding.methods)
        msgspec.structs.force_setattr(self, "bindings", bindings)

    def with_binding(self, binding: ExtensionBinding) -> MCPExtensionRegistry:
        """Return a registry with an additional explicitly configured implementation."""
        return type(self)(bindings=(*self.bindings, binding))

    def advertised_capabilities(self, protocol_version: str) -> dict[str, Any]:
        """Describe installed features for a compatible core protocol revision."""
        return {
            binding.identifier: _wire_setting(binding.advertised_settings)
            for binding in self.bindings
            if protocol_version in binding.protocol_versions
        }

    def active_bindings(
        self, protocol_version: str, client_capabilities: Mapping[str, Any] | None = None
    ) -> tuple[ExtensionBinding, ...]:
        """Select admitted implementations without altering the registry."""
        return tuple(binding for binding in self.bindings if binding.accepts(protocol_version, client_capabilities))

    def resolve_method(
        self, name: str, protocol_version: str, client_capabilities: Mapping[str, Any] | None = None
    ) -> ExtensionMethod | None:
        """Return a handler only when its binding is admitted for this request."""
        binding = self.binding_for_method(name, protocol_version)
        return (
            binding.methods[name]
            if binding is not None and binding.accepts(protocol_version, client_capabilities)
            else None
        )

    def binding_for_method(self, name: str, protocol_version: str) -> ExtensionBinding | None:
        """Look up method ownership before checking a particular peer's admission."""
        return next(
            (
                binding
                for binding in self.bindings
                if protocol_version in binding.protocol_versions and name in binding.methods
            ),
            None,
        )

    def routing_target(self, name: str, protocol_version: str) -> str | None:
        """Return the registered routing parameter for an extension method, if any."""
        return next(
            (
                binding.routing_targets[name]
                for binding in self.bindings
                if protocol_version in binding.protocol_versions and name in binding.routing_targets
            ),
            None,
        )

    @staticmethod
    def reserved_capability_id(name: str) -> bool:
        """Identify protocol-owned names that require an actual capability binding."""
        return name.startswith("io.modelcontextprotocol/")


def _freeze_setting(value: Any) -> Any:
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            msg = "MCP extension settings require string object keys"
            raise ValueError(msg)
        return MappingProxyType({key: _freeze_setting(item) for key, item in value.items()})
    if isinstance(value, list | tuple):
        return tuple(_freeze_setting(item) for item in value)
    if value is None or isinstance(value, str | int | bool) or (isinstance(value, float) and math.isfinite(value)):
        return value
    msg = "MCP extension settings require JSON values"
    raise ValueError(msg)


def _wire_setting(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _wire_setting(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_wire_setting(item) for item in value]
    return value
