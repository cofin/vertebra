"""A2UI v1.0 protocol constants, MCP capability negotiation, and A2A extension helpers.

Provides transport-layer helpers for the A2UI v1.0 MCP extension (``org.a2ui/ui``)
and A2A v1.0 extension (``https://a2ui.org/a2a-extension/a2ui/v1.0``), coexisting
cleanly with SEP-1865 ``ui://`` MCP Apps without clobbering existing metadata keys.
"""

import secrets
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.a2a.models import AgentCapabilities, Artifact, DataPart
from vertebra.agent.core.schema import extract_a2ui_resource_uris
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.models import (
    A2UI_A2A_EXTENSION,
    A2UI_DEFAULT_CATALOG_ID,
    A2UI_MCP_EXTENSION,
    A2UI_MIME_TYPE,
    A2UI_PROTOCOL_VERSION,
    A2UI_URI_PREFIX,
    MCP_PROTOCOL_VERSION,
    SUPPORTED_PROTOCOL_VERSIONS,
)
from vertebra.typing import FrozenCamelizedStruct
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Awaitable, Iterable

    from vertebra.agent.core.context import AgentContext
    from vertebra.framework.realtime.streams import StreamBody

__all__ = (
    "A2UI_A2A_EXTENSION",
    "A2UI_BASIC_CATALOG_ID",
    "A2UI_DEFAULT_CATALOG_ID",
    "A2UI_MCP_EXTENSION",
    "A2UI_MIME_TYPE",
    "A2UI_PROTOCOL_VERSION",
    "A2UI_RENDERER_CAPABILITIES_KEY",
    "A2UI_RENDERER_DATA_MODEL_KEY",
    "A2UI_RESERVED_TOOLS",
    "A2UI_RESERVED_TOOL_PREFIX",
    "A2UI_SPEC_SOURCE",
    "A2UI_STANDARD_CATALOG_IDS",
    "A2UI_URI_PREFIX",
    "A2AAgentExtension",
    "A2UISurfaceStream",
    "ExtendedAgentCapabilities",
    "a2ui_artifact",
    "a2ui_data_part",
    "a2ui_data_parts",
    "build_a2ui_a2a_extension",
    "build_a2ui_extension_binding",
    "extract_a2a_a2ui_metadata",
    "extract_a2ui_capabilities",
    "extract_a2ui_resource_uris",
    "extract_renderer_data_model",
    "get_renderer_capabilities",
    "get_renderer_data_model",
    "is_reserved_a2ui_tool",
    "normalize_a2ui_mime_type",
    "supports_a2ui_capability",
    "validate_a2ui_peer_settings",
    "with_a2ui_capabilities",
)

A2UI_BASIC_CATALOG_ID: str = "https://a2ui.org/specification/v1_0/catalogs/basic/catalog.json"
A2UI_STANDARD_CATALOG_IDS: tuple[str, ...] = (
    A2UI_DEFAULT_CATALOG_ID,
    A2UI_BASIC_CATALOG_ID,
    "https://a2ui.org/specification/v1.0/catalogs/basic/catalog.json",
    "https://a2ui.org/specification/v1_0/basic_catalog.json",
    "https://a2ui.org/specification/v1.0/basic_catalog.json",
    "https://a2ui.org/specification/v1_0/standard_catalog_definition.json",
    "https://a2ui.org/specification/v1.0/standard_catalog_definition.json",
    "org.a2ui/basic/v1.0",
)
A2UI_SPEC_SOURCE: str = "https://a2ui.org/"
A2UI_RENDERER_DATA_MODEL_KEY: str = "a2ui.renderer_data_model"
A2UI_RENDERER_CAPABILITIES_KEY: str = "a2ui.renderer_capabilities"
A2UI_RESERVED_TOOL_PREFIX: str = "a2ui_"
A2UI_RESERVED_TOOLS: frozenset[str] = frozenset(
    {
        "a2ui_action",
        "a2ui_error",
        "a2ui_call_function",
        "a2ui_function_response",
    }
)


class A2AAgentExtension(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """A2A 1.0 extension declaration advertised under ``AgentCard.capabilities.extensions``."""

    uri: str
    """Canonical extension URI identifying the A2A extension."""
    description: str = ""
    """Human-readable summary of the extension."""
    required: bool = False
    """Whether callers must explicitly negotiate this extension."""
    params: dict[str, Any] | None = None
    """Optional extension-specific capability parameters."""


class ExtendedAgentCapabilities(AgentCapabilities, frozen=True, kw_only=True):
    """``AgentCapabilities`` subclass carrying A2A 1.0 ``extensions`` declarations."""

    extensions: tuple[A2AAgentExtension, ...] = ()
    """Ordered tuple of A2A protocol extensions advertised on the AgentCard."""


class A2UISurfaceStream:
    """Replayable A2UI v1.0 surface stream backed by ``HubStreamBroker`` or ``SseStreamBroker``."""

    __slots__ = ("_broker",)

    def __init__(
        self,
        broker: SseStreamBroker | None = None,
        *,
        replay_capacity: int = 1024,
    ) -> None:
        """Initialize an A2UI stream over ``broker``, defaulting to an in-process ``SseStreamBroker``."""
        self._broker = broker if broker is not None else SseStreamBroker(replay_capacity=replay_capacity)

    @property
    def broker(self) -> SseStreamBroker:
        """Underlying ``SseStreamBroker`` or ``HubStreamBroker`` fanning out A2UI frames."""
        return self._broker

    def publish_surface(
        self,
        surface_id: str,
        payload: Any,
        *,
        event: str = "a2ui",
        event_id: str = "",
        terminal: bool = False,
    ) -> int:
        """Publish an A2UI ``Surface``, message mapping, or sequence of messages to ``surface_id``."""
        messages = _normalize_a2ui_messages(payload)
        published = 0
        last_index = len(messages) - 1
        for index, message in enumerate(messages):
            frame_id = f"{event_id}:{index}" if event_id and len(messages) > 1 else event_id
            frame = SseFrame(id=frame_id, event=event, data=encode_json_bytes(message))
            if self._broker.publish(surface_id, frame, terminal=terminal and index == last_index):
                published += 1
        return published

    def publish_data_model(
        self,
        surface_id: str,
        data_model: Mapping[str, Any],
        *,
        path: str | None = None,
        event: str = "a2ui",
        event_id: str = "",
    ) -> bool:
        """Publish a canonical A2UI v1.0 ``updateDataModel`` frame to ``surface_id``."""
        update_payload: dict[str, Any] = {"surfaceId": surface_id, "value": dict(data_model)}
        if path is not None:
            update_payload["path"] = path
        envelope = {"version": A2UI_PROTOCOL_VERSION, "updateDataModel": update_payload}
        frame = SseFrame(id=event_id, event=event, data=encode_json_bytes(envelope))
        return self._broker.publish(surface_id, frame)

    def delete_surface(self, surface_id: str, *, event: str = "a2ui", event_id: str = "") -> bool:
        """Publish a terminal A2UI v1.0 ``deleteSurface`` frame and close ``surface_id`` subscribers."""
        envelope = {"version": A2UI_PROTOCOL_VERSION, "deleteSurface": {"surfaceId": surface_id}}
        frame = SseFrame(id=event_id, event=event, data=encode_json_bytes(envelope))
        return self._broker.publish(surface_id, frame, terminal=True)

    def attach(
        self,
        surface_id: str,
        *,
        owner_id: str | None = None,
        last_event_id: str = "",
        max_streams_per_owner: int = 0,
    ) -> "StreamBody":
        """Attach an SSE subscriber to ``surface_id`` with optional ``Last-Event-ID`` replay."""
        replay: Literal["live", "cursor", "retained"] = "cursor" if last_event_id else "retained"
        return self._broker.attach(
            surface_id,
            owner_id=owner_id,
            replay=replay,
            cursor=last_event_id,
            max_streams_per_owner=max_streams_per_owner,
        )

    async def attach_async(
        self,
        surface_id: str,
        *,
        owner_id: str | None = None,
        last_event_id: str = "",
        max_streams_per_owner: int = 0,
    ) -> "StreamBody":
        """Asynchronously attach to ``surface_id``, reading shared logs on ``HubStreamBroker``."""
        replay: Literal["live", "cursor", "retained"] = "cursor" if last_event_id else "retained"
        attach_async = getattr(self._broker, "attach_async", None)
        if callable(attach_async):
            return await cast(
                "Awaitable[StreamBody]",
                attach_async(
                    surface_id,
                    owner_id=owner_id,
                    replay=replay,
                    cursor=last_event_id,
                    max_streams_per_owner=max_streams_per_owner,
                ),
            )
        return self._broker.attach(
            surface_id,
            owner_id=owner_id,
            replay=replay,
            cursor=last_event_id,
            max_streams_per_owner=max_streams_per_owner,
        )

    def close_surface(self, surface_id: str) -> None:
        """Close ``surface_id`` and release its broker registration."""
        self._broker.close_session(surface_id)


def normalize_a2ui_mime_type(mime_type: str) -> str:
    """Normalize a media type string for parameter-whitespace-insensitive comparison."""
    return ";".join(parameter.strip().lower() for parameter in mime_type.split(";"))


def _coerce_mapping(value: object) -> Mapping[str, Any] | None:
    if value is None:
        return None
    if isinstance(value, msgspec.Struct):
        raw = msgspec.to_builtins(value)
        return raw if isinstance(raw, Mapping) else None
    if isinstance(value, Mapping):
        return value
    return None


def is_reserved_a2ui_tool(name: str) -> bool:
    """Return True when ``name`` is a reserved app-only A2UI tool."""
    return name in A2UI_RESERVED_TOOLS


def extract_a2ui_capabilities(
    client_capabilities: Mapping[str, Any] | None,
    *,
    protocol_version: str = MCP_PROTOCOL_VERSION,
) -> dict[str, Any] | None:
    """Extract the peer's ``org.a2ui/ui`` capability settings from MCP client capabilities."""
    if not isinstance(client_capabilities, Mapping):
        return None
    extensions = client_capabilities.get("extensions")
    settings = extensions.get(A2UI_MCP_EXTENSION) if isinstance(extensions, Mapping) else None
    if settings is None and protocol_version != MCP_PROTOCOL_VERSION:
        settings = client_capabilities.get(A2UI_MCP_EXTENSION)
    if not isinstance(settings, Mapping):
        return None
    return dict(settings)


def validate_a2ui_peer_settings(settings: Mapping[str, Any]) -> bool:
    """Validate a peer's ``org.a2ui/ui`` capability payload for A2UI v1.0 compatibility."""
    if "mimeTypes" in settings:
        mime_types = settings["mimeTypes"]
        if not isinstance(mime_types, (list, tuple)) or not any(
            isinstance(mime, str) and normalize_a2ui_mime_type(mime) == A2UI_MIME_TYPE for mime in mime_types
        ):
            return False

    if "version" in settings:
        raw_version = settings["version"]
        if not isinstance(raw_version, str) or not (raw_version == "1.0" or raw_version.startswith("1.")):
            return False

    raw_renderer_caps = settings.get("rendererCapabilities")
    if raw_renderer_caps is not None and not isinstance(raw_renderer_caps, Mapping):
        return False

    catalog_source = raw_renderer_caps if isinstance(raw_renderer_caps, Mapping) else settings
    if "acceptInlineCatalogs" in catalog_source and not isinstance(catalog_source["acceptInlineCatalogs"], bool):
        return False
    if "acceptInlineCatalogs" in settings and not isinstance(settings["acceptInlineCatalogs"], bool):
        return False

    if "supportedCatalogIds" in catalog_source:
        catalogs = catalog_source["supportedCatalogIds"]
        raw_accept_inline = catalog_source.get("acceptInlineCatalogs", settings.get("acceptInlineCatalogs", False))
        accept_inline = bool(raw_accept_inline)
        if not isinstance(catalogs, (list, tuple)) or not all(
            isinstance(item, str) and _is_valid_catalog_id(item) for item in catalogs
        ):
            return False
        if not catalogs and not accept_inline:
            return False

    return True


def supports_a2ui_capability(
    client_capabilities: Mapping[str, Any] | None,
    *,
    protocol_version: str = MCP_PROTOCOL_VERSION,
) -> bool:
    """Return True when ``client_capabilities`` advertises a valid ``org.a2ui/ui`` capability."""
    settings = extract_a2ui_capabilities(client_capabilities, protocol_version=protocol_version)
    if settings is None:
        return False
    return validate_a2ui_peer_settings(settings)


def build_a2ui_extension_binding(
    *,
    catalog_ids: Sequence[str] = (A2UI_DEFAULT_CATALOG_ID,),
    accept_inline_catalogs: bool = False,
) -> ExtensionBinding:
    """Construct the canonical MCP ``ExtensionBinding`` for ``org.a2ui/ui``."""
    resolved_catalogs = [cid.strip() for cid in catalog_ids if cid.strip()] or [A2UI_DEFAULT_CATALOG_ID]
    advertised: dict[str, Any] = {
        "version": A2UI_PROTOCOL_VERSION,
        "mimeTypes": [A2UI_MIME_TYPE],
        "supportedCatalogIds": resolved_catalogs,
    }
    if accept_inline_catalogs:
        advertised["acceptInlineCatalogs"] = True
    return ExtensionBinding(
        identifier=A2UI_MCP_EXTENSION,
        revision=A2UI_PROTOCOL_VERSION,
        source=A2UI_SPEC_SOURCE,
        protocol_versions=SUPPORTED_PROTOCOL_VERSIONS,
        advertised_settings=advertised,
        peer_validator=validate_a2ui_peer_settings,
        capability_only=True,
    )


def extract_renderer_data_model(
    params: Mapping[str, Any] | msgspec.Struct | None,
) -> tuple[dict[str, Any] | None, bool]:
    """Extract ``rendererDataModel`` from MCP ``tools/call`` metadata or arguments.

    Checks ``params['_meta']['org.a2ui/ui']['rendererDataModel']``,
    ``params['_meta']['rendererDataModel']``, and ``params['arguments']['rendererDataModel']``
    in precedence order.

    Returns:
        A ``(data_model, from_arguments)`` tuple where ``from_arguments`` is True when
        the caller passed ``rendererDataModel`` inside ``params['arguments']``.
    """
    coerced_params = _coerce_mapping(params)
    if coerced_params is None:
        return None, False

    raw_meta = _coerce_mapping(coerced_params.get("_meta"))
    if raw_meta is not None:
        a2ui_meta = _coerce_mapping(raw_meta.get(A2UI_MCP_EXTENSION))
        if a2ui_meta is not None:
            nested_model = _coerce_mapping(a2ui_meta.get("rendererDataModel"))
            if nested_model is not None:
                return dict(nested_model), False
        direct_model = _coerce_mapping(raw_meta.get("rendererDataModel"))
        if direct_model is not None:
            return dict(direct_model), False

    raw_args = _coerce_mapping(coerced_params.get("arguments"))
    if raw_args is not None:
        arg_model = _coerce_mapping(raw_args.get("rendererDataModel"))
        if arg_model is not None:
            return dict(arg_model), True

    return None, False


def get_renderer_data_model(context: "AgentContext | None") -> dict[str, Any] | None:
    """Return the extracted A2UI ``rendererDataModel`` from an ``AgentContext`` or ``MCPContext``."""
    if context is None:
        return None
    raw = context.metadata.get(A2UI_RENDERER_DATA_MODEL_KEY)
    return dict(raw) if isinstance(raw, Mapping) else None


def get_renderer_capabilities(context: "AgentContext | None") -> dict[str, Any] | None:
    """Return the extracted A2UI renderer capabilities from an ``AgentContext`` or ``MCPContext``."""
    if context is None:
        return None
    raw = context.metadata.get(A2UI_RENDERER_CAPABILITIES_KEY)
    return dict(raw) if isinstance(raw, Mapping) else None


def build_a2ui_a2a_extension(
    *,
    catalog_ids: Sequence[str] = (A2UI_DEFAULT_CATALOG_ID,),
    accept_inline_catalogs: bool = False,
    required: bool = False,
) -> A2AAgentExtension:
    """Build an ``A2AAgentExtension`` advertising A2UI v1.0 support on an A2A AgentCard."""
    resolved_catalogs = [cid.strip() for cid in catalog_ids if cid.strip()] or [A2UI_DEFAULT_CATALOG_ID]
    params: dict[str, Any] = {
        "supportedCatalogIds": resolved_catalogs,
        "acceptInlineCatalogs": bool(accept_inline_catalogs),
    }
    return A2AAgentExtension(
        uri=A2UI_A2A_EXTENSION,
        description="A2UI v1.0 declarative UI surface extension",
        required=bool(required),
        params=params,
    )


def with_a2ui_capabilities(
    capabilities: AgentCapabilities,
    *,
    catalog_ids: Sequence[str] = (A2UI_DEFAULT_CATALOG_ID,),
    accept_inline_catalogs: bool = False,
    required: bool = False,
) -> ExtendedAgentCapabilities:
    """Return ``ExtendedAgentCapabilities`` preserving existing flags and setting A2UI v1.0."""
    existing = tuple(getattr(capabilities, "extensions", ()))
    a2ui_ext = build_a2ui_a2a_extension(
        catalog_ids=catalog_ids,
        accept_inline_catalogs=accept_inline_catalogs,
        required=required,
    )
    updated_extensions: list[A2AAgentExtension] = []
    replaced = False
    for ext in existing:
        if getattr(ext, "uri", None) == A2UI_A2A_EXTENSION:
            if not replaced:
                updated_extensions.append(a2ui_ext)
                replaced = True
        else:
            updated_extensions.append(ext)
    if not replaced:
        updated_extensions.append(a2ui_ext)
    return ExtendedAgentCapabilities(
        streaming=capabilities.streaming,
        push_notifications=capabilities.push_notifications,
        extended_card=capabilities.extended_card,
        extensions=tuple(updated_extensions),
    )


def a2ui_data_part(payload: Any, *, metadata: Mapping[str, Any] | None = None) -> DataPart:
    """Wrap an A2UI v1.0 message, message sequence, or ``Surface`` in an A2A ``DataPart``."""
    wire_data: Any
    to_messages = getattr(payload, "to_a2ui_messages", None)
    if callable(to_messages):
        raw_messages: Any = to_messages()
        wire_data = list(raw_messages)
    elif isinstance(payload, Mapping):
        wire_data = dict(payload)
    elif isinstance(payload, Sequence) and not isinstance(payload, (str, bytes, bytearray)):
        wire_data = [dict(item) if isinstance(item, Mapping) else item for item in payload]
    else:
        msg = f"Expected an A2UI Surface, message mapping, or sequence of messages; got {type(payload).__name__}"
        raise TypeError(msg)

    part_meta: dict[str, Any] = {"mimeType": A2UI_MIME_TYPE}
    if metadata is not None:
        part_meta.update(metadata)
        part_meta["mimeType"] = A2UI_MIME_TYPE
    return DataPart(
        data=wire_data,
        media_type=A2UI_MIME_TYPE,
        metadata=part_meta,
    )


def a2ui_data_parts(payload: Any, *, metadata: Mapping[str, Any] | None = None) -> tuple[DataPart, ...]:
    """Convert an A2UI ``Surface``, message, or message sequence into a tuple of A2A ``DataPart``s."""
    to_messages = getattr(payload, "to_a2ui_messages", None)
    if callable(to_messages):
        messages: Any = to_messages()
        return tuple(a2ui_data_part(item, metadata=metadata) for item in messages)
    if isinstance(payload, Mapping):
        return (a2ui_data_part(payload, metadata=metadata),)
    if isinstance(payload, Sequence) and not isinstance(payload, (str, bytes, bytearray)):
        return tuple(a2ui_data_part(item, metadata=metadata) for item in payload)
    msg = f"Expected an A2UI Surface, message mapping, or sequence of messages; got {type(payload).__name__}"
    raise TypeError(msg)


def a2ui_artifact(
    payload: Any,
    *,
    artifact_id: str | None = None,
    name: str | None = None,
    description: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> Artifact:
    """Build an A2A ``Artifact`` carrying A2UI v1.0 ``DataPart`` items and extension metadata."""
    parts = a2ui_data_parts(payload, metadata=metadata)
    resolved_id = artifact_id or f"a2ui-{secrets.token_hex(6)}"
    artifact_meta: dict[str, Any] = {"mimeType": A2UI_MIME_TYPE}
    if metadata is not None:
        artifact_meta.update(metadata)
        artifact_meta["mimeType"] = A2UI_MIME_TYPE
    return Artifact(
        artifact_id=resolved_id,
        parts=parts,
        name=name,
        description=description,
        metadata=artifact_meta,
        extensions=(A2UI_A2A_EXTENSION,),
    )


def extract_a2a_a2ui_metadata(
    metadata: Mapping[str, Any] | msgspec.Struct | None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Extract ``(a2uiRendererCapabilities, a2uiRendererDataModel)`` from A2A metadata."""
    coerced = _coerce_mapping(metadata)
    if coerced is None:
        return None, None
    raw_caps = _coerce_mapping(coerced.get("a2uiRendererCapabilities"))
    raw_model = _coerce_mapping(coerced.get("a2uiRendererDataModel"))
    caps = dict(raw_caps) if raw_caps is not None else None
    model = dict(raw_model) if raw_model is not None else None
    return caps, model


def _normalize_a2ui_messages(payload: Any) -> list[dict[str, Any]]:
    to_messages = getattr(payload, "to_a2ui_messages", None)
    if callable(to_messages):
        items = cast("Iterable[Any]", to_messages())
        return [dict(item) if isinstance(item, Mapping) else item for item in items]
    if isinstance(payload, Mapping):
        return [dict(payload)]
    if isinstance(payload, Sequence) and not isinstance(payload, (str, bytes, bytearray)):
        return [dict(item) if isinstance(item, Mapping) else item for item in payload]
    msg = f"Expected an A2UI Surface, message mapping, or sequence of messages; got {type(payload).__name__}"
    raise TypeError(msg)


def _is_valid_catalog_id(catalog_id: str) -> bool:
    if not catalog_id or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in catalog_id):
        return False
    if catalog_id in A2UI_STANDARD_CATALOG_IDS:
        return True
    try:
        parsed = urlsplit(catalog_id)
        _ = parsed.port
    except ValueError:
        return False
    scheme = parsed.scheme.lower()
    if not scheme or scheme in {"javascript", "data", "vbscript"}:
        return False
    if scheme in {"http", "https"}:
        return bool(parsed.hostname)
    return bool(parsed.netloc or parsed.path)
