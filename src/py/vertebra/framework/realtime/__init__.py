"""LiveState, channel pub/sub, SSE hub streams, and realtime ticket authentication."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.framework.realtime.auth import (
        LIVE_STATE_PROTOCOL,
        LiveStatePlugin,
        LiveStateTicketMount,
        RealtimeSession,
        RoomSocket,
        WebViewOriginPolicy,
    )
    from vertebra.framework.realtime.channels import (
        ChannelBus,
        ChannelEnvelope,
        ChannelMessage,
        ChannelsBackend,
        ChannelsPlugin,
        create_channels_backend,
    )
    from vertebra.framework.realtime.live import (
        AsyncSnapshotStore,
        DeltaProjector,
        HybridLogicalClock,
        LiveState,
        LiveStateRoom,
        SnapshotProjector,
        StateDeltaFrame,
        StateOpcode,
        ViewerKeyFn,
        live_action,
    )
    from vertebra.framework.realtime.streams import (
        SSE_TOPIC_MAX_BYTES,
        HubStreamBroker,
        StreamBody,
        hub_stream_broker,
        hub_transport_ready,
        resolve_stream_broker,
        scoped_topic,
    )

__all__ = (
    "LIVE_STATE_PROTOCOL",
    "SSE_TOPIC_MAX_BYTES",
    "AsyncSnapshotStore",
    "ChannelBus",
    "ChannelEnvelope",
    "ChannelMessage",
    "ChannelsBackend",
    "ChannelsPlugin",
    "DeltaProjector",
    "HubStreamBroker",
    "HybridLogicalClock",
    "LiveState",
    "LiveStatePlugin",
    "LiveStateRoom",
    "LiveStateTicketMount",
    "RealtimeSession",
    "RoomSocket",
    "SnapshotProjector",
    "StateDeltaFrame",
    "StateOpcode",
    "StreamBody",
    "ViewerKeyFn",
    "WebViewOriginPolicy",
    "create_channels_backend",
    "hub_stream_broker",
    "hub_transport_ready",
    "live_action",
    "resolve_stream_broker",
    "scoped_topic",
)

__lazy_modules__ = [
    "vertebra.framework.realtime.auth",
    "vertebra.framework.realtime.channels",
    "vertebra.framework.realtime.live",
    "vertebra.framework.realtime.streams",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AsyncSnapshotStore": ("vertebra.framework.realtime.live", "AsyncSnapshotStore"),
    "ChannelBus": ("vertebra.framework.realtime.channels", "ChannelBus"),
    "ChannelEnvelope": ("vertebra.framework.realtime.channels", "ChannelEnvelope"),
    "ChannelMessage": ("vertebra.framework.realtime.channels", "ChannelMessage"),
    "ChannelsBackend": ("vertebra.framework.realtime.channels", "ChannelsBackend"),
    "ChannelsPlugin": ("vertebra.framework.realtime.channels", "ChannelsPlugin"),
    "DeltaProjector": ("vertebra.framework.realtime.live", "DeltaProjector"),
    "HubStreamBroker": ("vertebra.framework.realtime.streams", "HubStreamBroker"),
    "HybridLogicalClock": ("vertebra.framework.realtime.live", "HybridLogicalClock"),
    "LIVE_STATE_PROTOCOL": ("vertebra.framework.realtime.auth", "LIVE_STATE_PROTOCOL"),
    "LiveState": ("vertebra.framework.realtime.live", "LiveState"),
    "LiveStatePlugin": ("vertebra.framework.realtime.auth", "LiveStatePlugin"),
    "LiveStateRoom": ("vertebra.framework.realtime.live", "LiveStateRoom"),
    "LiveStateTicketMount": ("vertebra.framework.realtime.auth", "LiveStateTicketMount"),
    "RealtimeSession": ("vertebra.framework.realtime.auth", "RealtimeSession"),
    "RoomSocket": ("vertebra.framework.realtime.auth", "RoomSocket"),
    "SSE_TOPIC_MAX_BYTES": ("vertebra.framework.realtime.streams", "SSE_TOPIC_MAX_BYTES"),
    "SnapshotProjector": ("vertebra.framework.realtime.live", "SnapshotProjector"),
    "StateDeltaFrame": ("vertebra.framework.realtime.live", "StateDeltaFrame"),
    "StateOpcode": ("vertebra.framework.realtime.live", "StateOpcode"),
    "StreamBody": ("vertebra.framework.realtime.streams", "StreamBody"),
    "ViewerKeyFn": ("vertebra.framework.realtime.live", "ViewerKeyFn"),
    "WebViewOriginPolicy": ("vertebra.framework.realtime.auth", "WebViewOriginPolicy"),
    "create_channels_backend": ("vertebra.framework.realtime.channels", "create_channels_backend"),
    "hub_stream_broker": ("vertebra.framework.realtime.streams", "hub_stream_broker"),
    "hub_transport_ready": ("vertebra.framework.realtime.streams", "hub_transport_ready"),
    "live_action": ("vertebra.framework.realtime.live", "live_action"),
    "resolve_stream_broker": ("vertebra.framework.realtime.streams", "resolve_stream_broker"),
    "scoped_topic": ("vertebra.framework.realtime.streams", "scoped_topic"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
