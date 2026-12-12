"""Vertebra RSGI v1.6 adapter, WebSocket protocol, and protocol detection helpers."""

from vertebra.server._protocol import InterfaceMode, detect_interface, is_rsgi_app
from vertebra.server._rsgi._adapter import RsgiAdapter
from vertebra.server._rsgi._websocket import RsgiWebSocketApp

__all__ = (
    "InterfaceMode",
    "RsgiAdapter",
    "RsgiWebSocketApp",
    "detect_interface",
    "is_rsgi_app",
)
