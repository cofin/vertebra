"""A2A task execution, JSON-RPC handlers, and event streams for versions 1.0 and 0.3."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.a2a.service.core import (
        CONTENT_TYPE_NOT_SUPPORTED,
        EXTENDED_CARD_NOT_CONFIGURED,
        PUSH_NOTIFICATION_NOT_SUPPORTED,
        TASK_NOT_CANCELABLE,
        TASK_NOT_FOUND,
        UNSUPPORTED_OPERATION,
        A2AMessageResponder,
        A2AService,
        A2ATaskStore,
        get_owner_key,
    )
    from vertebra.agent.a2a.service.core import serialize_struct as serialize_struct
    from vertebra.agent.a2a.service.streaming import HUB_WIRE as HUB_WIRE
    from vertebra.agent.a2a.service.streaming import HubWireRequest as HubWireRequest

__all__ = (
    "CONTENT_TYPE_NOT_SUPPORTED",
    "EXTENDED_CARD_NOT_CONFIGURED",
    "PUSH_NOTIFICATION_NOT_SUPPORTED",
    "TASK_NOT_CANCELABLE",
    "TASK_NOT_FOUND",
    "UNSUPPORTED_OPERATION",
    "A2AMessageResponder",
    "A2AService",
    "A2ATaskStore",
    "get_owner_key",
)

__lazy_modules__ = (
    "vertebra.agent.a2a.service.core",
    "vertebra.agent.a2a.service.streaming",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "CONTENT_TYPE_NOT_SUPPORTED": ("vertebra.agent.a2a.service.core", "CONTENT_TYPE_NOT_SUPPORTED"),
    "EXTENDED_CARD_NOT_CONFIGURED": ("vertebra.agent.a2a.service.core", "EXTENDED_CARD_NOT_CONFIGURED"),
    "PUSH_NOTIFICATION_NOT_SUPPORTED": ("vertebra.agent.a2a.service.core", "PUSH_NOTIFICATION_NOT_SUPPORTED"),
    "TASK_NOT_CANCELABLE": ("vertebra.agent.a2a.service.core", "TASK_NOT_CANCELABLE"),
    "TASK_NOT_FOUND": ("vertebra.agent.a2a.service.core", "TASK_NOT_FOUND"),
    "UNSUPPORTED_OPERATION": ("vertebra.agent.a2a.service.core", "UNSUPPORTED_OPERATION"),
    "A2AMessageResponder": ("vertebra.agent.a2a.service.core", "A2AMessageResponder"),
    "A2AService": ("vertebra.agent.a2a.service.core", "A2AService"),
    "A2ATaskStore": ("vertebra.agent.a2a.service.core", "A2ATaskStore"),
    "HUB_WIRE": ("vertebra.agent.a2a.service.streaming", "HUB_WIRE"),
    "HubWireRequest": ("vertebra.agent.a2a.service.streaming", "HubWireRequest"),
    "get_owner_key": ("vertebra.agent.a2a.service.core", "get_owner_key"),
    "serialize_struct": ("vertebra.agent.a2a.service.core", "serialize_struct"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
