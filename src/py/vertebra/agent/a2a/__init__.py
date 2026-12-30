"""Agent-to-Agent (A2A) 1.0 protocol models, service, HTTP handlers, and signing.

This package provides a spec-conformant implementation of the A2A 1.0 protocol
for inter-agent communication, discovery, streaming, and task coordination.
"""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.a2a.config import A2AConfig
    from vertebra.agent.a2a.grpc_routes import mount_a2a_grpc, register_a2a_grpc
    from vertebra.agent.a2a.interactions import InteractionsAPITransport
    from vertebra.agent.a2a.models import (
        TERMINAL_A2A_STATES,
        AgentCapabilities,
        AgentCard,
        AgentCardSignature,
        AgentInterface,
        AgentProvider,
        AgentSkill,
        Artifact,
        DataPart,
        FileContent,
        FilePart,
        Message,
        Part,
        PushNotificationAuthenticationInfo,
        PushNotificationConfig,
        Task,
        TaskArtifactUpdateEvent,
        TaskPushNotificationConfig,
        TaskState,
        TaskStatus,
        TaskStatusUpdateEvent,
        TextPart,
    )
    from vertebra.agent.a2a.policy import DisallowedAction, FileUriPolicy, FileUriPolicyError
    from vertebra.agent.a2a.push import PushNotificationDispatcher
    from vertebra.agent.a2a.routes import A2AHttpHandler
    from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ARequestHandler
    from vertebra.agent.a2a.service import (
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
    from vertebra.agent.a2a.signing import AgentCardSigner, create_a2a_card_signer

__all__ = (
    "CONTENT_TYPE_NOT_SUPPORTED",
    "EXTENDED_CARD_NOT_CONFIGURED",
    "PUSH_NOTIFICATION_NOT_SUPPORTED",
    "TASK_NOT_CANCELABLE",
    "TASK_NOT_FOUND",
    "TERMINAL_A2A_STATES",
    "UNSUPPORTED_OPERATION",
    "A2ABindingsConfig",
    "A2AConfig",
    "A2AHttpHandler",
    "A2AMessageResponder",
    "A2ARequestHandler",
    "A2AService",
    "A2ATaskStore",
    "AgentCapabilities",
    "AgentCard",
    "AgentCardSignature",
    "AgentCardSigner",
    "AgentInterface",
    "AgentProvider",
    "AgentSkill",
    "Artifact",
    "DataPart",
    "DisallowedAction",
    "FileContent",
    "FilePart",
    "FileUriPolicy",
    "FileUriPolicyError",
    "InteractionsAPITransport",
    "Message",
    "Part",
    "PushNotificationAuthenticationInfo",
    "PushNotificationConfig",
    "PushNotificationDispatcher",
    "Task",
    "TaskArtifactUpdateEvent",
    "TaskPushNotificationConfig",
    "TaskState",
    "TaskStatus",
    "TaskStatusUpdateEvent",
    "TextPart",
    "create_a2a_card_signer",
    "get_owner_key",
    "mount_a2a_grpc",
    "register_a2a_grpc",
)

__lazy_modules__ = [
    "vertebra.agent.a2a.config",
    "vertebra.agent.a2a.grpc_routes",
    "vertebra.agent.a2a.interactions",
    "vertebra.agent.a2a.models",
    "vertebra.agent.a2a.policy",
    "vertebra.agent.a2a.push",
    "vertebra.agent.a2a.routes",
    "vertebra.agent.a2a.sdk",
    "vertebra.agent.a2a.service",
    "vertebra.agent.a2a.signing",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "CONTENT_TYPE_NOT_SUPPORTED": ("vertebra.agent.a2a.service", "CONTENT_TYPE_NOT_SUPPORTED"),
    "EXTENDED_CARD_NOT_CONFIGURED": ("vertebra.agent.a2a.service", "EXTENDED_CARD_NOT_CONFIGURED"),
    "PUSH_NOTIFICATION_NOT_SUPPORTED": ("vertebra.agent.a2a.service", "PUSH_NOTIFICATION_NOT_SUPPORTED"),
    "TASK_NOT_CANCELABLE": ("vertebra.agent.a2a.service", "TASK_NOT_CANCELABLE"),
    "TASK_NOT_FOUND": ("vertebra.agent.a2a.service", "TASK_NOT_FOUND"),
    "TERMINAL_A2A_STATES": ("vertebra.agent.a2a.models", "TERMINAL_A2A_STATES"),
    "UNSUPPORTED_OPERATION": ("vertebra.agent.a2a.service", "UNSUPPORTED_OPERATION"),
    "A2ABindingsConfig": ("vertebra.agent.a2a.sdk", "A2ABindingsConfig"),
    "A2AConfig": ("vertebra.agent.a2a.config", "A2AConfig"),
    "A2AHttpHandler": ("vertebra.agent.a2a.routes", "A2AHttpHandler"),
    "A2AMessageResponder": ("vertebra.agent.a2a.service", "A2AMessageResponder"),
    "A2ARequestHandler": ("vertebra.agent.a2a.sdk", "A2ARequestHandler"),
    "A2AService": ("vertebra.agent.a2a.service", "A2AService"),
    "A2ATaskStore": ("vertebra.agent.a2a.service", "A2ATaskStore"),
    "AgentCapabilities": ("vertebra.agent.a2a.models", "AgentCapabilities"),
    "AgentCard": ("vertebra.agent.a2a.models", "AgentCard"),
    "AgentCardSignature": ("vertebra.agent.a2a.models", "AgentCardSignature"),
    "AgentCardSigner": ("vertebra.agent.a2a.signing", "AgentCardSigner"),
    "AgentInterface": ("vertebra.agent.a2a.models", "AgentInterface"),
    "AgentProvider": ("vertebra.agent.a2a.models", "AgentProvider"),
    "AgentSkill": ("vertebra.agent.a2a.models", "AgentSkill"),
    "Artifact": ("vertebra.agent.a2a.models", "Artifact"),
    "DataPart": ("vertebra.agent.a2a.models", "DataPart"),
    "DisallowedAction": ("vertebra.agent.a2a.policy", "DisallowedAction"),
    "FileContent": ("vertebra.agent.a2a.models", "FileContent"),
    "FilePart": ("vertebra.agent.a2a.models", "FilePart"),
    "FileUriPolicy": ("vertebra.agent.a2a.policy", "FileUriPolicy"),
    "FileUriPolicyError": ("vertebra.agent.a2a.policy", "FileUriPolicyError"),
    "InteractionsAPITransport": ("vertebra.agent.a2a.interactions", "InteractionsAPITransport"),
    "Message": ("vertebra.agent.a2a.models", "Message"),
    "Part": ("vertebra.agent.a2a.models", "Part"),
    "PushNotificationAuthenticationInfo": (
        "vertebra.agent.a2a.models",
        "PushNotificationAuthenticationInfo",
    ),
    "PushNotificationConfig": ("vertebra.agent.a2a.models", "PushNotificationConfig"),
    "PushNotificationDispatcher": ("vertebra.agent.a2a.push", "PushNotificationDispatcher"),
    "Task": ("vertebra.agent.a2a.models", "Task"),
    "TaskArtifactUpdateEvent": ("vertebra.agent.a2a.models", "TaskArtifactUpdateEvent"),
    "TaskPushNotificationConfig": ("vertebra.agent.a2a.models", "TaskPushNotificationConfig"),
    "TaskState": ("vertebra.agent.a2a.models", "TaskState"),
    "TaskStatus": ("vertebra.agent.a2a.models", "TaskStatus"),
    "TaskStatusUpdateEvent": ("vertebra.agent.a2a.models", "TaskStatusUpdateEvent"),
    "TextPart": ("vertebra.agent.a2a.models", "TextPart"),
    "create_a2a_card_signer": ("vertebra.agent.a2a.signing", "create_a2a_card_signer"),
    "get_owner_key": ("vertebra.agent.a2a.service", "get_owner_key"),
    "mount_a2a_grpc": ("vertebra.agent.a2a.grpc_routes", "mount_a2a_grpc"),
    "register_a2a_grpc": ("vertebra.agent.a2a.grpc_routes", "register_a2a_grpc"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
