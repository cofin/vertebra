"""Agent-to-Agent (A2A) 1.0 protocol models, service, HTTP handlers, and signing.

This package provides a spec-conformant implementation of the A2A 1.0 protocol
for inter-agent communication, discovery, streaming, and task coordination.
"""

from typing import TYPE_CHECKING

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.interactions import InteractionsApiTransport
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
from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.a2a.grpc import register_a2a_grpc
    from vertebra.agent.a2a.grpc_routes import mount_a2a_grpc
    from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ARequestHandler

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
    "InteractionsApiTransport",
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


__getattr__, __dir__ = lazy_exports(
    __name__,
    __all__,
    {
        "A2ABindingsConfig": ("vertebra.agent.a2a.sdk", "A2ABindingsConfig"),
        "A2ARequestHandler": ("vertebra.agent.a2a.sdk", "A2ARequestHandler"),
        "mount_a2a_grpc": ("vertebra.agent.a2a.grpc_routes", "mount_a2a_grpc"),
        "register_a2a_grpc": ("vertebra.agent.a2a.grpc", "register_a2a_grpc"),
    },
)
