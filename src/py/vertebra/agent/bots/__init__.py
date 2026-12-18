"""Native chat bot structs, protocol, adapters, builders, and owner-scoped HITL router."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.bots.discord import (
        DiscordBotAdapter,
        DiscordBotConfig,
        build_discord_components,
        build_discord_modal,
    )
    from vertebra.agent.bots.gchat import (
        GOOGLE_CHAT_API_BASE_URL,
        GOOGLE_CHAT_BOT_SCOPE,
        GOOGLE_CHAT_ISSUER,
        GOOGLE_CHAT_JWKS_URL,
        GoogleChatBotAdapter,
        GoogleChatBotConfig,
        build_gchat_card_v2,
        build_gchat_message,
    )
    from vertebra.agent.bots.router import BotRouter, build_request_input_response
    from vertebra.agent.bots.slack import (
        SlackBotAdapter,
        SlackBotConfig,
        build_slack_blocks,
    )
    from vertebra.agent.bots.types import (
        BotActionButton,
        BotActionKind,
        BotActionStyle,
        BotAdapter,
        BotConfig,
        BotError,
        BotInteraction,
        BotMessage,
        BotPlatform,
        BotResponse,
        BotVerificationStatus,
        BotWebhookResponse,
        encode_hitl_action_id,
        format_bot_owner_id,
        format_bot_session_id,
        parse_hitl_action_id,
    )

__all__ = (
    "GOOGLE_CHAT_API_BASE_URL",
    "GOOGLE_CHAT_BOT_SCOPE",
    "GOOGLE_CHAT_ISSUER",
    "GOOGLE_CHAT_JWKS_URL",
    "BotActionButton",
    "BotActionKind",
    "BotActionStyle",
    "BotAdapter",
    "BotConfig",
    "BotError",
    "BotInteraction",
    "BotMessage",
    "BotPlatform",
    "BotResponse",
    "BotRouter",
    "BotVerificationStatus",
    "BotWebhookResponse",
    "DiscordBotAdapter",
    "DiscordBotConfig",
    "GoogleChatBotAdapter",
    "GoogleChatBotConfig",
    "SlackBotAdapter",
    "SlackBotConfig",
    "build_discord_components",
    "build_discord_modal",
    "build_gchat_card_v2",
    "build_gchat_message",
    "build_request_input_response",
    "build_slack_blocks",
    "encode_hitl_action_id",
    "format_bot_owner_id",
    "format_bot_session_id",
    "parse_hitl_action_id",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "BotActionButton": ("vertebra.agent.bots.types", "BotActionButton"),
    "BotActionKind": ("vertebra.agent.bots.types", "BotActionKind"),
    "BotActionStyle": ("vertebra.agent.bots.types", "BotActionStyle"),
    "BotAdapter": ("vertebra.agent.bots.types", "BotAdapter"),
    "BotConfig": ("vertebra.agent.bots.types", "BotConfig"),
    "BotError": ("vertebra.agent.bots.types", "BotError"),
    "BotInteraction": ("vertebra.agent.bots.types", "BotInteraction"),
    "BotMessage": ("vertebra.agent.bots.types", "BotMessage"),
    "BotPlatform": ("vertebra.agent.bots.types", "BotPlatform"),
    "BotResponse": ("vertebra.agent.bots.types", "BotResponse"),
    "BotRouter": ("vertebra.agent.bots.router", "BotRouter"),
    "BotVerificationStatus": ("vertebra.agent.bots.types", "BotVerificationStatus"),
    "BotWebhookResponse": ("vertebra.agent.bots.types", "BotWebhookResponse"),
    "DiscordBotAdapter": ("vertebra.agent.bots.discord", "DiscordBotAdapter"),
    "DiscordBotConfig": ("vertebra.agent.bots.discord", "DiscordBotConfig"),
    "GOOGLE_CHAT_API_BASE_URL": ("vertebra.agent.bots.gchat", "GOOGLE_CHAT_API_BASE_URL"),
    "GOOGLE_CHAT_BOT_SCOPE": ("vertebra.agent.bots.gchat", "GOOGLE_CHAT_BOT_SCOPE"),
    "GOOGLE_CHAT_ISSUER": ("vertebra.agent.bots.gchat", "GOOGLE_CHAT_ISSUER"),
    "GOOGLE_CHAT_JWKS_URL": ("vertebra.agent.bots.gchat", "GOOGLE_CHAT_JWKS_URL"),
    "GoogleChatBotAdapter": ("vertebra.agent.bots.gchat", "GoogleChatBotAdapter"),
    "GoogleChatBotConfig": ("vertebra.agent.bots.gchat", "GoogleChatBotConfig"),
    "SlackBotAdapter": ("vertebra.agent.bots.slack", "SlackBotAdapter"),
    "SlackBotConfig": ("vertebra.agent.bots.slack", "SlackBotConfig"),
    "build_discord_components": ("vertebra.agent.bots.discord", "build_discord_components"),
    "build_discord_modal": ("vertebra.agent.bots.discord", "build_discord_modal"),
    "build_gchat_card_v2": ("vertebra.agent.bots.gchat", "build_gchat_card_v2"),
    "build_gchat_message": ("vertebra.agent.bots.gchat", "build_gchat_message"),
    "build_request_input_response": ("vertebra.agent.bots.router", "build_request_input_response"),
    "build_slack_blocks": ("vertebra.agent.bots.slack", "build_slack_blocks"),
    "encode_hitl_action_id": ("vertebra.agent.bots.types", "encode_hitl_action_id"),
    "format_bot_owner_id": ("vertebra.agent.bots.types", "format_bot_owner_id"),
    "format_bot_session_id": ("vertebra.agent.bots.types", "format_bot_session_id"),
    "parse_hitl_action_id": ("vertebra.agent.bots.types", "parse_hitl_action_id"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
