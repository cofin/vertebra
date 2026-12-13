"""A2A caller ownership and wire serialization."""

from typing import Any, cast

from vertebra.agent.core.context import AgentContext
from vertebra.utils.serializers import to_json_builtins

__all__ = ("get_owner_key", "serialize_struct")


def get_owner_key(context: AgentContext | None) -> str:
    """Derive caller ownership key from AgentContext identity."""
    if context is not None:
        key = context.identity.owner_key()
        if key:
            return key
    return "default:anonymous"


def serialize_struct(obj: Any) -> dict[str, Any]:
    """Serialize msgspec Struct to a standard Python dictionary."""
    return cast("dict[str, Any]", to_json_builtins(obj))
