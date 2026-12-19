"""Security guard dependency inspection helpers."""

from collections.abc import Mapping
from typing import TYPE_CHECKING

from vertebra.framework.di import Provider
from vertebra.framework.security.principal import Principal, SecurityContext

if TYPE_CHECKING:
    from vertebra.framework.di import DependencyKey

__all__ = ("collect_guard_security_keys",)


def collect_guard_security_keys(providers: "Mapping[DependencyKey, Provider]") -> "list[DependencyKey]":
    """Return the first non-seed security provider key consulted when evaluating security guards."""
    candidates: tuple[DependencyKey, ...] = (SecurityContext, "security_context", Principal, "principal")
    for key in candidates:
        provider = providers.get(key)
        if provider is not None and not provider.is_seed:
            return [key]
    return []
