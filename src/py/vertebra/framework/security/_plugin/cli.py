"""Security CLI registration and guard dependency inspection."""

from collections.abc import Mapping
from typing import TYPE_CHECKING

from vertebra.framework.di import Provider
from vertebra.framework.security._principal import Principal, SecurityContext
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    import click

    from vertebra.framework.di import DependencyKey

__all__ = ("collect_guard_security_keys", "register_security_plugin_cli")


def collect_guard_security_keys(providers: "Mapping[DependencyKey, Provider]") -> "list[DependencyKey]":
    """Return the first non-seed security provider key consulted when evaluating security guards."""
    candidates: tuple[DependencyKey, ...] = (SecurityContext, "security_context", Principal, "principal")
    for key in candidates:
        provider = providers.get(key)
        if provider is not None and not provider.is_seed:
            return [key]
    return []


def register_security_plugin_cli(cli: "click.Group") -> None:
    """Register the ``vtb security`` command group on the root Click CLI."""
    security_cli = ensure_module("vertebra.cli.security")
    security_cli.register_security_cli(cli)
