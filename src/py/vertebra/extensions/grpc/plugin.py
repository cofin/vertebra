"""Vertebra InitPlugin wiring gRPC registries, handlers, native routes, and ASGI mounts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.extensions.grpc.framing import _DEFAULT_MAX_MESSAGE_BYTES
from vertebra.extensions.grpc.registry import GrpcServiceRegistry
from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Provider
from vertebra.framework.security import JWKSConfig, JWKSVerifier

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from vertebra.framework._app import Vertebra
    from vertebra.framework._config import AppConfig

__all__ = ("GrpcPlugin",)


class GrpcPlugin(InitPlugin):
    """Init plugin registering gRPC handlers, native streaming routes, ASGI mounts, and DI providers."""

    __slots__ = (
        "_jwks_verifier",
        "_mount_prefix",
        "_owns_jwks",
        "_registry",
        "_routes",
        "_state_key",
    )

    def __init__(
        self,
        registry: GrpcServiceRegistry | None = None,
        *,
        handlers: Sequence[Callable[..., Any]] = (),
        routes: Sequence[Any] = (),
        mount_prefix: str | None = None,
        max_message_bytes: int = _DEFAULT_MAX_MESSAGE_BYTES,
        jwks: JWKSConfig | JWKSVerifier | None = None,
        auth_required: bool = False,
        state_key: str = "grpc_registry",
    ) -> None:
        """Initialize the gRPC plugin with a service registry, decorated handlers, or native routes.

        `max_message_bytes`, `jwks`, and `auth_required` configure the registry the plugin builds, so
        they are refused together with a caller-supplied registry.
        """
        if registry is not None and (
            jwks is not None or auth_required or max_message_bytes != _DEFAULT_MAX_MESSAGE_BYTES
        ):
            msg = (
                "GrpcPlugin accepts either a GrpcServiceRegistry or (max_message_bytes, jwks, auth_required), not both"
            )
            raise ValueError(msg)
        if isinstance(jwks, JWKSConfig):
            resolved_verifier: JWKSVerifier | None = JWKSVerifier(jwks)
            self._owns_jwks = True
        else:
            resolved_verifier = jwks
            self._owns_jwks = False
        self._jwks_verifier = resolved_verifier
        self._registry = (
            registry
            if registry is not None
            else GrpcServiceRegistry(
                max_message_bytes=max_message_bytes,
                jwks_verifier=resolved_verifier,
                auth_required=auth_required,
            )
        )
        for handler in handlers:
            self._registry.register(handler)
        self._routes = tuple(routes)
        self._mount_prefix = mount_prefix
        self._state_key = state_key

    @property
    def registry(self) -> GrpcServiceRegistry:
        """Return the managed GrpcServiceRegistry."""
        return self._registry

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register GrpcServiceRegistry in state/DI, attach native routes, and schedule mounts."""
        app_config.state[self._state_key] = self._registry
        app_config.state["grpc_plugin"] = self
        app_config.dependencies.setdefault(
            GrpcServiceRegistry,
            Provider.value(self._registry, key=GrpcServiceRegistry, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._state_key,
            Provider.value(self._registry, key=self._state_key, scope="app"),
        )
        for route in self._routes:
            app_config.route_handlers.append(route)
        if self._mount_prefix is not None:
            app_config.on_app_ready.append(self._mount_on_app)
        if self._owns_jwks and self._jwks_verifier is not None:
            app_config.on_shutdown.append(self._close_jwks)
        return app_config

    def _mount_on_app(self, app: Vertebra) -> None:
        """Mount the GrpcServiceRegistry ASGI dispatcher at the configured prefix."""
        if self._mount_prefix is not None:
            app.mount(self._mount_prefix, self._registry.handle_asgi, protocol="asgi")

    async def _close_jwks(self) -> None:
        """Close plugin-owned JWKSVerifier HTTP clients during shutdown."""
        if self._jwks_verifier is not None:
            self._jwks_verifier.close()
            await self._jwks_verifier.aclose()
