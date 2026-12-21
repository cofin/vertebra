"""Vertebra InitPlugin wiring gRPC registries, handlers, discovery services, native routes, and ASGI mounts."""

from typing import TYPE_CHECKING, Any

from vertebra.extensions.grpc.discovery import (
    GrpcHealthService,
    GrpcReflectionService,
    register_health_service,
    register_reflection_service,
)
from vertebra.extensions.grpc.registry import GrpcServiceRegistry
from vertebra.framework.di import Provider
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.security import JWKSConfig, JWKSVerifier
from vertebra.utils.grpc import DEFAULT_MAX_MESSAGE_BYTES

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from vertebra.extensions.grpc.status import GrpcInterceptor
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig

__all__ = ("GrpcPlugin",)


class GrpcPlugin(InitPlugin):
    """Init plugin registering gRPC handlers, discovery services, native routes, ASGI mounts, and DI providers."""

    __slots__ = (
        "_health_service",
        "_jwks_verifier",
        "_mount_prefix",
        "_owns_jwks",
        "_reflection_service",
        "_registry",
        "_routes",
        "_state_key",
    )

    def __init__(
        self,
        registry: GrpcServiceRegistry | None = None,
        *,
        handlers: "Sequence[Callable[..., Any]]" = (),
        routes: "Sequence[Any]" = (),
        mount_prefix: str | None = None,
        max_message_bytes: int | None = DEFAULT_MAX_MESSAGE_BYTES,
        jwks: JWKSConfig | JWKSVerifier | None = None,
        auth_required: bool = False,
        compression: bool = True,
        interceptors: "Sequence[GrpcInterceptor]" = (),
        health: bool = False,
        reflection: bool = False,
        state_key: str = "grpc_registry",
    ) -> None:
        """Initialize the gRPC plugin with a service registry, decorated handlers, or native routes.

        ``max_message_bytes``, ``jwks``, ``auth_required``, ``compression``, and ``interceptors``
        configure the registry the plugin builds, so nondefault values are refused together with a
        caller-supplied registry.
        """
        if registry is not None and (
            jwks is not None
            or auth_required
            or max_message_bytes != DEFAULT_MAX_MESSAGE_BYTES
            or not compression
            or bool(interceptors)
        ):
            raise ValueError(
                "GrpcPlugin accepts either a GrpcServiceRegistry or "
                "(max_message_bytes, jwks, auth_required, compression, interceptors), not both"
            )
        self._owns_jwks = isinstance(jwks, JWKSConfig)
        self._jwks_verifier: JWKSVerifier | None = JWKSVerifier(jwks) if isinstance(jwks, JWKSConfig) else jwks
        if registry is not None:
            self._registry = registry
            if mount_prefix:
                self._registry.set_mount_prefix(mount_prefix)
        else:
            self._registry = GrpcServiceRegistry(
                max_message_bytes=max_message_bytes,
                jwks_verifier=self._jwks_verifier,
                auth_required=auth_required,
                compression=compression,
                interceptors=interceptors,
                mount_prefix=mount_prefix or "",
            )
        for handler in handlers:
            self._registry.register(handler)
        self._health_service: GrpcHealthService | None = register_health_service(self._registry) if health else None
        self._reflection_service: GrpcReflectionService | None = (
            register_reflection_service(self._registry) if reflection else None
        )
        self._routes = tuple(routes)
        self._mount_prefix = mount_prefix
        self._state_key = state_key

    @property
    def registry(self) -> GrpcServiceRegistry:
        """Managed ``GrpcServiceRegistry``."""
        return self._registry

    @property
    def health_service(self) -> GrpcHealthService | None:
        """Registered ``grpc.health.v1.Health`` controller when ``health=True``."""
        return self._health_service

    @property
    def reflection_service(self) -> GrpcReflectionService | None:
        """Registered ``grpc.reflection.v1alpha.ServerReflection`` controller when ``reflection=True``."""
        return self._reflection_service

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register ``GrpcServiceRegistry`` in state/DI, attach native routes, and schedule mounts."""
        app_config.state[self._state_key] = self._registry
        app_config.state["grpc_plugin"] = self
        for key in (GrpcServiceRegistry, self._state_key):
            app_config.dependencies.setdefault(key, Provider.value(self._registry, key=key, scope="app"))
        app_config.route_handlers.extend(self._routes)
        if self._mount_prefix is not None:
            app_config.on_app_ready.append(self._mount_on_app)
        if self._health_service is not None:
            app_config.on_shutdown.append(self._shutdown_health)
        if self._owns_jwks and self._jwks_verifier is not None:
            app_config.on_shutdown.append(self._close_jwks)
        return app_config

    def _mount_on_app(self, app: "Vertebra") -> None:
        if self._mount_prefix is not None:
            app.mount(self._mount_prefix, self._registry.handle_asgi, protocol="asgi")

    async def _shutdown_health(self) -> None:
        if self._health_service is not None:
            self._health_service.shutdown()

    async def _close_jwks(self) -> None:
        if self._jwks_verifier is not None:
            self._jwks_verifier.close()
            await self._jwks_verifier.aclose()
