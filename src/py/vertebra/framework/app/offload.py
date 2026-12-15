"""Build the native ingress configuration."""

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.framework.exceptions import ExceptionHandler
from vertebra.framework.params import LayerParameters
from vertebra.utils.module_loader import import_module

if TYPE_CHECKING:
    from vertebra.framework.app.core import Vertebra
    from vertebra.server.offload import OffloadPlan

__all__ = ("_RouteLayers", "build_offload_plan", "serialize_offload_config_json")


class _RouteLayers(msgspec.Struct, frozen=True):
    """Route-own layer overrides captured before merging application-level layers."""

    exception_handlers: dict[int | type[Exception], ExceptionHandler]
    guards: tuple[Callable[..., Any], ...]
    opt: dict[str, Any]
    parameters: LayerParameters
    type_encoders: dict[Any, Callable[[Any], Any]]


def build_offload_plan(app: "Vertebra") -> "OffloadPlan | None":
    """Build a framework-neutral Rust ``OffloadPlan`` from configured native offload policies."""
    cors_spec = app._cors_config.to_offload_spec() if app._cors_config is not None else None
    compression_spec = app._compression_config.to_offload_spec() if app._compression_config is not None else None
    proxy_spec = app._proxy_headers_config.to_offload_spec() if app._proxy_headers_config is not None else None
    hosts_spec = app._allowed_hosts_config.to_offload_spec() if app._allowed_hosts_config is not None else None
    logging_spec = (
        app._request_logging_config.to_offload_spec()
        if app._request_logging_config is not None and app._request_logging_config.can_offload_to_rust
        else None
    )
    jwks_spec = app._jwks_config
    if (
        cors_spec is None
        and compression_spec is None
        and proxy_spec is None
        and hosts_spec is None
        and logging_spec is None
        and jwks_spec is None
        and not app._static_mounts
    ):
        return None
    offload_mod = import_module("vertebra.server.offload")
    return cast(
        "OffloadPlan",
        offload_mod.OffloadPlan(
            compression=compression_spec,
            cors=cors_spec,
            static_mounts=app._static_mounts,
            openapi=None,
            proxy_headers=proxy_spec,
            allowed_hosts=hosts_spec,
            request_logging=logging_spec,
            jwks=jwks_spec,
        ),
    )


def serialize_offload_config_json(app: "Vertebra") -> str | None:
    """Serialized JSON offload plan consumed by ``vertebra-http`` via ``VERTEBRA_OFFLOAD_CONFIG``."""
    plan = app.build_offload_plan()
    return plan.to_server_config_json() if plan is not None else None
