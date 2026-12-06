"""Shared TLS profile normalization and dialer-aware driver construction helpers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final, Protocol, cast

from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.db.driver._common import BaseDatabaseConfig

__all__ = (
    "build_dialer_driver",
    "normalize_tls_profile",
)


def build_dialer_driver(config: BaseDatabaseConfig, registry: Any, *, sync: bool) -> Any:
    """Instantiate a sync or async driver with shared broker and optional cloud dialer.

    Args:
        config: Database configuration declaring driver classes, ``broker``, and ``to_cloud_dialer_config()``.
        registry: Optional ``DatabaseRegistry`` supplying shared broker and cloud dialer instances.
        sync: When ``True``, instantiate the synchronous driver; otherwise instantiate the async driver.

    Returns:
        Instantiated synchronous or asynchronous database driver.
    """
    sync_cls, async_cls = config.resolve_driver_classes()
    driver_cls = sync_cls if sync else async_cls
    dialer_config = cast("_DialerConfig", config)
    broker = dialer_config.broker if dialer_config.broker is not None else getattr(registry, "_broker", None)
    dialer = (
        registry.get_dialer(dialer_cfg, sync=sync)
        if registry is not None and (dialer_cfg := dialer_config.to_cloud_dialer_config()) is not None
        else None
    )
    return driver_cls(config, dialer=dialer, broker=broker)


def normalize_tls_profile(value: object, *, strict_unsupported_by: str | None = None) -> str:
    """Return the lowercase TLS profile name, rejecting invalid or unsupported values.

    Args:
        value: Raw TLS profile value from config, URL, or DSN options.
        strict_unsupported_by: Engine label when the driver does not support ``strict``.

    Returns:
        Normalized profile name (``"compatible"`` or ``"strict"``).

    Raises:
        ImproperConfigurationError: If ``value`` is not ``compatible`` or ``strict``, or if ``strict``
            is requested for an engine named by ``strict_unsupported_by``.
    """
    normalized = value.strip().lower() if isinstance(value, str) else ""
    if normalized not in _VALID_TLS_PROFILES:
        msg = f"invalid TLS profile {value!r}: expected `compatible` or `strict`"
        raise ImproperConfigurationError(msg)
    if normalized == "strict" and strict_unsupported_by is not None:
        msg = (
            f"tls_profile `strict` is not available for the {strict_unsupported_by} driver: "
            "its TLS setup does not expose protocol version or key exchange group selection; "
            "use `compatible`"
        )
        raise ImproperConfigurationError(msg)
    return normalized


_VALID_TLS_PROFILES: Final[frozenset[str]] = frozenset({"compatible", "strict"})


class _DialerConfig(Protocol):
    """Structural contract for configs that expose broker and cloud dialer settings."""

    broker: Any

    def to_cloud_dialer_config(self) -> Any:
        """Return a cloud dialer config when enabled, else ``None``."""
