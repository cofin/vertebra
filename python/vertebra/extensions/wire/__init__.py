"""Wire protocol servers (PGWire v3.0, Delta Sharing REST, and Arrow Flight / Flight SQL) backed by ``vertebra-wire``."""

from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import ensure_module, lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.wire.delta_sharing import (
        DeltaSharingConfig,
        DeltaSharingPresignConfig,
        DeltaSharingProfile,
        DeltaSharingServer,
    )
    from vertebra.extensions.wire.flight import (
        FlightAuthConfig,
        FlightConfig,
        FlightServer,
        FlightSqlServer,
        FlightTlsConfig,
    )
    from vertebra.extensions.wire.pgwire import (
        PgWireAuthConfig,
        PgWireConfig,
        PgWireServer,
        PgWireTlsConfig,
    )

__all__ = (
    "DeltaSharingConfig",
    "DeltaSharingPresignConfig",
    "DeltaSharingProfile",
    "DeltaSharingServer",
    "FlightAuthConfig",
    "FlightConfig",
    "FlightServer",
    "FlightSqlServer",
    "FlightTlsConfig",
    "PgWireAuthConfig",
    "PgWireConfig",
    "PgWireServer",
    "PgWireTlsConfig",
    "ensure_native_module",
)

_PGWIRE_EXPORTS = (
    "PgWireAuthConfig",
    "PgWireConfig",
    "PgWireServer",
    "PgWireTlsConfig",
)
_DELTA_SHARING_EXPORTS = (
    "DeltaSharingConfig",
    "DeltaSharingPresignConfig",
    "DeltaSharingProfile",
    "DeltaSharingServer",
)
_FLIGHT_EXPORTS = (
    "FlightAuthConfig",
    "FlightConfig",
    "FlightServer",
    "FlightSqlServer",
    "FlightTlsConfig",
)

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    **{symbol: ("vertebra.extensions.wire.pgwire", symbol) for symbol in _PGWIRE_EXPORTS},
    **{symbol: ("vertebra.extensions.wire.delta_sharing", symbol) for symbol in _DELTA_SHARING_EXPORTS},
    **{symbol: ("vertebra.extensions.wire.flight", symbol) for symbol in _FLIGHT_EXPORTS},
}


def ensure_native_module() -> Any:
    """Import and return ``vertebra.extensions.wire._native`` or raise ``MissingDependencyError``.

    Returns:
        The compiled ``vertebra.extensions.wire._native`` extension module.

    Raises:
        MissingDependencyError: When the optional ``vertebra-wire`` wheel is not installed.
    """
    return ensure_module(
        "vertebra.extensions.wire._native",
        package="vertebra-core[wire]",
        extra="wire",
    )


__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_EXPORTS)
