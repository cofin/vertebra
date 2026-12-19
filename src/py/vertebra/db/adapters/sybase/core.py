"""SAP ASE / Sybase (TDS 5.0) native module loader, normalizers, and client factories."""

from typing import TYPE_CHECKING, Any, Final

from vertebra.db.driver._common import SYBASE_DIALECT_TAG, normalize_tls_profile
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.db.adapters.sybase._native import AsyncSybaseClient, SyncSybaseClient
    from vertebra.db.adapters.sybase.config import SybaseConfig

__all__ = (
    "SYBASE_DIALECT_TAG",
    "SybaseCore",
    "rewrite_sybase_placeholders",
)


class SybaseCore:
    """Native module loader, option normalizers, placeholder rewriter, and client factories for Sybase ASE."""

    @staticmethod
    def require_native_module() -> Any:
        """Import and return ``vertebra.db.adapters.sybase._native``, raising ``MissingDependencyError`` when absent."""
        return ensure_module(
            "vertebra.db.adapters.sybase._native",
            package="vertebra-core[sybase]",
            install_package="vertebra-core[sybase]",
            extra="sybase",
        )

    @staticmethod
    def normalize_tls_profile(value: object) -> str:
        """Return the lowercase TLS profile name, rejecting values other than ``compatible`` and ``strict``."""
        return normalize_tls_profile(value)

    @staticmethod
    def normalize_password_encryption(value: object) -> str:
        """Return the normalized password encryption policy (``auto``, ``required``, or ``disabled``)."""
        normalized = value.strip().lower() if isinstance(value, str) else ""
        if normalized not in _VALID_PASSWORD_ENCRYPTION:
            msg = f"invalid password_encryption {value!r}: expected `auto`, `required`, or `disabled`"
            raise ImproperConfigurationError(msg)
        return normalized

    @classmethod
    def create_sync_rust_client(cls, config: "SybaseConfig") -> "SyncSybaseClient":
        """Instantiate the native Rust ``SyncSybaseClient`` from ``config``."""
        sybase_mod = cls.require_native_module()
        kwargs = cls._build_rust_client_kwargs(config)
        client: SyncSybaseClient = sybase_mod.SyncSybaseClient(config.dsn, **kwargs)
        return client

    @classmethod
    def create_async_rust_client(cls, config: "SybaseConfig") -> "AsyncSybaseClient":
        """Instantiate the native Rust ``AsyncSybaseClient`` from ``config``."""
        sybase_mod = cls.require_native_module()
        kwargs = cls._build_rust_client_kwargs(config)
        client: AsyncSybaseClient = sybase_mod.AsyncSybaseClient(config.dsn, **kwargs)
        return client

    @classmethod
    def rewrite_placeholders(cls, sql: str) -> tuple[str, int]:
        """Rewrite positional and named SQL placeholders to TDS 5.0 ``?`` parameters via the native module."""
        sybase_mod = cls.require_native_module()
        rewritten, count = sybase_mod.rewrite_sybase_placeholders(sql)
        return str(rewritten), int(count)

    @staticmethod
    def _build_rust_client_kwargs(config: "SybaseConfig") -> dict[str, Any]:
        """Build the single-session native client keyword arguments from ``config``."""
        return {
            "host": config.host,
            "port": int(config.port),
            "database": config.database,
            "user": config.user,
            "password": config.password,
            "application_name": config.application_name,
            "charset": config.charset,
            "packet_size": int(config.packet_size),
            "tls_mode": config.tls_mode,
            "tls_profile": config.tls_profile,
            "password_encryption": config.password_encryption,
            "ca_pem": config.ca_pem,
            "client_cert_pem": config.client_cert_pem,
            "client_key_pem": config.client_key_pem,
            "server_name": config.server_name,
            "connect_timeout_ms": max(1, int(config.connect_timeout_ms)),
            "query_timeout_ms": max(1, int(config.query_timeout_ms)),
            "statement_cache_capacity": max(0, int(config.statement_cache_capacity)),
            "enable_lowercase_column_names": config.enable_lowercase_column_names,
            "allow_plaintext_login": config.allow_plaintext_login,
        }


def rewrite_sybase_placeholders(sql: str) -> tuple[str, int]:
    """Rewrite positional and named SQL placeholders to TDS 5.0 ``?`` parameters."""
    return SybaseCore.rewrite_placeholders(sql)


_VALID_PASSWORD_ENCRYPTION: Final[frozenset[str]] = frozenset({"auto", "required", "disabled"})
