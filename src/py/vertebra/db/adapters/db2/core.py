"""Native module loader, option normalizers, and Rust client/pool factories for IBM Db2 LUW."""

from typing import TYPE_CHECKING, Any

from vertebra.db.adapters.db2.config import _normalize_secmec, _normalize_security_option
from vertebra.db.driver._common import DB2_DIALECT_TAG, normalize_tls_profile
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.db.adapters.db2._native import AsyncDB2Client, AsyncDB2Pool, SyncDB2Client, SyncDB2Pool
    from vertebra.db.adapters.db2.config import DB2Config

__all__ = (
    "DB2_DIALECT_TAG",
    "DB2Core",
)


class DB2Core:
    """Option normalization and native ``vertebra.db.adapters.db2._native`` client and pool factories."""

    @staticmethod
    def require_native_module() -> Any:
        """Import and return ``vertebra.db.adapters.db2._native``, raising ``MissingDependencyError`` when absent."""
        return ensure_module(
            "vertebra.db.adapters.db2._native",
            package="vertebra-core[db2]",
            install_package="vertebra-core[db2]",
            extra="db2",
        )

    @staticmethod
    def normalize_security_option(value: str | None) -> str:
        """Return the canonical IBM security token (``none``, ``ssl``, ``kerberos``, or ``kerberos+ssl``)."""
        return _normalize_security_option(value)

    @staticmethod
    def normalize_secmec(value: str | int | None) -> str:
        """Return the canonical DRDA SECMEC token (``auto``, ``usridpwd``, ``usrencpwd``, or ``eusridpwd``)."""
        return _normalize_secmec(value)

    @staticmethod
    def normalize_tls_profile(value: object) -> str:
        """Validate and normalize the Db2 TLS profile, rejecting ``strict``."""
        return normalize_tls_profile(value, strict_unsupported_by="Db2")

    @classmethod
    def build_rust_kwargs(cls, config: "DB2Config") -> dict[str, Any]:
        """Map ``DB2Config`` fields to native ``vertebra.db.adapters.db2._native`` constructor keyword arguments."""
        normalized_security = cls.normalize_security_option(config.security)
        uses_token_auth = (
            config.krb_token is not None
            or config.token_provider is not None
            or normalized_security.startswith("kerberos")
        )
        kwargs: dict[str, Any] = {
            "host": config.host,
            "port": config.effective_port,
            "database": config.database,
            "user": config.user,
            "application_name": config.application_name,
            "security": normalized_security,
            "secmec": cls.normalize_secmec(config.secmec),
            "tls_enabled": config.effective_tls_enabled,
            "tls_profile": cls.normalize_tls_profile(config.tls_profile),
            "trust_server_certificate": config.trust_server_certificate,
            "connect_timeout_ms": config.connect_timeout_ms,
            "query_timeout_ms": config.query_timeout_ms,
            "pool_min_size": config.pool_min_size,
            "pool_max_size": config.pool_max_size,
            "statement_cache_capacity": config.statement_cache_size,
            "fetch_batch_size": config.fetch_batch_size,
            "lob_chunk_size": config.lob_chunk_size,
            "enable_lowercase_column_names": config.enable_lowercase_column_names,
        }
        if not uses_token_auth:
            kwargs["password"] = config.password
        if config.current_schema is not None:
            kwargs["current_schema"] = config.current_schema
        if config.ca_pem is not None:
            kwargs["ca_pem"] = config.ca_pem
        if config.server_name is not None:
            kwargs["server_name"] = config.server_name
        if config.krb_token is not None:
            kwargs["krb_token"] = config.krb_token
        if config.krb_principal is not None:
            kwargs["krb_principal"] = config.krb_principal
        if config.token_provider is not None:
            kwargs["token_provider"] = config.token_provider
        return kwargs

    @classmethod
    def create_sync_rust_client(cls, config: "DB2Config") -> "SyncDB2Client":
        """Instantiate a native ``vertebra.db.adapters.db2._native.SyncDB2Client`` from ``config``."""
        mod = cls.require_native_module()
        client: SyncDB2Client = mod.SyncDB2Client(**cls.build_rust_kwargs(config))
        return client

    @classmethod
    def create_async_rust_client(cls, config: "DB2Config") -> "AsyncDB2Client":
        """Instantiate a native ``vertebra.db.adapters.db2._native.AsyncDB2Client`` from ``config``."""
        mod = cls.require_native_module()
        client: AsyncDB2Client = mod.AsyncDB2Client(**cls.build_rust_kwargs(config))
        return client

    @classmethod
    def create_sync_rust_pool(cls, config: "DB2Config") -> "SyncDB2Pool":
        """Instantiate a native ``vertebra.db.adapters.db2._native.SyncDB2Pool`` from ``config``."""
        mod = cls.require_native_module()
        pool: SyncDB2Pool = mod.SyncDB2Pool(**cls.build_rust_kwargs(config))
        return pool

    @classmethod
    def create_async_rust_pool(cls, config: "DB2Config") -> "AsyncDB2Pool":
        """Instantiate a native ``vertebra.db.adapters.db2._native.AsyncDB2Pool`` from ``config``."""
        mod = cls.require_native_module()
        pool: AsyncDB2Pool = mod.AsyncDB2Pool(**cls.build_rust_kwargs(config))
        return pool
