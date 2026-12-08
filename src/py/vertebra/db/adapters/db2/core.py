"""Native module loader, option normalizers, and Rust client/pool factories for IBM Db2 LUW."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.db.adapters.db2.config import _normalize_secmec, _normalize_security_option
from vertebra.db.driver._common import DB2_DIALECT_TAG, normalize_tls_profile
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra._db2 import AsyncDb2Client, AsyncDb2Pool, SyncDb2Client, SyncDb2Pool
    from vertebra.db.adapters.db2.config import Db2Config

__all__ = (
    "DB2_DIALECT_TAG",
    "Db2Core",
)


class Db2Core:
    """Option normalization and native ``vertebra._db2`` client and pool factories."""

    @staticmethod
    def require_native_module() -> Any:
        """Import and return ``vertebra._db2``, raising ``MissingDependencyError`` when absent."""
        return ensure_module(
            "vertebra._db2",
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
    def build_rust_kwargs(cls, config: Db2Config) -> dict[str, Any]:
        """Map ``Db2Config`` fields to native ``vertebra._db2`` constructor keyword arguments."""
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
    def create_sync_rust_client(cls, config: Db2Config) -> SyncDb2Client:
        """Instantiate a native ``vertebra._db2.SyncDb2Client`` from ``config``."""
        mod = cls.require_native_module()
        client: SyncDb2Client = mod.SyncDb2Client(**cls.build_rust_kwargs(config))
        return client

    @classmethod
    def create_async_rust_client(cls, config: Db2Config) -> AsyncDb2Client:
        """Instantiate a native ``vertebra._db2.AsyncDb2Client`` from ``config``."""
        mod = cls.require_native_module()
        client: AsyncDb2Client = mod.AsyncDb2Client(**cls.build_rust_kwargs(config))
        return client

    @classmethod
    def create_sync_rust_pool(cls, config: Db2Config) -> SyncDb2Pool:
        """Instantiate a native ``vertebra._db2.SyncDb2Pool`` from ``config``."""
        mod = cls.require_native_module()
        pool: SyncDb2Pool = mod.SyncDb2Pool(**cls.build_rust_kwargs(config))
        return pool

    @classmethod
    def create_async_rust_pool(cls, config: Db2Config) -> AsyncDb2Pool:
        """Instantiate a native ``vertebra._db2.AsyncDb2Pool`` from ``config``."""
        mod = cls.require_native_module()
        pool: AsyncDb2Pool = mod.AsyncDb2Pool(**cls.build_rust_kwargs(config))
        return pool
