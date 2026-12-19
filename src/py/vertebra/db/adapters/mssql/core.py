"""SQL Server (TDS 7.4) `@P1` placeholder rewriter, client factory, and Arrow helpers."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Final

from vertebra import _vertebra
from vertebra.db.arrow import ArrowCursor, _table_to_rows_and_cols, is_arrow_bulk_input
from vertebra.db.driver._common import MSSQL_DIALECT_TAG, normalize_tls_profile
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.mssql._native import AsyncMSSQLClient, SyncMSSQLClient
    from vertebra.db.adapters.mssql.config import MSSQLConfig

__all__ = (
    "MSSQL_DIALECT_TAG",
    "MSSQLCore",
    "rewrite_mssql_placeholders",
)

_DEFAULT_MSSQL_DSN: Final[str] = "mssql://127.0.0.1:1433/master"


class MSSQLCore:
    """T-SQL placeholder translation, native client construction, and Arrow coercion helpers."""

    @staticmethod
    def normalize_tls_profile(value: object) -> str:
        """Return the lowercase TLS profile name, rejecting values other than `compatible` and `strict`."""
        return normalize_tls_profile(value)

    @staticmethod
    def require_native_module() -> Any:
        """Import and return `vertebra.db.adapters.mssql._native`, raising `MissingDependencyError` when absent."""
        return ensure_module(
            "vertebra.db.adapters.mssql._native",
            package="vertebra-core[mssql]",
            install_package="vertebra-core[mssql]",
            extra="mssql",
        )

    @classmethod
    def create_sync_rust_client(
        cls,
        config: "MSSQLConfig",
        *,
        dialer: Any = None,
        aad_token: str | None = None,
    ) -> "SyncMSSQLClient":
        """Instantiate the native Rust `SyncMSSQLClient` from `config` and optional `dialer`."""
        mssql_mod = cls.require_native_module()
        if aad_token is not None:
            resolved_token: str | None = aad_token
        elif config.aad_token is not None:
            resolved_token = config.aad_token
        else:
            resolved_token = config.resolve_aad_token_sync()
        kwargs = cls._build_rust_client_kwargs(config, dialer=dialer, aad_token=resolved_token)
        client: SyncMSSQLClient = mssql_mod.SyncMSSQLClient(cls._resolve_effective_dsn(config), **kwargs)
        return client

    @classmethod
    def create_async_rust_client(
        cls,
        config: "MSSQLConfig",
        *,
        dialer: Any = None,
        aad_token: str | None = None,
        resolve_token: bool = True,
    ) -> "AsyncMSSQLClient":
        """Instantiate the native Rust `AsyncMSSQLClient` from `config` and optional `dialer`."""
        mssql_mod = cls.require_native_module()
        if aad_token is not None:
            resolved_token: str | None = aad_token
        elif config.aad_token is not None:
            resolved_token = config.aad_token
        elif resolve_token:
            resolved_token = config.resolve_aad_token_sync()
        else:
            resolved_token = None
        kwargs = cls._build_rust_client_kwargs(config, dialer=dialer, aad_token=resolved_token)
        client: AsyncMSSQLClient = mssql_mod.AsyncMSSQLClient(cls._resolve_effective_dsn(config), **kwargs)
        return client

    @staticmethod
    def _resolve_effective_dsn(config: "MSSQLConfig") -> str | None:
        """Omit the default `:1433` DSN string when a named instance or dynamic port is configured."""
        if config.dsn == _DEFAULT_MSSQL_DSN and (config.instance_name is not None or config.port is None):
            return None
        return config.dsn

    @staticmethod
    def is_auth_rejection(exc: BaseException) -> bool:
        """Return True when `exc` represents a SQL Server login or FEDAUTH rejection."""
        vendor_code = getattr(exc, "vendor_code", None)
        if vendor_code == 18456:
            return True
        sqlstate = getattr(exc, "sqlstate", None)
        if sqlstate == "28000":
            return True
        detail = str(exc).lower()
        return "login failed" in detail or "fedauth" in detail or "18456" in detail

    @staticmethod
    def coerce_arrow_source(
        data: Any,
        columns: Sequence[str] | None = None,
    ) -> tuple[Any, list[str] | None]:
        """Coerce an `ArrowCursor`, Arrow IPC buffer, SHM segment name, or row sequence for `load_from_arrow`."""
        col_list = [str(c) for c in columns] if columns is not None else None
        if isinstance(data, str):
            return (data if data.strip() else None), col_list
        if isinstance(data, bytes):
            return (data if len(data) > 0 else None), col_list
        if isinstance(data, (bytearray, memoryview)):
            raw = bytes(data)
            return (raw if len(raw) > 0 else None), col_list
        if isinstance(data, ArrowCursor):
            for col in data._columns:
                validate_identifier(str(col), "column", allow_dots=False)
            if data._shm_cursor is not None:
                return data._shm_cursor, col_list
            view = data.buffer_view()
            if len(view) > 0:
                return bytes(view), col_list
            if not data._rows:
                return None, col_list
            cur = ArrowCursor.from_rows(
                data._rows,
                col_list or data._columns,
                threshold_rows=10_000_000,
            )
            return bytes(cur.buffer_view()), col_list
        if hasattr(data, "shm_name") or hasattr(data, "to_ipc_bytes"):
            return data, col_list
        if is_arrow_bulk_input(data):
            schema = getattr(data, "schema", None)
            if schema is not None and col_list is None:
                for field_name in getattr(schema, "names", ()):
                    validate_identifier(str(field_name), "column", allow_dots=False)
            num_rows = getattr(data, "num_rows", None)
            if isinstance(num_rows, int) and not isinstance(num_rows, bool) and num_rows == 0:
                return None, col_list
            return data, col_list

        rows, inferred_cols = _table_to_rows_and_cols(data, columns)
        for col in inferred_cols:
            validate_identifier(str(col), "column", allow_dots=False)
        if not rows or not inferred_cols:
            return None, col_list
        cur = ArrowCursor.from_rows(
            rows,
            inferred_cols,
            threshold_rows=10_000_000,
        )
        effective_cols = col_list if col_list is not None else [str(c) for c in inferred_cols]
        return bytes(cur.buffer_view()), effective_cols

    @staticmethod
    def rewrite_placeholders(sql: str) -> tuple[str, int]:
        """Rewrite `?`, `$1`/`$2`, and `@P1`/`@p1` placeholders to T-SQL `@P1, @P2, ...` outside quotes, brackets, and comments."""
        rewritten, count = _vertebra.rewrite_mssql_placeholders(sql)
        return str(rewritten), int(count)

    @classmethod
    def _build_rust_client_kwargs(
        cls,
        config: "MSSQLConfig",
        *,
        dialer: Any = None,
        aad_token: str | None = None,
    ) -> dict[str, Any]:
        max_overflow = max(0, int(config.pool_max_size) - max(1, int(config.pool_min_size)))
        (
            cloudsql_instance,
            cloudsql_ip_type,
            cloudsql_auth_type,
            ca_pem,
            client_cert_pem,
            client_key_pem,
        ) = cls._resolve_dialer_fields(config, dialer)
        return {
            "host": config.host,
            "port": config.port,
            "instance_name": config.instance_name,
            "database": config.database,
            "user": config.user,
            "password": config.password,
            "application_name": config.application_name,
            "encryption": config.encryption,
            "trust_server_certificate": config.trust_server_certificate,
            "tls_profile": config.tls_profile,
            "ca_pem": ca_pem,
            "client_cert_pem": client_cert_pem,
            "client_key_pem": client_key_pem,
            "server_name": config.server_name,
            "connect_timeout_ms": max(1, int(config.connect_timeout_ms)),
            "query_timeout_ms": max(1, int(config.query_timeout_ms)),
            "pool_size": max(1, int(config.pool_min_size)),
            "max_overflow": max_overflow,
            "statement_cache_capacity": max(0, int(config.statement_cache_size)),
            "read_only_intent": bool(config.read_only_intent),
            "cloudsql_instance": cloudsql_instance,
            "cloudsql_ip_type": cloudsql_ip_type,
            "cloudsql_auth_type": cloudsql_auth_type,
            "cloudsql_proxy_addr": config.cloudsql_proxy_addr,
            "aad_token": aad_token if aad_token is not None else config.aad_token,
        }

    @staticmethod
    def _resolve_dialer_fields(
        config: "MSSQLConfig",
        dialer: Any = None,
    ) -> tuple[str | None, str, str, bytes | None, bytes | None, bytes | None]:
        """Extract Cloud SQL instance, IP type, auth mode, and optional mTLS PEMs from `config` and `dialer`."""
        cloudsql_instance = config.cloud_sql_instance
        cloudsql_ip_type = config.cloudsql_ip_type
        cloudsql_auth_type = config.cloudsql_auth_type
        ca_pem = config.ca_pem.encode("utf-8") if isinstance(config.ca_pem, str) else config.ca_pem
        client_cert_pem = config.client_cert_pem
        client_key_pem = config.client_key_pem

        if dialer is not None:
            dialer_cfg = getattr(dialer, "config", None)
            if dialer_cfg is not None and not cloudsql_instance:
                cloudsql_instance = getattr(dialer_cfg, "instance_connection_name", None)
                cloudsql_ip_type = str(getattr(dialer_cfg, "ip_type", cloudsql_ip_type))
                if getattr(dialer_cfg, "enable_iam_auth", False):
                    cloudsql_auth_type = "IAM"
            bundle = getattr(dialer, "_cached_cert_bundle", None)
            if bundle is not None:
                if ca_pem is None:
                    ca_pem = getattr(bundle, "ca_cert_pem", None)
                if client_cert_pem is None:
                    client_cert_pem = getattr(bundle, "client_cert_pem", None)
                if client_key_pem is None:
                    client_key_pem = getattr(bundle, "private_key_pem", None)

        return (
            cloudsql_instance,
            cloudsql_ip_type,
            cloudsql_auth_type,
            ca_pem,
            client_cert_pem,
            client_key_pem,
        )


def rewrite_mssql_placeholders(sql: str) -> tuple[str, int]:
    """Rewrite `?` and `$1`/`$2` placeholders to T-SQL `@P1, @P2, ...` outside quotes, brackets, and comments."""
    return MSSQLCore.rewrite_placeholders(sql)
