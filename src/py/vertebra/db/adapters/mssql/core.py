"""SQL Server (TDS 7.4) `@P1` placeholder rewriter, client factory, and Arrow helpers."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from vertebra.db.arrow import ArrowCursor, _table_to_rows_and_cols, is_arrow_bulk_input
from vertebra.db.driver._common import MSSQL_DIALECT_TAG
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra._mssql import AsyncMSSQLClient, SyncMSSQLClient
    from vertebra.db.adapters.mssql.config import MSSQLConfig

__all__ = (
    "MSSQL_DIALECT_TAG",
    "MSSQLCore",
    "rewrite_mssql_placeholders",
)


class MSSQLCore:
    """T-SQL placeholder translation, native client construction, and Arrow coercion helpers."""

    @staticmethod
    def normalize_tls_profile(value: object) -> str:
        """Return the lowercase TLS profile name, rejecting values other than `compatible` and `strict`."""
        normalized = value.strip().lower() if isinstance(value, str) else ""
        if normalized not in {"compatible", "strict"}:
            msg = f"invalid TLS profile {value!r}: expected `compatible` or `strict`"
            raise ImproperConfigurationError(msg)
        return normalized

    @staticmethod
    def require_native_module() -> Any:
        """Import and return `vertebra._mssql`, raising `MissingDependencyError` when absent."""
        return ensure_module(
            "vertebra._mssql",
            package="vertebra-core[mssql]",
            install_package="vertebra-core[mssql]",
            extra="mssql",
        )

    @classmethod
    def create_sync_rust_client(
        cls,
        config: MSSQLConfig,
        *,
        dialer: Any = None,
        aad_token: str | None = None,
    ) -> SyncMSSQLClient:
        """Instantiate the native Rust `SyncMSSQLClient` from `config` and optional `dialer`."""
        mssql_mod = cls.require_native_module()
        resolved_token = aad_token if aad_token is not None else config.resolve_aad_token_sync()
        kwargs = cls._build_rust_client_kwargs(config, dialer=dialer, aad_token=resolved_token)
        client: SyncMSSQLClient = mssql_mod.SyncMSSQLClient(config.dsn, **kwargs)
        return client

    @classmethod
    def create_async_rust_client(
        cls,
        config: MSSQLConfig,
        *,
        dialer: Any = None,
        aad_token: str | None = None,
        resolve_token: bool = True,
    ) -> AsyncMSSQLClient:
        """Instantiate the native Rust `AsyncMSSQLClient` from `config` and optional `dialer`."""
        mssql_mod = cls.require_native_module()
        if aad_token is not None:
            resolved_token: str | None = aad_token
        elif resolve_token:
            resolved_token = config.resolve_aad_token_sync()
        else:
            resolved_token = None
        kwargs = cls._build_rust_client_kwargs(config, dialer=dialer, aad_token=resolved_token)
        client: AsyncMSSQLClient = mssql_mod.AsyncMSSQLClient(config.dsn, **kwargs)
        return client

    @classmethod
    def _build_rust_client_kwargs(
        cls,
        config: MSSQLConfig,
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
            "port": int(config.port),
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
            "aad_token": aad_token,
        }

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
        mssql_mod = import_optional("vertebra._mssql")
        if mssql_mod is not None and hasattr(mssql_mod, "rewrite_mssql_placeholders"):
            rewritten, count = mssql_mod.rewrite_mssql_placeholders(sql)
            return str(rewritten), int(count)

        native = import_optional("vertebra._vertebra")
        if native is not None and hasattr(native, "rewrite_mssql_placeholders"):
            rewritten, count = native.rewrite_mssql_placeholders(sql)
            return str(rewritten), int(count)

        out: list[str] = []
        state = "NORMAL"
        i = 0
        n = len(sql)
        seq_index = 0
        max_param = 0

        while i < n:
            ch = sql[i]
            if state == "NORMAL":
                if ch == "'":
                    out.append(ch)
                    state = "SINGLE_QUOTE"
                    i += 1
                elif ch == '"':
                    out.append(ch)
                    state = "DOUBLE_QUOTE"
                    i += 1
                elif ch == "[":
                    out.append(ch)
                    state = "BRACKET"
                    i += 1
                elif ch == "-" and i + 1 < n and sql[i + 1] == "-":
                    out.append("--")
                    state = "LINE_COMMENT"
                    i += 2
                elif ch == "/" and i + 1 < n and sql[i + 1] == "*":
                    out.append("/*")
                    state = "BLOCK_COMMENT"
                    i += 2
                elif ch == "?":
                    seq_index += 1
                    max_param = max(max_param, seq_index)
                    out.append(f"@P{seq_index}")
                    i += 1
                elif ch == "$" and i + 1 < n and sql[i + 1].isdigit() and sql[i + 1] != "0":
                    j = i + 1
                    while j < n and sql[j].isdigit():
                        j += 1
                    num = int(sql[i + 1 : j])
                    seq_index = max(seq_index, num)
                    max_param = max(max_param, num)
                    out.append(f"@P{num}")
                    i = j
                elif (
                    ch == "@"
                    and (i == 0 or not (sql[i - 1].isascii() and (sql[i - 1].isalnum() or sql[i - 1] in "_@")))
                    and i + 2 < n
                    and sql[i + 1] in ("P", "p")
                    and sql[i + 2].isascii()
                    and sql[i + 2].isdigit()
                    and sql[i + 2] != "0"
                ):
                    j = i + 2
                    while j < n and sql[j].isascii() and sql[j].isdigit():
                        j += 1
                    at_boundary = j == n or not (sql[j].isascii() and (sql[j].isalnum() or sql[j] in "_$#@"))
                    if at_boundary:
                        num = int(sql[i + 2 : j])
                        seq_index = max(seq_index, num)
                        max_param = max(max_param, num)
                        out.append(f"@P{num}")
                        i = j
                    else:
                        out.append(ch)
                        i += 1
                else:
                    out.append(ch)
                    i += 1
            elif state == "SINGLE_QUOTE":
                out.append(ch)
                if ch == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        out.append("'")
                        i += 2
                    else:
                        state = "NORMAL"
                        i += 1
                else:
                    i += 1
            elif state == "DOUBLE_QUOTE":
                out.append(ch)
                if ch == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        out.append('"')
                        i += 2
                    else:
                        state = "NORMAL"
                        i += 1
                else:
                    i += 1
            elif state == "BRACKET":
                out.append(ch)
                if ch == "]":
                    if i + 1 < n and sql[i + 1] == "]":
                        out.append("]")
                        i += 2
                    else:
                        state = "NORMAL"
                        i += 1
                else:
                    i += 1
            elif state == "LINE_COMMENT":
                out.append(ch)
                i += 1
                if ch == "\n":
                    state = "NORMAL"
            elif state == "BLOCK_COMMENT":
                if ch == "*" and i + 1 < n and sql[i + 1] == "/":
                    out.append("*/")
                    state = "NORMAL"
                    i += 2
                else:
                    out.append(ch)
                    i += 1

        return "".join(out), max_param

    @staticmethod
    def _resolve_dialer_fields(
        config: MSSQLConfig,
        dialer: Any = None,
    ) -> tuple[str | None, str, str, bytes | None, bytes | None, bytes | None]:
        """Extract Cloud SQL instance, IP type, auth mode, and optional mTLS PEMs from `config` and `dialer`."""
        cloudsql_instance = config.cloud_sql_instance
        cloudsql_ip_type = config.cloudsql_ip_type
        cloudsql_auth_type = config.cloudsql_auth_type
        ca_pem = config.ca_pem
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
