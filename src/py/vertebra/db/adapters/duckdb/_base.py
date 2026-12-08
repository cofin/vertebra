"""Shared no-I/O base class and helpers for DuckDB drivers."""

from __future__ import annotations

import itertools
from collections.abc import Callable, Sequence
from typing import Any, ClassVar, NoReturn

from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.duckdb.config import DuckDBConfig, DuckDBSecretConfig
from vertebra.db.adapters.duckdb.core import DUCKDB_DIALECT_TAG, DuckDBCore
from vertebra.db.arrow import (
    ArrowCursor,
    _table_to_rows_and_cols,
    is_arrow_bulk_input,
)
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.utils.text import validate_identifier

__all__ = (
    "_TX_SAVEPOINT_COUNTER",
    "_DuckDBDriverBase",
    "_bind_optional_client_method",
    "_raise_closed",
)

_TX_SAVEPOINT_COUNTER = itertools.count(1)


class _DuckDBDriverBase(CommonDriverMixin[DuckDBConfig]):
    """Shared no-I/O configuration, secret bookkeeping, and Arrow helpers for DuckDB drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "duckdb"
    dialect_tag: ClassVar[int] = DUCKDB_DIALECT_TAG

    _client: Any
    _dynamic_secrets: tuple[DuckDBSecretConfig, ...]
    _executed_bootstrap_statements: tuple[str, ...]
    _secret_generations: dict[str, int]
    _secret_refresh_times: dict[str, float]

    @property
    def executed_bootstrap_statements(self) -> tuple[str, ...]:
        """Return the post-initialization `SET` statements executed on startup."""
        return self._executed_bootstrap_statements

    @property
    def in_transaction(self) -> bool:
        """Return `True` when an explicit DuckDB transaction is active on the writer session."""
        client = self._client
        return bool(client.in_transaction) if client is not None else False

    @staticmethod
    def _resolve_duckdb_config(
        config: DuckDBConfig | None,
    ) -> tuple[DuckDBConfig, tuple[DuckDBSecretConfig, ...], tuple[DuckDBSecretConfig, ...], tuple[str, ...]]:
        """Validate `config` and return `(resolved, normalized_secrets, dynamic_secrets, bootstrap_statements)`."""
        resolved = config or DuckDBConfig()
        if int(resolved.pool_max_size) <= 0:
            msg = "DuckDB pool_max_size must be at least 1"
            raise InterfaceError(msg)
        normalized_secrets = resolved.normalized_secrets()
        dynamic_secrets = tuple(s for s in normalized_secrets if s.value_provider is not None)
        bootstrap_statements = tuple(resolved.bootstrap_statements())
        return resolved, normalized_secrets, dynamic_secrets, bootstrap_statements

    def _native_client_kwargs(
        self,
        normalized_secrets: Sequence[DuckDBSecretConfig],
    ) -> dict[str, Any]:
        """Build keyword arguments for native DuckDB client construction with config coercions intact."""
        init_stmts = [s.to_create_secret_sql() for s in normalized_secrets if s.value_provider is None]
        init_stmts.extend(self.config.init_statements)
        return {
            "read_only": self.config.read_only,
            "max_connections": int(self.config.pool_max_size),
            "max_memory_bytes": max(1, int(self.config.memory_limit_mb)) * 1024 * 1024,
            "threads": max(1, int(self.config.threads)),
            "temp_directory": self.config.temp_directory,
            "parquet_metadata_cache": bool(self.config.parquet_metadata_cache),
            "httpfs_connection_caching": bool(self.config.httpfs_connection_caching),
            "enable_http_metadata_cache": bool(self.config.enable_http_metadata_cache),
            "config": self.config.config or None,
            "extensions": list(self.config.extensions) or None,
            "init_statements": init_stmts or None,
        }

    def _require_client(self) -> Any:
        """Return the active native DuckDB client or raise `InterfaceError` when closed."""
        client = self._client
        if client is None:
            _raise_closed()
        return client

    def _secret_needs_refresh(
        self,
        secret: DuckDBSecretConfig,
        provider: Any,
        now_monotonic: float,
        *,
        force: bool,
    ) -> bool:
        """Return `True` when a dynamic secret provider is due for refresh."""
        key = secret.name.lower()
        provider_gen = DuckDBCore.probe_provider_generation(provider)
        provider_needs_refresh = DuckDBCore.probe_provider_needs_refresh(provider)
        last_refreshed = self._secret_refresh_times.get(key)
        applied_gen = self._secret_generations.get(key)
        interval_due = last_refreshed is None or (now_monotonic - last_refreshed) >= secret.effective_refresh_interval()
        gen_changed = provider_gen is not None and provider_gen != applied_gen
        return force or interval_due or provider_needs_refresh or gen_changed

    def _record_secret_refresh(
        self,
        secret: DuckDBSecretConfig,
        provider: Any,
        now_monotonic: float,
    ) -> None:
        """Record a successful dynamic secret refresh timestamp and provider generation."""
        key = secret.name.lower()
        self._secret_refresh_times[key] = now_monotonic
        updated_gen = DuckDBCore.probe_provider_generation(provider)
        if updated_gen is not None:
            self._secret_generations[key] = updated_gen

    @staticmethod
    def _validate_arrow_target(table_name: str, columns: Sequence[str] | None) -> list[str] | None:
        """Validate destination table and optional column identifiers for Arrow bulk ingestion."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        if columns is None:
            return None
        col_list: list[str] = []
        for col in columns:
            col_str = str(col)
            validate_identifier(col_str, "column", allow_dots=False)
            col_list.append(col_str)
        return col_list

    @staticmethod
    def _prepare_arrow_payload(
        data: Any,
        columns: Sequence[str] | None,
        col_list: list[str] | None,
    ) -> tuple[Any, list[str] | None] | None:
        """Prepare an Arrow bulk-load payload and validated column list, or `None` for empty tabular input."""
        schema = getattr(data, "schema", None)
        if is_arrow_bulk_input(data) or schema is not None:
            if schema is not None and col_list is None:
                for field_name in getattr(schema, "names", ()):
                    validate_identifier(str(field_name), "column", allow_dots=False)
            payload = data.buffer_view() if isinstance(data, ArrowCursor) and data.used_shm else data
            return payload, col_list

        rows, cols = _table_to_rows_and_cols(data, columns)
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        if not rows or not cols:
            return None
        dict_rows = [{str(col): DuckDBCore.normalize_param(row[idx]) for idx, col in enumerate(cols)} for row in rows]
        return dict_rows, [str(c) for c in cols]

    @staticmethod
    def _release_arrow_cursors(cursors: Sequence[Any], start_index: int) -> None:
        """Release any unconsumed native Arrow cursors starting at `start_index`."""
        for remaining in cursors[start_index:]:
            release_fn = getattr(remaining, "release", None)
            if callable(release_fn):
                release_fn()


def _bind_optional_client_method(client: Any, name: str) -> Callable[..., Any]:
    """Return a bound client method when present, or a deferred `AttributeError` raiser for partial test doubles."""
    method: Callable[..., Any] | None = getattr(client, name, None)
    if method is not None:
        return method

    def _missing(*args: Any, **kwargs: Any) -> NoReturn:
        msg = f"{type(client).__name__!r} object has no attribute {name!r}"
        raise AttributeError(msg)

    return _missing


def _raise_closed(*args: Any, **kwargs: Any) -> NoReturn:
    """Raise the closed-driver error in place of a native call."""
    msg = "DuckDB driver is closed"
    raise InterfaceError(msg)
