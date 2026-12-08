"""Shared no-I/O base class for synchronous and asynchronous Google Cloud BigQuery drivers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, ClassVar

import msgspec

from vertebra._vertebra import LeaseBroker
from vertebra._vertebra import StatementCache as _RustStatementCache
from vertebra.db.adapters.bigquery.config import (
    BIGQUERY_DIALECT_TAG,
    BigQueryConfig,
)
from vertebra.db.adapters.bigquery.core import BigQueryCore
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.telemetry.db_propagation import SqlTracePropagator

__all__ = ("_BigQueryDriverBase",)


class _BigQueryDriverBase[ClientT](CommonDriverMixin[BigQueryConfig]):
    """Shared configuration, state accessors, and query preparation helpers for BigQuery drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "bigquery"
    dialect_tag: ClassVar[int] = BIGQUERY_DIALECT_TAG

    _client: ClientT | None
    _in_transaction: bool
    _last_query_metadata: dict[str, Any]
    _propagator: SqlTracePropagator
    _session_id: str | None
    _statement_cache: _RustStatementCache | None

    def __init__(
        self,
        config: BigQueryConfig | str | None = None,
        *,
        broker: LeaseBroker | None = None,
        statement_cache: _RustStatementCache | None = None,
        propagator: SqlTracePropagator | None = None,
        client: ClientT | None = None,
        **overrides: Any,
    ) -> None:
        """Initialize a BigQuery driver without performing network I/O."""
        if isinstance(config, str):
            resolved = BigQueryConfig.from_dsn(config, **overrides)
        elif isinstance(config, BigQueryConfig):
            resolved = msgspec.structs.replace(config, **overrides) if overrides else config
        else:
            dsn = overrides.pop("dsn", None)
            if isinstance(dsn, str) and dsn.startswith(("bigquery://", "bq://")):
                resolved = BigQueryConfig.from_dsn(dsn, **overrides)
            else:
                resolved = BigQueryConfig(**overrides)

        resolved_broker = broker or resolved.broker or LeaseBroker(max(1, resolved.pool_size * 4))
        super().__init__(resolved, broker=resolved_broker)
        object.__setattr__(
            self,
            "_statement_cache",
            statement_cache
            if statement_cache is not None
            else (_RustStatementCache(max(16, resolved.statement_cache_capacity)) if resolved.use_shm_cache else None),
        )
        object.__setattr__(self, "_propagator", propagator or SqlTracePropagator())
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_session_id", None)
        object.__setattr__(self, "_in_transaction", False)
        object.__setattr__(self, "_last_query_metadata", {})

    @property
    def project_id(self) -> str:
        """Return the effective Google Cloud project ID."""
        return self.config.effective_project_id()

    @property
    def dataset_id(self) -> str | None:
        """Return the effective default BigQuery dataset ID."""
        return self.config.effective_dataset_id()

    @property
    def session_id(self) -> str | None:
        """Return the active BigQuery multi-statement session ID, if any."""
        return self._session_id

    @property
    def in_transaction(self) -> bool:
        """Return whether a session-backed transaction is currently active."""
        return self._in_transaction

    @property
    def last_query_metadata(self) -> dict[str, Any]:
        """Return execution statistics from the most recent query job."""
        return dict(self._last_query_metadata)

    def _prepare_sql_and_params(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
    ) -> tuple[str, str | None]:
        """Look up or cache the SQL statement plan and encode bound parameters to JSON."""
        rewritten = sql
        if self._statement_cache is not None:
            raw_bytes = sql.encode("utf-8")
            plan = self._statement_cache.lookup(BIGQUERY_DIALECT_TAG, raw_bytes)
            if plan is not None and plan.compiled_sql:
                rewritten = plan.compiled_sql.decode("utf-8", errors="replace")
            else:
                param_count = len(parameters) if parameters is not None else 0
                self._statement_cache.insert(
                    BIGQUERY_DIALECT_TAG,
                    raw_bytes,
                    param_count,
                    raw_bytes,
                    b"",
                )
        params_json = BigQueryCore.encode_parameters_json(parameters)
        return rewritten, params_json

    def _encode_for_cursor(
        self,
        sql: str,
        parameters: Any,
    ) -> tuple[str, str | None]:
        """Encode SQL and parameters for the native BigQuery cursor callback."""
        return self._prepare_sql_and_params(sql, parameters)

    def _after_query(self, metadata: Mapping[str, Any]) -> None:
        """Record session state, last query statistics, and FinOps telemetry from job metadata."""
        session_id = metadata.get("session_id")
        if session_id:
            object.__setattr__(self, "_session_id", str(session_id))
        object.__setattr__(
            self,
            "_last_query_metadata",
            {
                "job_id": metadata.get("job_id"),
                "session_id": self._session_id,
                "total_rows": metadata.get("total_rows", 0),
                "total_bytes_processed": metadata.get("total_bytes_processed", 0),
                "total_bytes_billed": metadata.get("total_bytes_billed", 0),
                "slot_ms": metadata.get("slot_ms", 0),
                "cache_hit": metadata.get("cache_hit", False),
                "num_dml_affected_rows": metadata.get("num_dml_affected_rows"),
            },
        )
        BigQueryCore.record_finops_metrics(self.project_id, self.config.location, metadata)
