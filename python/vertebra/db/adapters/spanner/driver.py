"""Synchronous and asynchronous pure-Rust Google Cloud Spanner v1 drivers."""

import asyncio
import contextlib
import inspect
import time as _time
import weakref
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from typing import Any, ClassVar, Literal, Protocol, Self, cast, overload

import msgspec

from vertebra._vertebra import (
    LeaseBroker,
    NotFoundError,
    NotSupportedError,
    SpannerAbortedError,
)
from vertebra.db.adapters.spanner.config import (
    SPANNER_GOOGLESQL_DIALECT_TAG,
    SpannerConfig,
)
from vertebra.db.adapters.spanner.core import SpannerCore
from vertebra.db.adapters.spanner.mutations import (
    Mutation,
    MutationGroup,
    StalenessBound,
)
from vertebra.db.adapters.spanner.pipeline import (
    AsyncSpannerPipeline,
    SyncSpannerPipeline,
)
from vertebra.db.adapters.spanner.transactions import (
    AsyncSpannerSnapshot,
    AsyncSpannerTransaction,
    SyncSpannerSnapshot,
    SyncSpannerTransaction,
    compute_abort_backoff_seconds,
)
from vertebra.db.arrow import (
    ARROW_SHM_THRESHOLD_ROWS,
    ArrowCursor,
    is_arrow_bulk_input,
    prepare_arrow_bulk_payload,
    validate_arrow_load_target,
)
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.db.staging import ObjectStoreStaging
from vertebra.telemetry.db_propagation import SqlTracePropagator
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.schema import to_value_type
from vertebra.utils.serializers import encode_json
from vertebra.utils.text import validate_identifier

__all__ = (
    "AsyncSpannerClientProtocol",
    "AsyncSpannerCursorProtocol",
    "AsyncSpannerDriver",
    "AsyncSpannerReadWriteTxProtocol",
    "AsyncSpannerSnapshot",
    "AsyncSpannerTransaction",
    "SyncSpannerClientProtocol",
    "SyncSpannerCursorProtocol",
    "SyncSpannerDriver",
    "SyncSpannerReadWriteTxProtocol",
    "SyncSpannerSnapshot",
    "SyncSpannerTransaction",
)


class _SpannerTransactionShape(Protocol):
    """Minimal interactive Spanner transaction attribute inspected by `_SpannerDriverBase`."""

    @property
    def transaction_id(self) -> bytes:
        """Return the active transaction identifier bytes."""
        ...


class _SpannerActiveTxOwner[TxT: _SpannerTransactionShape](Protocol):
    """Structural view exposing `_active_transaction` for typed `active_transaction` access."""

    @property
    def _active_transaction(self) -> TxT | None:
        """Return the stored active transaction slot."""
        ...


class _SpannerDriverBase[ClientT, DriverTxT: _SpannerTransactionShape](CommonDriverMixin[SpannerConfig]):
    """Shared configuration, state accessors, and parameter encoding for Spanner drivers."""

    __slots__ = ()

    dialect_tag: ClassVar[int] = SPANNER_GOOGLESQL_DIALECT_TAG
    _active_tx_var: ClassVar[ContextVar[dict[weakref.ref[Any], Any] | None]] = ContextVar(
        "_spanner_active_tx",
        default=None,
    )

    _client: ClientT | None
    _last_commit_stats: dict[str, Any]
    _propagator: SqlTracePropagator
    _self_ref: weakref.ref[Any]
    dialect: Literal["googlesql", "spangres"]

    def __init__(
        self,
        config: SpannerConfig | str | None = None,
        *,
        broker: LeaseBroker | None = None,
        statement_cache: Any | None = None,
        propagator: SqlTracePropagator | None = None,
        client: ClientT | None = None,
        **overrides: Any,
    ) -> None:
        """Initialize a Cloud Spanner driver without performing network I/O."""
        if isinstance(config, str):
            resolved = SpannerConfig.from_dsn(config, **overrides)
        elif isinstance(config, SpannerConfig):
            resolved = msgspec.structs.replace(config, **overrides) if overrides else config
        else:
            dsn = overrides.pop("dsn", None)
            if isinstance(dsn, str) and dsn.startswith(("spanner", "spangres")):
                resolved = SpannerConfig.from_dsn(dsn, **overrides)
            else:
                resolved = SpannerConfig(**overrides)

        resolved_broker = broker or resolved.broker or LeaseBroker(max(1, resolved.pool_size * 4))
        super().__init__(resolved, broker=resolved_broker)
        object.__setattr__(self, "dialect", resolved.dialect)
        object.__setattr__(self, "_propagator", propagator or SqlTracePropagator())
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_last_commit_stats", {})
        object.__setattr__(self, "_self_ref", weakref.ref(self))

    @property
    def _active_transaction(self) -> DriverTxT | None:
        mapping = self._active_tx_var.get()
        if not mapping:
            return None
        return cast("DriverTxT | None", mapping.get(self._self_ref))

    @_active_transaction.setter
    def _active_transaction(self, value: DriverTxT | None) -> None:
        ref = self._self_ref
        mapping = self._active_tx_var.get()
        if value is None:
            if mapping is None:
                return
            if ref not in mapping:
                alive = {k: v for k, v in mapping.items() if k() is not None}
                if len(alive) != len(mapping):
                    self._active_tx_var.set(alive or None)
                return
            updated = {k: v for k, v in mapping.items() if k is not ref and k() is not None}
            self._active_tx_var.set(updated or None)
            return
        if mapping is None:
            self._active_tx_var.set({ref: value})
            return
        updated = {k: v for k, v in mapping.items() if k is not ref and k() is not None}
        updated[ref] = value
        self._active_tx_var.set(updated)

    @property
    def active_transaction[TxT: _SpannerTransactionShape](
        self: _SpannerActiveTxOwner[TxT],
    ) -> TxT | None:
        """Return the currently active interactive `ReadWrite` transaction, if any."""
        return self._active_transaction

    @property
    def in_transaction(self) -> bool:
        """Return `True` when an interactive `ReadWrite` transaction is active on this driver."""
        tx: Any = self._active_transaction
        return tx is not None and bool(getattr(tx, "is_active", True))

    @property
    def transaction_id(self) -> bytes | None:
        """Return the active interactive transaction identifier bytes, if inside a transaction."""
        tx: _SpannerTransactionShape | None = self._active_transaction
        return tx.transaction_id if tx is not None else None

    @property
    def project_id(self) -> str:
        """Return the effective Google Cloud project ID."""
        return self.config.effective_project_id()

    @property
    def instance_id(self) -> str:
        """Return the effective Cloud Spanner instance ID."""
        return self.config.effective_instance_id()

    @property
    def database_id(self) -> str:
        """Return the effective Cloud Spanner database ID."""
        return self.config.effective_database_id()

    @property
    def database_uri(self) -> str:
        """Return the canonical `projects/{p}/instances/{i}/databases/{d}` resource URI."""
        return self.config.database_uri

    def _encode_parameters(self, parameters: Any) -> str | None:
        """Encode SQL parameters to JSON for the configured Spanner dialect."""
        return SpannerCore.encode_parameters_json(parameters, dialect=self.dialect)

    def _effective_commit_delay(self, max_commit_delay_ms: int | None) -> int | None:
        return max_commit_delay_ms if max_commit_delay_ms is not None else self.config.max_commit_delay_ms

    @staticmethod
    def _select_value_from_rows(rows: Sequence[Sequence[Any]], value_type: type[Any] | None) -> Any:
        if not rows:
            msg = "Spanner query returned no rows"
            raise NotFoundError(msg)
        if not rows[0]:
            return None
        val = rows[0][0]
        return to_value_type(val, value_type) if value_type is not None and val is not None else val

    @staticmethod
    def _merge_mutation_stats(total_stats: dict[str, Any], res: Mapping[str, Any], chunk_len: int) -> None:
        total_stats["commit_timestamp_micros"] = res.get("commit_timestamp_micros")
        total_stats["mutation_count"] += int(res.get("mutation_count", chunk_len))
        total_stats["retry_count"] += int(res.get("retry_count", 0))

    @staticmethod
    def _normalize_ddl_statements(statements: Sequence[str] | str) -> list[str]:
        return [statements] if isinstance(statements, str) else [str(s) for s in statements if str(s).strip()]

    @staticmethod
    def _validate_load_args(table_name: str, columns: Sequence[str] | None) -> list[str] | None:
        return validate_arrow_load_target(table_name, columns)

    @staticmethod
    def _build_arrow_mutations(
        table_name: str,
        data: Any,
        col_list: list[str] | None,
        *,
        upsert: bool,
    ) -> tuple[list[Mutation], int]:
        rows = SpannerCore.coerce_arrow_to_dicts(data)
        if not rows:
            return [], 0
        cols = col_list if col_list is not None else list(rows[0].keys())
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        values = [[r.get(c) for c in cols] for r in rows]
        rows_per_chunk = max(1, 20_000 // max(1, len(cols)))
        builder = Mutation.insert_or_update if upsert else Mutation.insert
        mutations = [
            builder(table_name, cols, values[idx : idx + rows_per_chunk])
            for idx in range(0, len(values), rows_per_chunk)
        ]
        return mutations, len(rows)

    @staticmethod
    def _resolve_export_target(store_or_uri: Any, destination_uri: str | None, store: Any | None) -> tuple[Any, str]:
        if destination_uri is None and isinstance(store_or_uri, str):
            target_store, target_uri = store, store_or_uri
        else:
            target_store = store_or_uri if store is None else store
            target_uri = destination_uri or ""
        ObjectStoreStaging.validate_staging_target(target_store, target_uri)
        return target_store, target_uri

    @staticmethod
    def _build_export_result(
        cursor: ArrowCursor, target_uri: str, fmt: str, data_boost_enabled: bool
    ) -> dict[str, Any]:
        return {
            "rows_exported": cursor.row_count,
            "row_count": cursor.row_count,
            "destination_uri": target_uri,
            "format": fmt,
            "data_boost_enabled": bool(data_boost_enabled),
        }

    @staticmethod
    def _resolve_load_uris(
        store_or_uris: Any, source_uris: str | Sequence[str] | None, store: Any | None
    ) -> tuple[Any, list[str]]:
        if source_uris is None and isinstance(store_or_uris, (str, Sequence)):
            target_store, uris_arg = store, store_or_uris
        else:
            target_store = store_or_uris if store is None else store
            uris_arg = () if source_uris is None else source_uris
        return target_store, [uris_arg] if isinstance(uris_arg, str) else list(uris_arg)


class SyncSpannerCursorProtocol(Protocol):
    """Structural protocol for synchronous PEP 249 Spanner cursors and test doubles."""

    @property
    def description(self) -> Sequence[Sequence[Any]] | None:
        """Return PEP 249 column metadata tuples, or `None` when no result set is active."""
        ...

    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count, or `-1` when unavailable."""
        ...

    @property
    def lastrowid(self) -> Any | None:
        """Return the last inserted row identifier, or `None`."""
        ...

    @property
    def arraysize(self) -> int:
        """Return the default row batch size used by `fetchmany()`."""
        ...

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] = (),
    ) -> Any:
        """Execute a query, DML, or DDL statement and buffer its result on this cursor."""
        ...

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> Any:
        """Execute a DML statement for each parameter set as one batch-DML call."""
        ...

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row tuple, or `None` when exhausted."""
        ...

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to `size` buffered row tuples."""
        ...

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining buffered row tuples."""
        ...

    def close(self) -> None:
        """Close the cursor idempotently and release buffered rows."""
        ...


class SyncSpannerReadWriteTxProtocol(Protocol):
    """Structural protocol for synchronous interactive Spanner ``ReadWrite`` handles."""

    @property
    def transaction_id(self) -> bytes:
        """Return the transaction identifier bytes."""
        ...

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> Mapping[str, Any]:
        """Execute a SQL query inside this transaction."""
        ...

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> int:
        """Execute a DML statement inside this transaction."""
        ...

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
    ) -> list[int]:
        """Execute a batch of DML statements inside this transaction."""
        ...

    def commit(self, mutations_json: str | None = None) -> Mapping[str, Any]:
        """Commit this transaction and optional buffered mutations."""
        ...

    def rollback(self) -> None:
        """Roll back this transaction."""
        ...

    def cursor(
        self,
        *,
        request_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> SyncSpannerCursorProtocol:
        """Create a synchronous PEP 249 cursor bound to this transaction."""
        ...


class SyncSpannerClientProtocol(Protocol):
    """Structural protocol for synchronous Cloud Spanner wire clients and test doubles."""

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> Mapping[str, Any]:
        """Execute a streaming SQL read."""
        ...

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> int:
        """Execute a single-statement transactional DML statement."""
        ...

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> list[int]:
        """Execute a batch of DML statements."""
        ...

    def execute_partitioned_dml(
        self,
        sql: str,
        params_json: str | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Execute a Partitioned DML statement."""
        ...

    def apply_mutations(
        self,
        mutations_json: str,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> Mapping[str, Any]:
        """Commit a JSON-encoded list of Spanner mutations."""
        ...

    def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        columns: Sequence[str] | None = None,
        mutation_mode: str = "insert_or_update",
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> int:
        """Stream an Arrow C Data Interface producer, capsule, or IPC buffer into Spanner mutations."""
        ...

    def batch_write(
        self,
        mutation_groups_json: str,
        exclude_txn_from_change_streams: bool = False,
    ) -> Sequence[Mapping[str, Any]]:
        """Commit independent mutation groups via ``BatchWrite``."""
        ...

    def update_ddl(self, statements: Sequence[str]) -> str:
        """Execute schema DDL statements."""
        ...

    def partitioned_query(
        self,
        sql: str,
        params_json: str | None = None,
        max_partitions: int = 4,
        data_boost_enabled: bool = False,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> Mapping[str, Any]:
        """Execute a parallel ``PartitionQuery`` read."""
        ...

    def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> SyncSpannerReadWriteTxProtocol:
        """Open a stateful synchronous interactive ``ReadWrite`` transaction handle."""
        ...

    def cursor(
        self,
        *,
        staleness_mode: str = "strong",
        staleness_value: int = 0,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
        lazy_begin: bool = False,
    ) -> SyncSpannerCursorProtocol:
        """Create a synchronous PEP 249 cursor backed by this client."""
        ...

    def close(self) -> None:
        """Close the client handle."""
        ...


class _LazySyncSpannerClientProtocol(Protocol):
    """Structural protocol for synchronous Spanner clients supporting `lazy_begin`."""

    def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
        lazy_begin: bool = False,
    ) -> SyncSpannerReadWriteTxProtocol:
        """Open a stateful synchronous interactive ``ReadWrite`` transaction handle."""
        ...


class SyncSpannerDriver(
    _SpannerDriverBase[SyncSpannerClientProtocol, SyncSpannerTransaction],
    SyncDatabaseDriver[SpannerConfig],
):
    """Synchronous pure-Rust Google Cloud Spanner v1 driver."""

    __slots__ = (
        "__weakref__",
        "_client",
        "_last_commit_stats",
        "_propagator",
        "_self_ref",
        "dialect",
    )

    def connect(self) -> Self:
        """Initialize the underlying Rust `SyncSpannerClient` channel pool."""
        if self._client is None:
            self._client = SpannerCore.create_sync_rust_client(self.config)
        self._closed = False
        return self

    def close(self) -> None:
        """Roll back any active transaction, close the Rust client, and release references."""
        client = self._client
        try:
            if self._active_transaction is not None:
                with contextlib.suppress(Exception):
                    self.rollback()
            if client is not None:
                client.close()
        finally:
            self._active_transaction = None
            self._client = None
            self._closed = True

    def begin(
        self,
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
        lazy_begin: bool = False,
    ) -> None:
        """Begin an explicit interactive Spanner `ReadWrite` transaction scope."""
        if self._active_transaction is not None:
            msg = "Nested Spanner ReadWrite transactions are not supported"
            raise NotSupportedError(msg)
        self._active_transaction = self._open_rw_transaction(
            transaction_tag=transaction_tag,
            max_commit_delay_ms=max_commit_delay_ms,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            lazy_begin=lazy_begin,
        )

    def commit(self) -> None:
        """Commit the active interactive Spanner `ReadWrite` transaction and buffered mutations."""
        tx = self._active_transaction
        if tx is None:
            return
        self._active_transaction = None
        tx.commit()

    def rollback(self) -> None:
        """Roll back the active interactive Spanner `ReadWrite` transaction and discard buffered mutations."""
        tx = self._active_transaction
        if tx is None:
            return
        self._active_transaction = None
        tx.rollback()

    @contextmanager
    def transaction(
        self,
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
        lazy_begin: bool = False,
    ) -> Generator[Self]:
        """Execute a single-attempt block inside an interactive Spanner `ReadWrite` transaction."""
        if self._active_transaction is not None:
            msg = "Nested Spanner ReadWrite transactions are not supported"
            raise NotSupportedError(msg)
        tx = self._open_rw_transaction(
            transaction_tag=transaction_tag,
            max_commit_delay_ms=max_commit_delay_ms,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            lazy_begin=lazy_begin,
        )
        self._active_transaction = tx
        try:
            yield self
        except BaseException:
            if tx.is_active:
                with contextlib.suppress(Exception):
                    tx.rollback()
            raise
        else:
            if tx.is_active:
                tx.commit()
        finally:
            if self._active_transaction is tx:
                self._active_transaction = None

    def snapshot(
        self,
        staleness: StalenessBound | None = None,
        *,
        multi_use: bool = True,
    ) -> SyncSpannerSnapshot:
        """Create a lock-free `ReadOnly` `SyncSpannerSnapshot` bound to `staleness`."""
        return SyncSpannerSnapshot(self, staleness or StalenessBound.strong())

    def pipeline(
        self,
        *,
        transaction: bool = True,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> SyncSpannerPipeline:
        """Create a synchronous Cloud Spanner pipeline coalescing contiguous DML via `execute_batch_dml`."""
        return SyncSpannerPipeline(
            self,
            transaction=transaction,
            transaction_tag=transaction_tag,
            max_commit_delay_ms=max_commit_delay_ms,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
        )

    def cursor(
        self,
        *,
        staleness: StalenessBound | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        lazy_begin: bool = False,
    ) -> SyncSpannerCursorProtocol:
        """Create a PEP 249 cursor backed by the active transaction or Spanner client."""
        if lazy_begin and staleness is not None and staleness.mode != "strong":
            msg = "Spanner lazy_begin cursors cannot be combined with read-only staleness bounds"
            raise NotSupportedError(msg)
        if self._active_transaction is not None and (staleness is None or lazy_begin):
            return self._active_transaction.cursor(request_tag=request_tag)
        if lazy_begin:
            self._active_transaction = self._open_rw_transaction(
                transaction_tag=transaction_tag,
                lazy_begin=True,
            )
            return self._active_transaction.cursor(request_tag=request_tag)
        bound = staleness or StalenessBound.strong()
        return self._ensure_client().cursor(
            staleness_mode=bound.mode,
            staleness_value=bound.effective_value(),
            request_tag=request_tag,
            transaction_tag=transaction_tag,
            param_encoder=self._encode_parameters,
            lazy_begin=False,
        )

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        cursor = self._execute_cursor(
            sql,
            parameters,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        try:
            return max(cursor.rowcount, 0)
        finally:
            cursor.close()

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute `sql` across multiple parameter sets via `ExecuteBatchDml`."""
        if not parameter_sets:
            return 0
        statements = [(sql, params) for params in parameter_sets]
        counts = self.execute_batch_dml(
            statements,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        return sum(counts)

    def execute_batch_dml(
        self,
        statements: Sequence[tuple[str, Mapping[str, Any] | Sequence[Any] | None] | Mapping[str, Any]],
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        tag: str | None = None,
    ) -> list[int]:
        """Execute multiple DML statements in a single `ExecuteBatchDml` RPC."""
        effective_tx_tag = transaction_tag or (tag or None)
        if not statements:
            return []
        if self._active_transaction is not None:
            return self._active_transaction.execute_batch_dml(statements, request_tag=request_tag)

        client = self._ensure_client()
        batch_json = SpannerCore.encode_batch_dml_json(statements, dialect=self.dialect)
        lease = self._acquire_pid_lease()
        try:
            return [
                int(c)
                for c in client.execute_batch_dml(
                    batch_json,
                    request_tag,
                    effective_tx_tag,
                )
            ]
        finally:
            self._release_pid_lease(lease)

    def execute_partitioned_dml(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Execute a large-scale Partitioned DML statement and return lower-bound affected rows."""
        client = self._ensure_client()
        params_json = self._encode_parameters(parameters)
        annotated_sql = SpannerCore.annotate_sql_with_trace(sql, self._propagator)
        return int(
            client.execute_partitioned_dml(
                annotated_sql,
                params_json,
                exclude_txn_from_change_streams,
            )
        )

    def execute_script(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> int:
        """Execute a semicolon-delimited script of DDL or DML statements."""
        parts = [stmt.strip() for stmt in sql.split(";") if stmt.strip()]
        if not parts:
            return 0
        ddl_batch = [stmt for stmt in parts if SpannerCore.is_ddl_statement(stmt)]
        dml_batch = [stmt for stmt in parts if not SpannerCore.is_ddl_statement(stmt)]
        if ddl_batch:
            self.update_ddl(ddl_batch)
        total = 0
        for stmt in dml_batch:
            total += self.execute(stmt, parameters)
        return total

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        staleness: StalenessBound | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query and return `(tuple_rows, column_names)`."""
        cursor = self._execute_cursor(
            sql,
            parameters,
            staleness=staleness,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        try:
            description = cursor.description
            if description is None:
                return [], ()
            names = tuple(str(col[0]) for col in description)
            return cursor.fetchall(), names
        finally:
            cursor.close()

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and hydrate rows as dictionaries or `schema_type` instances."""
        rows, cols = self.execute_with_description(sql, parameters, staleness=staleness, **kwargs)
        return SpannerCore.hydrate_query_rows(
            cols,
            rows,
            schema_type=schema_type,
        )

    def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        row = self.select_one_or_none(sql, parameters, schema_type=schema_type, staleness=staleness, **kwargs)
        if row is None:
            msg = "Spanner query returned no rows"
            raise NotFoundError(msg)
        return row

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        rows, cols = self.execute_with_description(sql, parameters, staleness=staleness, **kwargs)
        if not rows:
            return None
        return self.hydrate_rows([rows[0]], cols, schema_type)[0]

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        rows, _ = self.execute_with_description(sql, parameters, staleness=staleness, **kwargs)
        return self._select_value_from_rows(rows, value_type)

    def run_in_transaction[T](
        self,
        fn: Callable[[SyncSpannerTransaction], T],
        *,
        max_attempts: int = 5,
        transaction_tag: str | None = None,
        tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> T:
        """Execute `fn(tx)` inside an interactive `ReadWrite` transaction with wound-wait retry on `Aborted`."""
        effective_tag = transaction_tag or (tag or None)
        attempts = max(1, int(max_attempts))
        previous_transaction_id: bytes | None = None
        attempt = 0
        while True:
            attempt += 1
            tx = self._open_rw_transaction(
                transaction_tag=effective_tag,
                previous_transaction_id=previous_transaction_id,
                max_commit_delay_ms=max_commit_delay_ms,
                exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            )
            try:
                result = fn(tx)
                if tx.is_active:
                    tx.commit()
            except SpannerAbortedError as exc:
                previous_transaction_id = tx.transaction_id or previous_transaction_id
                with contextlib.suppress(Exception):
                    tx.rollback()
                if attempt >= attempts:
                    raise
                _time.sleep(compute_abort_backoff_seconds(exc, attempt))
            except BaseException:
                with contextlib.suppress(Exception):
                    tx.rollback()
                raise
            else:
                return result

    def apply_mutations(
        self,
        mutations: Sequence[Mutation | Mapping[str, Any]],
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> dict[str, Any]:
        """Commit a sequence of `Mutation` structs atomically."""
        if not mutations:
            return {"commit_timestamp_micros": 0, "mutation_count": 0, "retry_count": 0}
        normalized = [Mutation.coerce(m) for m in mutations]
        if self._active_transaction is not None:
            self._active_transaction.buffer_mutations(normalized)
            return {
                "commit_timestamp_micros": None,
                "mutation_count": len(normalized),
                "retry_count": 0,
            }

        client = self._ensure_client()
        effective_delay = self._effective_commit_delay(max_commit_delay_ms)
        total_stats: dict[str, Any] = {
            "commit_timestamp_micros": None,
            "mutation_count": 0,
            "retry_count": 0,
        }
        for chunk in Mutation.chunk_by_cell_limit(normalized):
            mutations_json = encode_json([m.to_dict() for m in chunk])
            res = client.apply_mutations(
                mutations_json,
                transaction_tag,
                exclude_txn_from_change_streams,
                effective_delay,
            )
            self._merge_mutation_stats(total_stats, res, len(chunk))
        self._last_commit_stats = total_stats
        return total_stats

    def write_insert(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply an `insert` mutation on `table`."""
        return self.apply_mutations(
            [Mutation.insert(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    def write_update(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply an `update` mutation on `table`."""
        return self.apply_mutations(
            [Mutation.update(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    def write_upsert(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply an `insert_or_update` mutation on `table`."""
        return self.apply_mutations(
            [Mutation.insert_or_update(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    def write_replace(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply a `replace` mutation on `table`."""
        return self.apply_mutations(
            [Mutation.replace(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    def write_delete(
        self,
        table: str,
        keys: Sequence[Sequence[Any] | Any] = (),
        *,
        all_rows: bool = False,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply a `delete` mutation on `table`."""
        return self.apply_mutations(
            [Mutation.delete(table, keys, all_rows=all_rows)],
            transaction_tag=transaction_tag,
        )

    def batch_write(
        self,
        mutation_groups: Sequence[MutationGroup | Sequence[Mutation | Mapping[str, Any]]],
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> list[dict[str, Any]]:
        """Commit independent `MutationGroup` batches via streaming `BatchWrite`."""
        if not mutation_groups:
            return []
        groups = [MutationGroup.coerce(g) for g in mutation_groups]
        client = self._ensure_client()
        groups_json = encode_json([g.to_dict() for g in groups])
        return [dict(item) for item in client.batch_write(groups_json, exclude_txn_from_change_streams)]

    def update_ddl(self, statements: Sequence[str] | str) -> str:
        """Execute one or more DDL statements via `DatabaseAdmin/UpdateDatabaseDdl`."""
        stmt_list = self._normalize_ddl_statements(statements)
        if not stmt_list:
            return ""
        return str(self._ensure_client().update_ddl(stmt_list))

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        max_partitions: int | None = None,
        data_boost_enabled: bool | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a parallel `PartitionQuery` + Data Boost read into a `VTBARROW` `ArrowCursor`."""
        query_sql = SpannerCore.build_select_sql_if_table(sql)
        bound = staleness or StalenessBound.strong()
        client = self._ensure_client()
        params_json = self._encode_parameters(parameters)
        partitions = max_partitions if max_partitions is not None else self.config.max_partitions
        boost = data_boost_enabled if data_boost_enabled is not None else self.config.data_boost_enabled
        if hasattr(client, "partitioned_query"):
            try:
                raw = client.partitioned_query(
                    query_sql,
                    params_json,
                    max(1, int(partitions)),
                    bool(boost),
                    bound.mode,
                    bound.effective_value(),
                )
                return ArrowCursor.from_rows(
                    raw.get("rows", ()),
                    columns=[str(c) for c in raw.get("columns", ())],
                    threshold_rows=threshold_rows,
                )
            except Exception as exc:
                if not SpannerCore.is_partitioned_query_fallback_error(exc):
                    raise
        rows, cols = self.execute_with_description(query_sql, parameters, staleness=bound)
        return ArrowCursor.from_rows(
            rows,
            columns=list(cols),
            threshold_rows=threshold_rows,
        )

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        upsert: bool = True,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an Arrow C Data Interface producer, `ArrowCursor`, or row sequence into `table_name`."""
        col_list = self._validate_load_args(table_name, columns)
        if self._active_transaction is None and is_arrow_bulk_input(data):
            is_empty, payload = prepare_arrow_bulk_payload(data, col_list, check_empty_bytes=True, check_num_rows=False)
            if is_empty:
                return 0
            return int(
                self._ensure_client().load_from_arrow(
                    table_name,
                    payload,
                    columns=col_list,
                    mutation_mode="insert_or_update" if upsert else "insert",
                    transaction_tag=transaction_tag,
                    exclude_txn_from_change_streams=exclude_txn_from_change_streams,
                    max_commit_delay_ms=self._effective_commit_delay(max_commit_delay_ms),
                )
            )
        mutations, row_count = self._build_arrow_mutations(table_name, data, col_list, upsert=upsert)
        if not row_count:
            return 0
        self.apply_mutations(
            mutations,
            transaction_tag=transaction_tag,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            max_commit_delay_ms=max_commit_delay_ms,
        )
        return row_count

    def export_to_object_store(
        self,
        sql_or_table: str,
        store_or_uri: Any,
        destination_uri: str | None = None,
        *,
        params: Mapping[str, Any] | Sequence[Any] | None = None,
        store: Any | None = None,
        format: Literal["parquet", "arrow", "csv", "json", "jsonl"] = "parquet",
        compression: str = "ZSTD",
        data_boost_enabled: bool = True,
        staleness: StalenessBound | None = None,
    ) -> dict[str, Any]:
        """Export a Spanner table or query to `SQLSpecObjectStoreBackend` via zero-copy `ArrowCursor`."""
        target_store, target_uri = self._resolve_export_target(store_or_uri, destination_uri, store)
        cursor = self.select_to_arrow(
            sql_or_table,
            params,
            data_boost_enabled=data_boost_enabled,
            staleness=staleness,
        )
        ObjectStoreStaging.write_cursor_sync(
            cursor,
            destination_uri=target_uri,
            store=target_store,
            format=format,
            compression=compression,
        )
        return self._build_export_result(cursor, target_uri, format, data_boost_enabled)

    def load_from_object_store(
        self,
        table: str,
        store_or_uris: Any,
        source_uris: str | Sequence[str] | None = None,
        *,
        store: Any | None = None,
        format: Literal["parquet", "arrow", "csv", "json", "jsonl"] = "parquet",
        upsert: bool = True,
    ) -> int:
        """Load Parquet, Arrow IPC, CSV, or JSONL files from `SQLSpecObjectStoreBackend` into `table`."""
        target_store, uris = self._resolve_load_uris(store_or_uris, source_uris, store)
        total = 0
        for uri in uris:
            cursor = ObjectStoreStaging.read_cursor_sync(uri, store=target_store, format=format)
            total += self.load_from_arrow(table, cursor, upsert=upsert)
        return total

    def _ensure_client(self) -> SyncSpannerClientProtocol:
        if self._client is None:
            created: SyncSpannerClientProtocol = SpannerCore.create_sync_rust_client(self.config)
            self._client = created
            return created
        return self._client

    def _open_rw_transaction(
        self,
        *,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
        lazy_begin: bool = False,
    ) -> SyncSpannerTransaction:
        client = self._ensure_client()
        effective_delay = max_commit_delay_ms if max_commit_delay_ms is not None else self.config.max_commit_delay_ms
        if lazy_begin:
            handle = cast("_LazySyncSpannerClientProtocol", client).begin_read_write_transaction(
                transaction_tag,
                previous_transaction_id,
                exclude_txn_from_change_streams,
                effective_delay,
                lazy_begin=True,
            )
        else:
            handle = client.begin_read_write_transaction(
                transaction_tag,
                previous_transaction_id,
                exclude_txn_from_change_streams,
                effective_delay,
            )
        return SyncSpannerTransaction(self, handle, transaction_tag=transaction_tag, lazy_begin=lazy_begin)

    def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        staleness: StalenessBound | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> SyncSpannerCursorProtocol:
        cursor = self.cursor(
            staleness=staleness,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        annotated = SpannerCore.annotate_sql_with_trace(sql, self._propagator)
        cursor.execute(annotated, parameters or ())
        return cursor


class AsyncSpannerCursorProtocol(Protocol):
    """Structural protocol for asynchronous PEP 249 Spanner cursors and test doubles."""

    @property
    def description(self) -> Sequence[Sequence[Any]] | None:
        """Return PEP 249 column metadata tuples, or `None` when no result set is active."""
        ...

    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count, or `-1` when unavailable."""
        ...

    @property
    def lastrowid(self) -> Any | None:
        """Return the last inserted row identifier, or `None`."""
        ...

    @property
    def arraysize(self) -> int:
        """Return the default row batch size used by `fetchmany()`."""
        ...

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] = (),
    ) -> Awaitable[Any]:
        """Execute a query, DML, or DDL statement asynchronously and buffer its result."""
        ...

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> Awaitable[Any]:
        """Execute a DML statement for each parameter set asynchronously as one batch-DML call."""
        ...

    def fetchone(self) -> Awaitable[tuple[Any, ...] | None]:
        """Return the next buffered row tuple asynchronously, or `None` when exhausted."""
        ...

    def fetchmany(self, size: int | None = None) -> Awaitable[list[tuple[Any, ...]]]:
        """Return up to `size` buffered row tuples asynchronously."""
        ...

    def fetchall(self) -> Awaitable[list[tuple[Any, ...]]]:
        """Return all remaining buffered row tuples asynchronously."""
        ...

    def close(self) -> Awaitable[None]:
        """Close the cursor idempotently and release buffered rows asynchronously."""
        ...


class AsyncSpannerReadWriteTxProtocol(Protocol):
    """Structural protocol for asynchronous interactive Spanner ``ReadWrite`` handles."""

    @property
    def transaction_id(self) -> bytes:
        """Return the transaction identifier bytes."""
        ...

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> Awaitable[Mapping[str, Any]]:
        """Execute a SQL query inside this transaction asynchronously."""
        ...

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> Awaitable[int]:
        """Execute a DML statement inside this transaction asynchronously."""
        ...

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
    ) -> Awaitable[list[int]]:
        """Execute a batch of DML statements inside this transaction asynchronously."""
        ...

    def commit(self, mutations_json: str | None = None) -> Awaitable[Mapping[str, Any]]:
        """Commit this transaction and optional buffered mutations asynchronously."""
        ...

    def rollback(self) -> Awaitable[None]:
        """Roll back this transaction asynchronously."""
        ...

    def cursor(
        self,
        *,
        request_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> AsyncSpannerCursorProtocol:
        """Create an asynchronous PEP 249 cursor bound to this transaction."""
        ...


class AsyncSpannerClientProtocol(Protocol):
    """Structural protocol for asynchronous Cloud Spanner wire clients and test doubles."""

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> Awaitable[Mapping[str, Any]]:
        """Execute a streaming SQL read asynchronously."""
        ...

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> Awaitable[int]:
        """Execute a single-statement transactional DML statement asynchronously."""
        ...

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> Awaitable[list[int]]:
        """Execute a batch of DML statements asynchronously."""
        ...

    def execute_partitioned_dml(
        self,
        sql: str,
        params_json: str | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> Awaitable[int]:
        """Execute a Partitioned DML statement asynchronously."""
        ...

    def apply_mutations(
        self,
        mutations_json: str,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> Awaitable[Mapping[str, Any]]:
        """Commit a JSON-encoded list of Spanner mutations asynchronously."""
        ...

    def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        columns: Sequence[str] | None = None,
        mutation_mode: str = "insert_or_update",
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> Awaitable[int]:
        """Asynchronously stream an Arrow C Data Interface producer, capsule, or IPC buffer into Spanner mutations."""
        ...

    def batch_write(
        self,
        mutation_groups_json: str,
        exclude_txn_from_change_streams: bool = False,
    ) -> Awaitable[Sequence[Mapping[str, Any]]]:
        """Commit independent mutation groups asynchronously via ``BatchWrite``."""
        ...

    def update_ddl(self, statements: Sequence[str]) -> Awaitable[str]:
        """Execute schema DDL statements asynchronously."""
        ...

    def partitioned_query(
        self,
        sql: str,
        params_json: str | None = None,
        max_partitions: int = 4,
        data_boost_enabled: bool = False,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> Awaitable[Mapping[str, Any]]:
        """Execute a parallel ``PartitionQuery`` read asynchronously."""
        ...

    def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> Awaitable[AsyncSpannerReadWriteTxProtocol]:
        """Open a stateful asynchronous interactive ``ReadWrite`` transaction handle."""
        ...

    def cursor(
        self,
        *,
        staleness_mode: str = "strong",
        staleness_value: int = 0,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
        lazy_begin: bool = False,
    ) -> AsyncSpannerCursorProtocol:
        """Create an asynchronous PEP 249 cursor backed by this client."""
        ...

    def close(self) -> Any:
        """Close the client handle."""
        ...


class _LazyAsyncSpannerClientProtocol(Protocol):
    """Structural protocol for asynchronous Spanner clients supporting synchronous lazy transactions."""

    def lazy_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> AsyncSpannerReadWriteTxProtocol:
        """Create a stateful asynchronous lazy ``ReadWrite`` transaction handle without network I/O."""
        ...


class AsyncSpannerDriver(
    _SpannerDriverBase[AsyncSpannerClientProtocol, AsyncSpannerTransaction],
    AsyncDatabaseDriver[SpannerConfig],
):
    """Asynchronous pure-Rust Google Cloud Spanner v1 driver."""

    __slots__ = (
        "__weakref__",
        "_client",
        "_last_commit_stats",
        "_propagator",
        "_self_ref",
        "dialect",
    )

    async def connect(self) -> Self:
        """Initialize the underlying Rust `AsyncSpannerClient` channel pool."""
        if self._client is None:
            self._client = SpannerCore.create_async_rust_client(self.config)
        self._closed = False
        return self

    async def close(self) -> None:
        """Roll back any active transaction, close the Rust client, and release references."""
        client = self._client
        try:
            if self._active_transaction is not None:
                with contextlib.suppress(Exception):
                    await self.rollback()
            if client is not None:
                res = client.close()
                if inspect.isawaitable(res):
                    await res
        finally:
            self._active_transaction = None
            self._client = None
            self._closed = True

    async def begin(
        self,
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
        lazy_begin: bool = False,
    ) -> None:
        """Begin an explicit interactive Spanner `ReadWrite` transaction scope."""
        if self._active_transaction is not None:
            msg = "Nested Spanner ReadWrite transactions are not supported"
            raise NotSupportedError(msg)
        self._active_transaction = await self._open_rw_transaction(
            transaction_tag=transaction_tag,
            max_commit_delay_ms=max_commit_delay_ms,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            lazy_begin=lazy_begin,
        )

    async def commit(self) -> None:
        """Commit the active interactive Spanner `ReadWrite` transaction and buffered mutations."""
        tx = self._active_transaction
        if tx is None:
            return
        self._active_transaction = None
        await tx.commit()

    async def rollback(self) -> None:
        """Roll back the active interactive Spanner `ReadWrite` transaction and discard buffered mutations."""
        tx = self._active_transaction
        if tx is None:
            return
        self._active_transaction = None
        await tx.rollback()

    @asynccontextmanager
    async def transaction(
        self,
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
        lazy_begin: bool = False,
    ) -> AsyncGenerator[Self]:
        """Execute a single-attempt block inside an interactive Spanner `ReadWrite` transaction."""
        if self._active_transaction is not None:
            msg = "Nested Spanner ReadWrite transactions are not supported"
            raise NotSupportedError(msg)
        tx = await self._open_rw_transaction(
            transaction_tag=transaction_tag,
            max_commit_delay_ms=max_commit_delay_ms,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            lazy_begin=lazy_begin,
        )
        self._active_transaction = tx
        try:
            yield self
        except BaseException:
            if tx.is_active:
                with contextlib.suppress(Exception):
                    await shield_cleanup(tx.rollback())
            raise
        else:
            if tx.is_active:
                await tx.commit()
        finally:
            if self._active_transaction is tx:
                self._active_transaction = None

    def snapshot(
        self,
        staleness: StalenessBound | None = None,
        *,
        multi_use: bool = True,
    ) -> AsyncSpannerSnapshot:
        """Create a lock-free `ReadOnly` `AsyncSpannerSnapshot` bound to `staleness`."""
        return AsyncSpannerSnapshot(self, staleness or StalenessBound.strong())

    def pipeline(
        self,
        *,
        transaction: bool = True,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> AsyncSpannerPipeline:
        """Create an asynchronous Cloud Spanner pipeline coalescing contiguous DML via `execute_batch_dml`."""
        return AsyncSpannerPipeline(
            self,
            transaction=transaction,
            transaction_tag=transaction_tag,
            max_commit_delay_ms=max_commit_delay_ms,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
        )

    def cursor(
        self,
        *,
        staleness: StalenessBound | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        lazy_begin: bool = False,
    ) -> AsyncSpannerCursorProtocol:
        """Create an asynchronous PEP 249 cursor backed by the active transaction or Spanner client."""
        if lazy_begin and staleness is not None and staleness.mode != "strong":
            msg = "Spanner lazy_begin cursors cannot be combined with read-only staleness bounds"
            raise NotSupportedError(msg)
        if self._active_transaction is not None and (staleness is None or lazy_begin):
            return self._active_transaction.cursor(request_tag=request_tag)
        if lazy_begin:
            self._active_transaction = self._open_lazy_rw_transaction(
                transaction_tag=transaction_tag,
            )
            return self._active_transaction.cursor(request_tag=request_tag)
        bound = staleness or StalenessBound.strong()
        return self._ensure_client().cursor(
            staleness_mode=bound.mode,
            staleness_value=bound.effective_value(),
            request_tag=request_tag,
            transaction_tag=transaction_tag,
            param_encoder=self._encode_parameters,
            lazy_begin=False,
        )

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement asynchronously and return the affected row count."""
        cursor = await self._execute_cursor(
            sql,
            parameters,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        try:
            return max(cursor.rowcount, 0)
        finally:
            await cursor.close()

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute `sql` across multiple parameter sets asynchronously via `ExecuteBatchDml`."""
        if not parameter_sets:
            return 0
        statements = [(sql, params) for params in parameter_sets]
        counts = await self.execute_batch_dml(
            statements,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        return sum(counts)

    async def execute_batch_dml(
        self,
        statements: Sequence[tuple[str, Mapping[str, Any] | Sequence[Any] | None] | Mapping[str, Any]],
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        tag: str | None = None,
    ) -> list[int]:
        """Execute multiple DML statements asynchronously in a single `ExecuteBatchDml` RPC."""
        effective_tx_tag = transaction_tag or (tag or None)
        if not statements:
            return []
        if self._active_transaction is not None:
            return await self._active_transaction.execute_batch_dml(statements, request_tag=request_tag)

        client = self._ensure_client()
        batch_json = SpannerCore.encode_batch_dml_json(statements, dialect=self.dialect)
        lease = await self._acquire_pid_lease_async()
        try:
            res = await client.execute_batch_dml(
                batch_json,
                request_tag,
                effective_tx_tag,
            )
            return [int(c) for c in res]
        finally:
            self._release_pid_lease(lease)

    async def execute_partitioned_dml(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Execute a large-scale Partitioned DML statement asynchronously."""
        client = self._ensure_client()
        params_json = self._encode_parameters(parameters)
        annotated_sql = SpannerCore.annotate_sql_with_trace(sql, self._propagator)
        res = await client.execute_partitioned_dml(
            annotated_sql,
            params_json,
            exclude_txn_from_change_streams,
        )
        return int(res)

    async def execute_script(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> int:
        """Execute a semicolon-delimited script of DDL or DML statements asynchronously."""
        parts = [stmt.strip() for stmt in sql.split(";") if stmt.strip()]
        if not parts:
            return 0
        ddl_batch = [stmt for stmt in parts if SpannerCore.is_ddl_statement(stmt)]
        dml_batch = [stmt for stmt in parts if not SpannerCore.is_ddl_statement(stmt)]
        if ddl_batch:
            await self.update_ddl(ddl_batch)
        total = 0
        for stmt in dml_batch:
            total += await self.execute(stmt, parameters)
        return total

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        staleness: StalenessBound | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query asynchronously and return `(tuple_rows, column_names)`."""
        cursor = await self._execute_cursor(
            sql,
            parameters,
            staleness=staleness,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        try:
            description = cursor.description
            if description is None:
                return [], ()
            names = tuple(str(col[0]) for col in description)
            return await cursor.fetchall(), names
        finally:
            await cursor.close()

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query asynchronously and hydrate rows."""
        rows, cols = await self.execute_with_description(sql, parameters, staleness=staleness, **kwargs)
        return SpannerCore.hydrate_query_rows(
            cols,
            rows,
            schema_type=schema_type,
        )

    async def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query asynchronously and return the first row, raising `NotFoundError` when 0 rows match."""
        row = await self.select_one_or_none(sql, parameters, schema_type=schema_type, staleness=staleness, **kwargs)
        if row is None:
            msg = "Spanner query returned no rows"
            raise NotFoundError(msg)
        return row

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query asynchronously and return the first row or `None` when empty."""
        rows, cols = await self.execute_with_description(sql, parameters, staleness=staleness, **kwargs)
        if not rows:
            return None
        return self.hydrate_rows([rows[0]], cols, schema_type)[0]

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query asynchronously and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        rows, _ = await self.execute_with_description(sql, parameters, staleness=staleness, **kwargs)
        return self._select_value_from_rows(rows, value_type)

    @overload
    async def run_in_transaction[T](
        self,
        fn: Callable[[AsyncSpannerTransaction], Awaitable[T]],
        *,
        max_attempts: int = 5,
        transaction_tag: str | None = None,
        tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> T: ...

    @overload
    async def run_in_transaction[T](
        self,
        fn: Callable[[AsyncSpannerTransaction], T],
        *,
        max_attempts: int = 5,
        transaction_tag: str | None = None,
        tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> T: ...

    async def run_in_transaction[T](
        self,
        fn: Callable[[AsyncSpannerTransaction], Awaitable[T] | T],
        *,
        max_attempts: int = 5,
        transaction_tag: str | None = None,
        tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> T:
        """Execute an async or sync `fn(tx)` inside an interactive `ReadWrite` transaction with abort retry."""
        effective_tag = transaction_tag or (tag or None)
        attempts = max(1, int(max_attempts))
        previous_transaction_id: bytes | None = None
        attempt = 0
        while True:
            attempt += 1
            tx = await self._open_rw_transaction(
                transaction_tag=effective_tag,
                previous_transaction_id=previous_transaction_id,
                max_commit_delay_ms=max_commit_delay_ms,
                exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            )
            try:
                maybe_coro = fn(tx)
                if inspect.isawaitable(maybe_coro):
                    result: T = await maybe_coro
                else:
                    result = maybe_coro
                if tx.is_active:
                    await tx.commit()
            except SpannerAbortedError as exc:
                previous_transaction_id = tx.transaction_id or previous_transaction_id
                with contextlib.suppress(Exception):
                    await shield_cleanup(tx.rollback())
                if attempt >= attempts:
                    raise
                await asyncio.sleep(compute_abort_backoff_seconds(exc, attempt))
            except BaseException:
                with contextlib.suppress(Exception):
                    await shield_cleanup(tx.rollback())
                raise
            else:
                return result

    async def apply_mutations(
        self,
        mutations: Sequence[Mutation | Mapping[str, Any]],
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> dict[str, Any]:
        """Commit a sequence of `Mutation` structs asynchronously."""
        if not mutations:
            return {"commit_timestamp_micros": 0, "mutation_count": 0, "retry_count": 0}
        normalized = [Mutation.coerce(m) for m in mutations]
        if self._active_transaction is not None:
            self._active_transaction.buffer_mutations(normalized)
            return {
                "commit_timestamp_micros": None,
                "mutation_count": len(normalized),
                "retry_count": 0,
            }

        client = self._ensure_client()
        effective_delay = self._effective_commit_delay(max_commit_delay_ms)
        total_stats: dict[str, Any] = {
            "commit_timestamp_micros": None,
            "mutation_count": 0,
            "retry_count": 0,
        }
        for chunk in Mutation.chunk_by_cell_limit(normalized):
            mutations_json = encode_json([m.to_dict() for m in chunk])
            res = await client.apply_mutations(
                mutations_json,
                transaction_tag,
                exclude_txn_from_change_streams,
                effective_delay,
            )
            self._merge_mutation_stats(total_stats, res, len(chunk))
        self._last_commit_stats = total_stats
        return total_stats

    async def write_insert(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply an `insert` mutation asynchronously."""
        return await self.apply_mutations(
            [Mutation.insert(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    async def write_update(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply an `update` mutation asynchronously."""
        return await self.apply_mutations(
            [Mutation.update(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    async def write_upsert(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply an `insert_or_update` mutation asynchronously."""
        return await self.apply_mutations(
            [Mutation.insert_or_update(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    async def write_replace(
        self,
        table: str,
        columns: Sequence[str],
        values: Sequence[Sequence[Any]],
        *,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply a `replace` mutation asynchronously."""
        return await self.apply_mutations(
            [Mutation.replace(table, columns, values)],
            transaction_tag=transaction_tag,
        )

    async def write_delete(
        self,
        table: str,
        keys: Sequence[Sequence[Any] | Any] = (),
        *,
        all_rows: bool = False,
        transaction_tag: str | None = None,
    ) -> dict[str, Any]:
        """Apply a `delete` mutation asynchronously."""
        return await self.apply_mutations(
            [Mutation.delete(table, keys, all_rows=all_rows)],
            transaction_tag=transaction_tag,
        )

    async def batch_write(
        self,
        mutation_groups: Sequence[MutationGroup | Sequence[Mutation | Mapping[str, Any]]],
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> list[dict[str, Any]]:
        """Commit independent `MutationGroup` batches asynchronously via `BatchWrite`."""
        if not mutation_groups:
            return []
        groups = [MutationGroup.coerce(g) for g in mutation_groups]
        client = self._ensure_client()
        groups_json = encode_json([g.to_dict() for g in groups])
        res = await client.batch_write(groups_json, exclude_txn_from_change_streams)
        return [dict(item) for item in res]

    async def update_ddl(self, statements: Sequence[str] | str) -> str:
        """Execute one or more DDL statements asynchronously via `UpdateDatabaseDdl`."""
        stmt_list = self._normalize_ddl_statements(statements)
        if not stmt_list:
            return ""
        return str(await self._ensure_client().update_ddl(stmt_list))

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        max_partitions: int | None = None,
        data_boost_enabled: bool | None = None,
        staleness: StalenessBound | None = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute an async parallel `PartitionQuery` + Data Boost read into an `ArrowCursor`."""
        query_sql = SpannerCore.build_select_sql_if_table(sql)
        bound = staleness or StalenessBound.strong()
        client = self._ensure_client()
        params_json = self._encode_parameters(parameters)
        partitions = max_partitions if max_partitions is not None else self.config.max_partitions
        boost = data_boost_enabled if data_boost_enabled is not None else self.config.data_boost_enabled
        if hasattr(client, "partitioned_query"):
            try:
                raw = await client.partitioned_query(
                    query_sql,
                    params_json,
                    max(1, int(partitions)),
                    bool(boost),
                    bound.mode,
                    bound.effective_value(),
                )
                return ArrowCursor.from_rows(
                    raw.get("rows", ()),
                    columns=[str(c) for c in raw.get("columns", ())],
                    threshold_rows=threshold_rows,
                )
            except Exception as exc:
                if not SpannerCore.is_partitioned_query_fallback_error(exc):
                    raise
        rows, cols = await self.execute_with_description(query_sql, parameters, staleness=bound)
        return ArrowCursor.from_rows(
            rows,
            columns=list(cols),
            threshold_rows=threshold_rows,
        )

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        upsert: bool = True,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
        **kwargs: Any,
    ) -> int:
        """Asynchronously bulk-load an Arrow C Data Interface producer, `ArrowCursor`, or row sequence."""
        col_list = self._validate_load_args(table_name, columns)
        if self._active_transaction is None and is_arrow_bulk_input(data):
            is_empty, payload = prepare_arrow_bulk_payload(data, col_list, check_empty_bytes=True, check_num_rows=False)
            if is_empty:
                return 0
            loaded = await self._ensure_client().load_from_arrow(
                table_name,
                payload,
                columns=col_list,
                mutation_mode="insert_or_update" if upsert else "insert",
                transaction_tag=transaction_tag,
                exclude_txn_from_change_streams=exclude_txn_from_change_streams,
                max_commit_delay_ms=self._effective_commit_delay(max_commit_delay_ms),
            )
            return int(loaded)
        mutations, row_count = self._build_arrow_mutations(table_name, data, col_list, upsert=upsert)
        if not row_count:
            return 0
        await self.apply_mutations(
            mutations,
            transaction_tag=transaction_tag,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            max_commit_delay_ms=max_commit_delay_ms,
        )
        return row_count

    async def export_to_object_store(
        self,
        sql_or_table: str,
        store_or_uri: Any,
        destination_uri: str | None = None,
        *,
        params: Mapping[str, Any] | Sequence[Any] | None = None,
        store: Any | None = None,
        format: Literal["parquet", "arrow", "csv", "json", "jsonl"] = "parquet",
        compression: str = "ZSTD",
        data_boost_enabled: bool = True,
        staleness: StalenessBound | None = None,
    ) -> dict[str, Any]:
        """Export a Spanner table or query asynchronously to `SQLSpecObjectStoreBackend`."""
        target_store, target_uri = self._resolve_export_target(store_or_uri, destination_uri, store)
        cursor = await self.select_to_arrow(
            sql_or_table,
            params,
            data_boost_enabled=data_boost_enabled,
            staleness=staleness,
        )
        await ObjectStoreStaging.write_cursor_async(
            cursor,
            destination_uri=target_uri,
            store=target_store,
            format=format,
            compression=compression,
        )
        return self._build_export_result(cursor, target_uri, format, data_boost_enabled)

    async def load_from_object_store(
        self,
        table: str,
        store_or_uris: Any,
        source_uris: str | Sequence[str] | None = None,
        *,
        store: Any | None = None,
        format: Literal["parquet", "arrow", "csv", "json", "jsonl"] = "parquet",
        upsert: bool = True,
    ) -> int:
        """Load Parquet, Arrow IPC, CSV, or JSONL files asynchronously from `SQLSpecObjectStoreBackend`."""
        target_store, uris = self._resolve_load_uris(store_or_uris, source_uris, store)
        total = 0
        for uri in uris:
            cursor = await ObjectStoreStaging.read_cursor_async(uri, store=target_store, format=format)
            total += await self.load_from_arrow(table, cursor, upsert=upsert)
        return total

    def _ensure_client(self) -> AsyncSpannerClientProtocol:
        if self._client is None:
            created: AsyncSpannerClientProtocol = SpannerCore.create_async_rust_client(self.config)
            self._client = created
            return created
        return self._client

    def _open_lazy_rw_transaction(
        self,
        *,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> AsyncSpannerTransaction:
        client = self._ensure_client()
        effective_delay = max_commit_delay_ms if max_commit_delay_ms is not None else self.config.max_commit_delay_ms
        handle = cast("_LazyAsyncSpannerClientProtocol", client).lazy_read_write_transaction(
            transaction_tag,
            previous_transaction_id,
            exclude_txn_from_change_streams,
            effective_delay,
        )
        return AsyncSpannerTransaction(self, handle, transaction_tag=transaction_tag, lazy_begin=True)

    async def _open_rw_transaction(
        self,
        *,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
        lazy_begin: bool = False,
    ) -> AsyncSpannerTransaction:
        if lazy_begin:
            return self._open_lazy_rw_transaction(
                transaction_tag=transaction_tag,
                previous_transaction_id=previous_transaction_id,
                max_commit_delay_ms=max_commit_delay_ms,
                exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            )
        client = self._ensure_client()
        effective_delay = max_commit_delay_ms if max_commit_delay_ms is not None else self.config.max_commit_delay_ms
        handle = await client.begin_read_write_transaction(
            transaction_tag,
            previous_transaction_id,
            exclude_txn_from_change_streams,
            effective_delay,
        )
        return AsyncSpannerTransaction(self, handle, transaction_tag=transaction_tag, lazy_begin=False)

    async def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        staleness: StalenessBound | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> AsyncSpannerCursorProtocol:
        cursor = self.cursor(
            staleness=staleness,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )
        annotated = SpannerCore.annotate_sql_with_trace(sql, self._propagator)
        await cursor.execute(annotated, parameters or ())
        return cursor
