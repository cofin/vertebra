"""Synchronous pure-Rust SAP ASE / Sybase (TDS 5.0) driver."""

from __future__ import annotations

import contextlib
from collections.abc import Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Self

from vertebra._vertebra import NotFoundError, NotSupportedError
from vertebra.db.adapters.sybase._base import _SybaseDriverBase
from vertebra.db.adapters.sybase.config import SybaseConfig
from vertebra.db.adapters.sybase.core import SybaseCore
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.utils.schema import to_value_type

if TYPE_CHECKING:
    from vertebra._sybase import SyncSybaseClient, SyncSybaseCursor
    from vertebra.db.driver._common import DriverBroker

__all__ = ("SyncSybaseDriver",)


class SyncSybaseDriver(_SybaseDriverBase["SyncSybaseClient"], SyncDatabaseDriver[SybaseConfig]):
    """Synchronous SAP ASE / Sybase (TDS 5.0) driver backed by ``vertebra._sybase.SyncSybaseClient``."""

    __slots__ = ("_client", "_in_transaction")

    _client: SyncSybaseClient | None
    _in_transaction: bool

    def __init__(
        self,
        config: SybaseConfig | str | None = None,
        *,
        broker: DriverBroker | None = None,
        client: SyncSybaseClient | None = None,
        **overrides: Any,
    ) -> None:
        """Initialize a synchronous Sybase driver without performing network I/O."""
        resolved = SybaseConfig._resolve_driver_config(config, overrides)
        super().__init__(resolved, broker=broker)
        self._client = client
        self._in_transaction = False

    def cursor(self, *, lazy_begin: bool = False) -> SyncSybaseCursor:
        """Return a native ``SyncSybaseCursor`` bound to this driver's client."""
        return self._ensure_open().cursor(lazy_begin=lazy_begin)

    def connect(self) -> Self:
        """Open or reuse the native ``SyncSybaseClient`` and attach any configured broker lease.

        Raises:
            PoolExhaustedError: If no shared connection lease frees before the timeout; any client
                opened by this call is closed before re-raising.
        """
        created = self._client is None or self._client.closed
        client = SybaseCore.create_sync_rust_client(self.config) if created else self._client
        if client is None:
            client = SybaseCore.create_sync_rust_client(self.config)
            created = True
        self._client = client
        lease_attached = False
        try:
            if self._broker is not None:
                lease_attached = self._attach_checkout_lease(client)
            client.connect()
        except BaseException:
            if lease_attached:
                with contextlib.suppress(Exception):
                    client.release_lease()
            if created:
                with contextlib.suppress(Exception):
                    client.close()
                self._client = None
            raise
        self._closed = False
        return self

    def ping(self) -> bool:
        """Execute a lightweight health check against the Sybase ASE session."""
        return bool(self._ensure_open().ping())

    def close(self) -> None:
        """Close the native Sybase session and release any attached broker lease."""
        self._closed = True
        self._in_transaction = False
        client = self._client
        self._client = None
        if client is not None:
            try:
                client.close()
            finally:
                if self._broker is not None:
                    client.release_lease()

    def begin(self, isolation_level: str | None = None) -> None:
        """Begin an explicit Sybase ASE transaction."""
        client = self._ensure_open()
        if isolation_level is not None:
            client.begin(isolation_level)
        else:
            client.begin()
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active Sybase ASE transaction."""
        try:
            self._ensure_open().commit()
        finally:
            self._in_transaction = False

    def rollback(self) -> None:
        """Roll back the active Sybase ASE transaction."""
        try:
            self._ensure_open().rollback()
        finally:
            self._in_transaction = False

    def savepoint(self, name: str) -> None:
        """Create a transaction savepoint (``SAVE TRANSACTION``)."""
        validated = self._validate_savepoint_name(name)
        self._ensure_open().savepoint(validated)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a transaction savepoint (``ROLLBACK TRANSACTION <name>``)."""
        validated = self._validate_savepoint_name(name)
        self._ensure_open().rollback_to_savepoint(validated)

    @contextmanager
    def transaction(self, *, isolation_level: str | None = None) -> Generator[Self]:
        """Execute a block inside a ``begin()`` / ``commit()`` / ``rollback()`` transaction scope."""
        self.begin(isolation_level)
        try:
            yield self
        except BaseException:
            self.rollback()
            raise
        else:
            self.commit()

    def cancel(self) -> None:
        """Send an out-of-band TDS 5.0 ``ATTENTION`` packet to interrupt an in-flight query."""
        if not self._closed and self._client is not None:
            self._client.cancel()

    def use_database(self, database: str) -> None:
        """Switch the active session database catalog and update the driver's configuration."""
        next_config = self._config_for_database(database)
        self._ensure_open().use_database(database)
        self.config = next_config

    def connect_database(self, database: str, *, connect: bool = True) -> SyncSybaseDriver:
        """Build a new ``SyncSybaseDriver`` targeting ``database`` and sharing this driver's broker."""
        next_config = self._config_for_database(database)
        driver = SyncSybaseDriver(next_config, broker=self._broker)
        if connect:
            driver.connect()
        return driver

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        rowcount, _ = self.execute_dml(sql, parameters, **kwargs)
        return max(int(rowcount), 0)

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Execute a DML or DDL statement via the single-call native path and return ``(rowcount, lastrowid)``."""
        return self._ensure_open().execute_dml(sql, parameters)

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets and return total affected rows."""
        client = self._ensure_open()
        if not parameter_sets:
            return 0
        return int(client.execute_many(sql, list(parameter_sets)))

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query via ``fetch_rows`` and return ``(tuple_rows, column_names)``."""
        return self._ensure_open().fetch_rows(sql, parameters)

    def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query via ``fetch_rows`` and return positional row tuples."""
        rows, _ = self._ensure_open().fetch_rows(sql, parameters)
        return rows

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a ``SELECT`` query and return dictionaries or hydrated ``schema_type`` instances."""
        client = self._ensure_open()
        if schema_type is None or schema_type is dict:
            return client.fetch_dicts(sql, parameters)
        rows, cols = client.fetch_rows(sql, parameters)
        return self.hydrate_rows(rows, cols, schema_type)

    def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising ``NotFoundError`` when empty."""
        rows = self.select(sql, parameters, schema_type=schema_type, **kwargs)
        if not rows:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or ``None`` when empty."""
        rows = self.select(sql, parameters, schema_type=schema_type, **kwargs)
        return rows[0] if rows else None

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query via ``fetch_value`` and return the first scalar column."""
        val = self._ensure_open().fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and materialize the result set as a zero-copy ``ArrowCursor``."""
        raw_cursor = self._ensure_open().select_to_arrow(sql, parameters)
        return self._wrap_arrow_cursor(raw_cursor)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 1024,
        **kwargs: Any,
    ) -> Iterator[ArrowCursor]:
        """Execute a query and yield ``ArrowCursor`` chunks of at most ``batch_size`` rows."""
        chunk = max(1, int(batch_size))
        for raw_batch in self._ensure_open().stream_arrow_batches(sql, parameters, chunk):
            yield self._wrap_arrow_cursor(raw_batch)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Raise ``NotSupportedError`` because Sybase ASE does not support native Arrow bulk load."""
        msg = "Sybase ASE driver does not support load_from_arrow()"
        raise NotSupportedError(msg)
