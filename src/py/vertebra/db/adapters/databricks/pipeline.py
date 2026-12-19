"""Synchronous and asynchronous query pipelines for Databricks SQL drivers."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Self

from anyio import CancelScope

if TYPE_CHECKING:
    from vertebra.db.adapters.databricks.driver import AsyncDatabricksDriver, SyncDatabricksDriver

__all__ = (
    "AsyncDatabricksPipeline",
    "SyncDatabricksPipeline",
)


class _DatabricksPipelineBase[DriverT]:
    """Shared no-I/O state and operation queueing for Databricks pipelines."""

    __slots__ = ("_driver", "_failed", "_opened_transaction", "_ops", "_transaction")

    def __init__(self, driver: DriverT, *, transaction: bool = False) -> None:
        """Initialize a pipeline bound to the given Databricks driver."""
        self._driver: DriverT = driver
        self._transaction: bool = bool(transaction)
        self._opened_transaction: bool = False
        self._failed: bool = False
        self._ops: list[tuple[str, str, Sequence[Any] | Mapping[str, Any] | None, type[Any] | None]] = []

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Queue a DML or DDL statement for ordered execution."""
        self._ops.append(("execute", sql, parameters, None))

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> None:
        """Queue a ``SELECT`` query for ordered execution."""
        self._ops.append(("select", sql, parameters, schema_type))


class SyncDatabricksPipeline(_DatabricksPipelineBase["SyncDatabricksDriver"]):
    """Synchronous query pipeline batching operations on ``SyncDatabricksDriver``."""

    __slots__ = ()

    _driver: "SyncDatabricksDriver"

    def __enter__(self) -> Self:
        """Enter the synchronous pipeline context, optionally opening a session transaction."""
        self._failed = False
        self._opened_transaction = False
        if self._transaction and not self._driver.in_transaction:
            self._driver.begin()
            self._opened_transaction = True
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush remaining operations and commit on clean exit, or roll back on error."""
        if exc_type is not None or self._failed:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                self._driver.rollback()
            return

        try:
            if self._ops:
                self.results()
        except BaseException:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                self._driver.rollback()
            raise

        if self._opened_transaction:
            self._opened_transaction = False
            self._driver.commit()

    def results(self) -> list[Any]:
        """Execute all queued operations in FIFO order and return their results."""
        if self._failed or not self._ops:
            self._ops.clear()
            return []
        queued = list(self._ops)
        self._ops.clear()
        out: list[Any] = []
        try:
            for kind, sql, params, schema_type in queued:
                if kind == "select":
                    out.append(self._driver.select(sql, params, schema_type=schema_type))
                else:
                    out.append(self._driver.execute(sql, params))
        except BaseException:
            self._failed = True
            raise
        return out


class AsyncDatabricksPipeline(_DatabricksPipelineBase["AsyncDatabricksDriver"]):
    """Asynchronous query pipeline batching operations on ``AsyncDatabricksDriver``."""

    __slots__ = ()

    _driver: "AsyncDatabricksDriver"

    async def __aenter__(self) -> Self:
        """Enter the asynchronous pipeline context, optionally opening a session transaction."""
        self._failed = False
        self._opened_transaction = False
        if self._transaction and not self._driver.in_transaction:
            await self._driver.begin()
            self._opened_transaction = True
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush remaining operations and commit on clean exit, or roll back under a shielded scope on error."""
        if exc_type is not None or self._failed:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                with CancelScope(shield=True):
                    await self._driver.rollback()
            return

        try:
            if self._ops:
                await self.results()
        except BaseException:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                with CancelScope(shield=True):
                    await self._driver.rollback()
            raise

        if self._opened_transaction:
            self._opened_transaction = False
            await self._driver.commit()

    async def results(self) -> list[Any]:
        """Execute all queued operations asynchronously in FIFO order and return their results."""
        if self._failed or not self._ops:
            self._ops.clear()
            return []
        queued = list(self._ops)
        self._ops.clear()
        out: list[Any] = []
        try:
            for kind, sql, params, schema_type in queued:
                if kind == "select":
                    out.append(await self._driver.select(sql, params, schema_type=schema_type))
                else:
                    out.append(await self._driver.execute(sql, params))
        except BaseException:
            self._failed = True
            raise
        return out
