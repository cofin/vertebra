"""Shared synchronous and asynchronous SQL query pipeline bases with unique savepoints."""

import itertools
import threading
from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import Any, ClassVar, Self

from vertebra.utils.concurrency import shield_cleanup

__all__ = (
    "_AsyncSQLPipelineBase",
    "_SQLPipelineBase",
    "_SyncSQLPipelineBase",
    "_next_pipeline_savepoint_name",
)

type _QueuedOp = tuple[str, str, Sequence[Any] | Mapping[str, Any] | None, type[Any] | None]

_PIPELINE_SAVEPOINT_LOCK = threading.Lock()
_PIPELINE_SAVEPOINT_COUNTER = itertools.count(1)


def _next_pipeline_savepoint_name(prefix: str = "_vtb_pipe") -> str:
    """Return a thread-safe, globally unique savepoint identifier for nested pipelines."""
    with _PIPELINE_SAVEPOINT_LOCK:
        seq = next(_PIPELINE_SAVEPOINT_COUNTER)
    return f"{prefix}_{seq}"


class _SQLPipelineBase[DriverT]:
    """Shared no-I/O state, savepoint naming, and operation queueing for SQL pipelines."""

    __slots__ = (
        "_driver",
        "_failed",
        "_ops",
        "_owns_tx",
        "_savepoint_name",
        "_settled",
        "_transaction",
        "_tx_active",
    )

    _savepoint_prefix: ClassVar[str] = "_vtb_pipe"
    _lazy_scope: ClassVar[bool] = True
    _supports_savepoint: ClassVar[bool] = True
    _release_savepoint_on_commit: ClassVar[bool] = True
    _release_savepoint_on_rollback: ClassVar[bool] = False
    _rollback_on_results_error: ClassVar[bool] = True
    _default_transaction: ClassVar[bool] = True
    _pass_schema_type: ClassVar[bool] = False
    _uses_raw_savepoint_sql: ClassVar[bool] = False

    def __init__(self, driver: DriverT, *, transaction: bool | None = None) -> None:
        """Initialize a pipeline bound to ``driver`` without performing I/O."""
        self._driver: DriverT = driver
        self._transaction: bool = self._default_transaction if transaction is None else bool(transaction)
        self._ops: list[_QueuedOp] = []
        self._tx_active: bool = False
        self._owns_tx: bool = False
        self._savepoint_name: str | None = None
        self._failed: bool = False
        self._settled: bool = False

    @property
    def _queue(self) -> list[_QueuedOp]:
        """Return the queued pipeline operations list."""
        return self._ops

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Queue a DML or DDL statement for ordered pipeline execution."""
        self._ops.append(("execute", sql, parameters, None))

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Queue a row-returning ``SELECT`` statement for ordered pipeline execution."""
        self._ops.append(("select", sql, parameters, None))

    def _reset_scope_state(self) -> None:
        """Reset transient scope tracking flags when entering a pipeline context."""
        self._failed = False
        self._settled = False
        self._tx_active = False
        self._owns_tx = False
        self._savepoint_name = None

    def _allocate_savepoint_name(self) -> str:
        """Allocate the next unique savepoint name for this pipeline."""
        return _next_pipeline_savepoint_name(self._savepoint_prefix)


class _SyncSQLPipelineBase[DriverT](_SQLPipelineBase[DriverT]):
    """Synchronous SQL pipeline base with delayed commit and nested savepoint lifecycle."""

    __slots__ = ()

    _driver: Any

    def __enter__(self) -> Self:
        """Enter the synchronous pipeline context, opening a scope eagerly when configured."""
        self._reset_scope_state()
        if not self._lazy_scope:
            self._begin_scope()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Flush queued operations and commit on clean exit, or discard and roll back on error."""
        if exc_type is not None or self._failed:
            self._ops.clear()
            self._rollback_scope()
            return
        if self._ops:
            try:
                self.results()
            except BaseException:
                self._ops.clear()
                self._rollback_scope()
                raise
        self._commit_scope()

    def results(self) -> list[Any]:
        """Execute all queued operations in FIFO order and return their results."""
        if self._failed or not self._ops:
            self._ops.clear()
            return []
        queued = list(self._ops)
        self._ops.clear()
        try:
            if self._lazy_scope:
                self._begin_scope()
            return self._execute_batch(queued)
        except BaseException:
            self._failed = True
            if self._rollback_on_results_error:
                self._rollback_scope()
            raise

    def _execute_batch(self, queued: list[_QueuedOp]) -> list[Any]:
        """Execute queued statements sequentially against ``self._driver``."""
        out: list[Any] = []
        if self._pass_schema_type:
            for kind, sql, params, schema_type in queued:
                if kind == "select":
                    out.append(self._driver.select(sql, params, schema_type=schema_type))
                else:
                    out.append(self._driver.execute(sql, params))
        else:
            for kind, sql, params, _ in queued:
                if kind == "execute":
                    out.append(self._driver.execute(sql, params))
                else:
                    out.append(self._driver.select(sql, params))
        return out

    def _begin_scope(self) -> None:
        if not self._transaction or self._tx_active:
            return
        if self._driver.in_transaction:
            if not self._supports_savepoint:
                return
            sp_name = self._allocate_savepoint_name()
            if self._uses_raw_savepoint_sql:
                self._driver.execute(f'SAVEPOINT "{sp_name}"')
                self._savepoint_name = sp_name
            else:
                returned = self._driver.savepoint(sp_name)
                self._savepoint_name = returned if isinstance(returned, str) and returned else sp_name
            self._owns_tx = False
        else:
            self._driver.begin()
            self._owns_tx = True
            self._savepoint_name = None
        self._tx_active = True

    def _commit_scope(self) -> None:
        if self._settled or not self._tx_active:
            return
        self._settled = True
        try:
            if self._owns_tx:
                self._driver.commit()
            elif self._savepoint_name is not None and self._release_savepoint_on_commit:
                if self._uses_raw_savepoint_sql:
                    self._driver.execute(f'RELEASE SAVEPOINT "{self._savepoint_name}"')
                else:
                    self._driver.release_savepoint(self._savepoint_name)
        finally:
            self._tx_active = False
            self._owns_tx = False
            self._savepoint_name = None

    def _rollback_scope(self) -> None:
        if self._settled or not self._tx_active:
            return
        self._settled = True
        try:
            if self._owns_tx:
                self._driver.rollback()
            elif self._savepoint_name is not None:
                if self._uses_raw_savepoint_sql:
                    self._driver.execute(f'ROLLBACK TO SAVEPOINT "{self._savepoint_name}"')
                    if self._release_savepoint_on_rollback:
                        self._driver.execute(f'RELEASE SAVEPOINT "{self._savepoint_name}"')
                else:
                    self._driver.rollback_to_savepoint(self._savepoint_name)
                    if self._release_savepoint_on_rollback:
                        self._driver.release_savepoint(self._savepoint_name)
        finally:
            self._tx_active = False
            self._owns_tx = False
            self._savepoint_name = None


class _AsyncSQLPipelineBase[DriverT](_SQLPipelineBase[DriverT]):
    """Asynchronous SQL pipeline base with delayed commit, nested savepoints, and shielded rollback."""

    __slots__ = ()

    _driver: Any

    async def __aenter__(self) -> Self:
        """Enter the asynchronous pipeline context, opening a scope eagerly when configured."""
        self._reset_scope_state()
        if not self._lazy_scope:
            await self._begin_scope()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Flush queued operations and commit on clean exit, or discard and roll back under shield on error."""
        if exc_type is not None or self._failed:
            self._ops.clear()
            await shield_cleanup(self._rollback_scope())
            return
        if self._ops:
            try:
                await self.results()
            except BaseException:
                self._ops.clear()
                await shield_cleanup(self._rollback_scope())
                raise
        await self._commit_scope()

    async def results(self) -> list[Any]:
        """Execute all queued operations asynchronously in FIFO order and return their results."""
        if self._failed or not self._ops:
            self._ops.clear()
            return []
        queued = list(self._ops)
        self._ops.clear()
        try:
            if self._lazy_scope:
                await self._begin_scope()
            return await self._execute_batch(queued)
        except BaseException:
            self._failed = True
            if self._rollback_on_results_error:
                await shield_cleanup(self._rollback_scope())
            raise

    async def _execute_batch(self, queued: list[_QueuedOp]) -> list[Any]:
        """Execute queued statements sequentially against ``self._driver``."""
        out: list[Any] = []
        if self._pass_schema_type:
            for kind, sql, params, schema_type in queued:
                if kind == "select":
                    out.append(await self._driver.select(sql, params, schema_type=schema_type))
                else:
                    out.append(await self._driver.execute(sql, params))
        else:
            for kind, sql, params, _ in queued:
                if kind == "execute":
                    out.append(await self._driver.execute(sql, params))
                else:
                    out.append(await self._driver.select(sql, params))
        return out

    async def _begin_scope(self) -> None:
        if not self._transaction or self._tx_active:
            return
        if self._driver.in_transaction:
            if not self._supports_savepoint:
                return
            sp_name = self._allocate_savepoint_name()
            if self._uses_raw_savepoint_sql:
                await self._driver.execute(f'SAVEPOINT "{sp_name}"')
                self._savepoint_name = sp_name
            else:
                returned = await self._driver.savepoint(sp_name)
                self._savepoint_name = returned if isinstance(returned, str) and returned else sp_name
            self._owns_tx = False
        else:
            await self._driver.begin()
            self._owns_tx = True
            self._savepoint_name = None
        self._tx_active = True

    async def _commit_scope(self) -> None:
        if self._settled or not self._tx_active:
            return
        self._settled = True
        try:
            if self._owns_tx:
                await self._driver.commit()
            elif self._savepoint_name is not None and self._release_savepoint_on_commit:
                if self._uses_raw_savepoint_sql:
                    await self._driver.execute(f'RELEASE SAVEPOINT "{self._savepoint_name}"')
                else:
                    await self._driver.release_savepoint(self._savepoint_name)
        finally:
            self._tx_active = False
            self._owns_tx = False
            self._savepoint_name = None

    async def _rollback_scope(self) -> None:
        if self._settled or not self._tx_active:
            return
        self._settled = True
        try:
            if self._owns_tx:
                await self._driver.rollback()
            elif self._savepoint_name is not None:
                if self._uses_raw_savepoint_sql:
                    await self._driver.execute(f'ROLLBACK TO SAVEPOINT "{self._savepoint_name}"')
                    if self._release_savepoint_on_rollback:
                        await self._driver.execute(f'RELEASE SAVEPOINT "{self._savepoint_name}"')
                else:
                    await self._driver.rollback_to_savepoint(self._savepoint_name)
                    if self._release_savepoint_on_rollback:
                        await self._driver.release_savepoint(self._savepoint_name)
        finally:
            self._tx_active = False
            self._owns_tx = False
            self._savepoint_name = None
