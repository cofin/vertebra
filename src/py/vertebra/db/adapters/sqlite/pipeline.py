"""Delayed-commit synchronous and asynchronous query pipelines for the SQLite driver."""

from typing import TYPE_CHECKING, Any

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _QueuedOp, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.sqlite.driver import AsyncSQLiteDriver, SyncSQLiteDriver

__all__ = (
    "AsyncSQLitePipeline",
    "SyncSQLitePipeline",
)


class SyncSQLitePipeline(_SyncSQLPipelineBase["SyncSQLiteDriver"]):
    """Synchronous delayed-commit query pipeline batching operations on `SyncSQLiteDriver`."""

    __slots__ = ()

    _savepoint_prefix = "_vtb_sp"
    _lazy_scope = False
    _release_savepoint_on_rollback = True
    _rollback_on_results_error = False
    _uses_raw_savepoint_sql = True

    _driver: "SyncSQLiteDriver"

    def __init__(self, driver: "SyncSQLiteDriver") -> None:
        """Initialize a pipeline bound to the given SQLite driver."""
        super().__init__(driver)

    def _execute_batch(self, queued: list[_QueuedOp]) -> list[Any]:
        return self._driver.execute_pipeline([(kind, sql, params) for kind, sql, params, _ in queued])


class AsyncSQLitePipeline(_AsyncSQLPipelineBase["AsyncSQLiteDriver"]):
    """Asynchronous delayed-commit query pipeline batching operations on `AsyncSQLiteDriver`."""

    __slots__ = ()

    _savepoint_prefix = "_vtb_sp"
    _lazy_scope = False
    _release_savepoint_on_rollback = True
    _rollback_on_results_error = False
    _uses_raw_savepoint_sql = True

    _driver: "AsyncSQLiteDriver"

    def __init__(self, driver: "AsyncSQLiteDriver") -> None:
        """Initialize a pipeline bound to the given SQLite driver."""
        super().__init__(driver)

    async def _execute_batch(self, queued: list[_QueuedOp]) -> list[Any]:
        return await self._driver.execute_pipeline([(kind, sql, params) for kind, sql, params, _ in queued])
