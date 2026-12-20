"""Transactional query pipelining (`SyncMSSQLPipeline` and `AsyncMSSQLPipeline`) for SQL Server."""

from typing import TYPE_CHECKING

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.mssql.driver import AsyncMSSQLDriver, SyncMSSQLDriver

__all__ = (
    "AsyncMSSQLPipeline",
    "SyncMSSQLPipeline",
)


class SyncMSSQLPipeline(_SyncSQLPipelineBase["SyncMSSQLDriver"]):
    """Synchronous SQL Server query pipeline with delayed commit and `SAVE TRANSACTION` nesting."""

    __slots__ = ()

    _driver: "SyncMSSQLDriver"

    def __init__(self, driver: "SyncMSSQLDriver") -> None:
        """Initialize a pipeline bound to the given SQL Server driver."""
        super().__init__(driver)


class AsyncMSSQLPipeline(_AsyncSQLPipelineBase["AsyncMSSQLDriver"]):
    """Asynchronous SQL Server query pipeline with delayed commit and `SAVE TRANSACTION` nesting."""

    __slots__ = ()

    _driver: "AsyncMSSQLDriver"

    def __init__(self, driver: "AsyncMSSQLDriver") -> None:
        """Initialize a pipeline bound to the given SQL Server driver."""
        super().__init__(driver)
