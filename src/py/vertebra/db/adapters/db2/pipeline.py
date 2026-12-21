"""Transactional query pipelining (`SyncDB2Pipeline` and `AsyncDB2Pipeline`) for IBM Db2."""

from typing import TYPE_CHECKING

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.db2.driver import AsyncDB2Driver, SyncDB2Driver

__all__ = (
    "AsyncDB2Pipeline",
    "SyncDB2Pipeline",
)


class SyncDB2Pipeline(_SyncSQLPipelineBase["SyncDB2Driver"]):
    """Synchronous IBM Db2 query pipeline with delayed commit and savepoint nesting."""

    __slots__ = ()

    _driver: "SyncDB2Driver"

    def __init__(self, driver: "SyncDB2Driver") -> None:
        """Initialize a pipeline bound to the given IBM Db2 driver without performing I/O."""
        super().__init__(driver)


class AsyncDB2Pipeline(_AsyncSQLPipelineBase["AsyncDB2Driver"]):
    """Asynchronous IBM Db2 query pipeline with delayed commit and savepoint nesting."""

    __slots__ = ()

    _driver: "AsyncDB2Driver"

    def __init__(self, driver: "AsyncDB2Driver") -> None:
        """Initialize a pipeline bound to the given IBM Db2 driver without performing I/O."""
        super().__init__(driver)
