"""Sequential transaction-scoped pipeline context managers for MySQL and MariaDB drivers."""

from typing import TYPE_CHECKING

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.mysql.driver import AsyncMySQLDriver, SyncMySQLDriver

__all__ = (
    "AsyncMySQLPipeline",
    "SyncMySQLPipeline",
)


class SyncMySQLPipeline(_SyncSQLPipelineBase["SyncMySQLDriver"]):
    """Synchronous batch pipeline for `SyncMySQLDriver`.

    Queues `execute()` and `select()` operations and runs them inside an outer
    transaction or nested `SAVEPOINT` when `results()` is invoked or on clean
    context exit, committing or releasing the savepoint on clean exit and
    discarding unexecuted ops and rolling back on error.
    """

    __slots__ = ()

    _savepoint_prefix = "_vtb_mysql_pipe"
    _release_savepoint_on_rollback = True

    _driver: "SyncMySQLDriver"

    def __init__(self, driver: "SyncMySQLDriver") -> None:
        """Initialize a pipeline bound to the given MySQL driver."""
        super().__init__(driver)


class AsyncMySQLPipeline(_AsyncSQLPipelineBase["AsyncMySQLDriver"]):
    """Asynchronous batch pipeline for `AsyncMySQLDriver`.

    Queues `execute()` and `select()` operations and runs them inside an outer
    transaction or nested `SAVEPOINT` when `await results()` is invoked or on
    clean context exit, committing or releasing the savepoint on clean exit and
    discarding unexecuted ops and rolling back on error.
    """

    __slots__ = ()

    _savepoint_prefix = "_vtb_mysql_pipe"
    _release_savepoint_on_rollback = True

    _driver: "AsyncMySQLDriver"

    def __init__(self, driver: "AsyncMySQLDriver") -> None:
        """Initialize a pipeline bound to the given MySQL driver."""
        super().__init__(driver)
