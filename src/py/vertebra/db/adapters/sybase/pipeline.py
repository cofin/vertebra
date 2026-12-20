"""Transactional query pipelining (`SyncSybasePipeline` and `AsyncSybasePipeline`) for Sybase ASE."""

from typing import TYPE_CHECKING

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.sybase.driver import AsyncSybaseDriver, SyncSybaseDriver

__all__ = (
    "AsyncSybasePipeline",
    "SyncSybasePipeline",
)


class SyncSybasePipeline(_SyncSQLPipelineBase["SyncSybaseDriver"]):
    """Synchronous Sybase ASE query pipeline with delayed commit and ``SAVE TRANSACTION`` nesting."""

    __slots__ = ()

    _release_savepoint_on_commit = False

    _driver: "SyncSybaseDriver"

    def __init__(self, driver: "SyncSybaseDriver") -> None:
        """Initialize a pipeline bound to the given Sybase ASE driver without performing I/O."""
        super().__init__(driver)


class AsyncSybasePipeline(_AsyncSQLPipelineBase["AsyncSybaseDriver"]):
    """Asynchronous Sybase ASE query pipeline with delayed commit and ``SAVE TRANSACTION`` nesting."""

    __slots__ = ()

    _release_savepoint_on_commit = False

    _driver: "AsyncSybaseDriver"

    def __init__(self, driver: "AsyncSybaseDriver") -> None:
        """Initialize a pipeline bound to the given Sybase ASE driver without performing I/O."""
        super().__init__(driver)
