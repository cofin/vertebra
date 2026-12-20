"""Synchronous and asynchronous query pipelines for Databricks SQL drivers."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.databricks.driver import AsyncDatabricksDriver, SyncDatabricksDriver

__all__ = (
    "AsyncDatabricksPipeline",
    "SyncDatabricksPipeline",
)


class _DatabricksPipelineMixin[DriverT](_SQLPipelineBase[DriverT]):
    """Shared Databricks pipeline configuration and schema-typed ``select``."""

    __slots__ = ()

    _lazy_scope = False
    _supports_savepoint = False
    _rollback_on_results_error = False
    _default_transaction = False
    _pass_schema_type = True

    def __init__(self, driver: DriverT, *, transaction: bool = False) -> None:
        """Initialize a pipeline bound to the given Databricks driver."""
        super().__init__(driver, transaction=transaction)

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> None:
        """Queue a ``SELECT`` query for ordered execution."""
        self._ops.append(("select", sql, parameters, schema_type))


class SyncDatabricksPipeline(
    _DatabricksPipelineMixin["SyncDatabricksDriver"], _SyncSQLPipelineBase["SyncDatabricksDriver"]
):
    """Synchronous query pipeline batching operations on ``SyncDatabricksDriver``."""

    __slots__ = ()

    _driver: "SyncDatabricksDriver"


class AsyncDatabricksPipeline(
    _DatabricksPipelineMixin["AsyncDatabricksDriver"], _AsyncSQLPipelineBase["AsyncDatabricksDriver"]
):
    """Asynchronous query pipeline batching operations on ``AsyncDatabricksDriver``."""

    __slots__ = ()

    _driver: "AsyncDatabricksDriver"
