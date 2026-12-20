"""Synchronous and asynchronous query pipelines for BigQuery drivers."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.bigquery.driver import AsyncBigQueryDriver, SyncBigQueryDriver

__all__ = (
    "AsyncBigQueryPipeline",
    "SyncBigQueryPipeline",
)


class _BigQueryPipelineMixin[DriverT](_SQLPipelineBase[DriverT]):
    """Shared BigQuery pipeline configuration and schema-typed ``select``."""

    __slots__ = ()

    _lazy_scope = False
    _supports_savepoint = False
    _rollback_on_results_error = False
    _default_transaction = False
    _pass_schema_type = True

    def __init__(self, driver: DriverT, *, transaction: bool = False) -> None:
        """Initialize a pipeline bound to the given BigQuery driver."""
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


class SyncBigQueryPipeline(_BigQueryPipelineMixin["SyncBigQueryDriver"], _SyncSQLPipelineBase["SyncBigQueryDriver"]):
    """Synchronous query pipeline batching operations on ``SyncBigQueryDriver``."""

    __slots__ = ()

    _driver: "SyncBigQueryDriver"


class AsyncBigQueryPipeline(
    _BigQueryPipelineMixin["AsyncBigQueryDriver"], _AsyncSQLPipelineBase["AsyncBigQueryDriver"]
):
    """Asynchronous query pipeline batching operations on ``AsyncBigQueryDriver``."""

    __slots__ = ()

    _driver: "AsyncBigQueryDriver"
