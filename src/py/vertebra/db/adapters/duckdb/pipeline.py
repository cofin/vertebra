"""Delayed-commit synchronous and asynchronous query pipelines for the DuckDB driver."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.duckdb.driver import AsyncDuckDBDriver, SyncDuckDBDriver

__all__ = (
    "AsyncDuckDBPipeline",
    "SyncDuckDBPipeline",
)


class _DuckDBPipelineMixin[DriverT](_SQLPipelineBase[DriverT]):
    """Shared DuckDB pipeline configuration and schema-typed ``select``."""

    __slots__ = ()

    _lazy_scope = False
    _rollback_on_results_error = False
    _pass_schema_type = True

    def __init__(self, driver: DriverT, *, transaction: bool = True) -> None:
        """Initialize a pipeline bound to the given DuckDB driver."""
        super().__init__(driver, transaction=transaction)

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> None:
        """Queue a `SELECT` query for ordered execution."""
        self._ops.append(("select", sql, parameters, schema_type))


class SyncDuckDBPipeline(_DuckDBPipelineMixin["SyncDuckDBDriver"], _SyncSQLPipelineBase["SyncDuckDBDriver"]):
    """Synchronous delayed-commit query pipeline batching operations on `SyncDuckDBDriver`."""

    __slots__ = ()

    _driver: "SyncDuckDBDriver"


class AsyncDuckDBPipeline(_DuckDBPipelineMixin["AsyncDuckDBDriver"], _AsyncSQLPipelineBase["AsyncDuckDBDriver"]):
    """Asynchronous delayed-commit query pipeline batching operations on `AsyncDuckDBDriver`."""

    __slots__ = ()

    _driver: "AsyncDuckDBDriver"
