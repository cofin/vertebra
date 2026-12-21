"""Synchronous and asynchronous query pipelining for Oracle 26ai."""

from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from vertebra.db.adapters.oracle.core import OracleCore
from vertebra.db.arrow import _hydrate_rows_with_schema
from vertebra.db.driver import InterfaceError
from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _QueuedOp, _SQLPipelineBase, _SyncSQLPipelineBase

if TYPE_CHECKING:
    from vertebra.db.adapters.oracle.driver import AsyncOracleDriver, SyncOracleDriver

__all__ = (
    "AsyncOraclePipeline",
    "SyncOraclePipeline",
)


class _OraclePipelineMixin[DriverT](_SQLPipelineBase[DriverT]):
    """Shared outcome tracking, batch preparation, and hydration for Oracle pipelines."""

    __slots__ = ("_entered", "_flushed", "_outcomes")

    _lazy_scope = False
    _release_savepoint_on_commit = False
    _rollback_on_results_error = False

    _driver: Any

    def __init__(self, driver: DriverT) -> None:
        """Initialize an Oracle pipeline bound to the given driver."""
        super().__init__(driver)
        self._outcomes: tuple[Any, ...] = ()
        self._entered: bool = False
        self._flushed: bool = False

    @property
    def outcomes(self) -> tuple[Any, ...]:
        """Return the `OraclePipelineOutcome` items produced by the most recent `results()` flush."""
        return self._outcomes

    def _allocate_savepoint_name(self) -> str:
        self._driver._pipe_savepoint_seq += 1
        return f"_vtb_pipe_{self._driver._pipe_savepoint_seq}"

    def _build_batch_payload(self, queued: list[_QueuedOp]) -> tuple[list[tuple[str, Any, bool]], Any]:
        features = self._driver.config.driver_features
        batch_payload: list[tuple[str, Any, bool]] = []
        for kind, sql, params, _ in queued:
            coerced = OracleCore.coerce_parameters(params, features=features)
            OracleCore.track_session_context_sql(self._driver._session_context, sql, params)
            batch_payload.append((sql, coerced, kind == "select"))
        return batch_payload, features

    def _finalize_outcomes(
        self,
        queued: list[_QueuedOp],
        raw_outcomes: tuple[Any, ...],
        features: Any,
    ) -> list[Any]:
        self._outcomes = raw_outcomes
        self._driver._last_pipeline_outcomes = raw_outcomes
        for outcome in raw_outcomes:
            if outcome.status == "error" and outcome.error is not None:
                self._failed = True
                raise outcome.error
        hydrated: list[Any] = []
        for (kind, _, _, _), outcome in zip(queued, raw_outcomes, strict=True):
            if kind == "select":
                rows, cols = OracleCore.coerce_result_rows_and_cols(outcome.result, features=features)
                hydrated.append(_hydrate_rows_with_schema(rows, cols, None) if rows else [])
            else:
                rc = int(outcome.result.rowcount) if outcome.result is not None else 0
                hydrated.append(max(rc, 0))
        return hydrated


class SyncOraclePipeline(_OraclePipelineMixin["SyncOracleDriver"], _SyncSQLPipelineBase["SyncOracleDriver"]):
    """Delayed-commit synchronous query pipeline bound to a `SyncOracleDriver`."""

    __slots__ = ()

    _driver: "SyncOracleDriver"

    def __enter__(self) -> Self:
        """Pin a session and open a transaction or nested `SAVEPOINT _vtb_pipe_<n>`."""
        if self._driver._pipeline_active:
            raise InterfaceError("An Oracle pipeline is already active on this driver")
        self._driver._pipeline_active = True
        self._entered = True
        try:
            return super().__enter__()
        except BaseException:
            self._driver._pipeline_active = False
            self._entered = False
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Flush queued operations and commit on clean exit, or discard and roll back on error."""
        try:
            super().__exit__(exc_type, exc_val, exc_tb)
        finally:
            self._driver._pipeline_active = False
            self._entered = False

    def results(self) -> list[Any]:
        """Flush queued pipeline operations on the pinned worker thread without committing."""
        if not self._entered:
            raise InterfaceError("Oracle pipeline must be entered via 'with driver.pipeline() as pipe:'")
        ops = list(self._ops)
        self._ops.clear()
        self._flushed = True
        if not ops:
            self._outcomes = ()
            self._driver._last_pipeline_outcomes = ()
            return []
        batch_payload, features = self._build_batch_payload(ops)
        try:
            with self._driver._checkout_client() as active_client:
                raw_outcomes = tuple(active_client.execute_pipeline_batch(batch_payload, continue_on_error=False))
        except BaseException:
            self._failed = True
            raise
        return self._finalize_outcomes(ops, raw_outcomes, features)


class AsyncOraclePipeline(_OraclePipelineMixin["AsyncOracleDriver"], _AsyncSQLPipelineBase["AsyncOracleDriver"]):
    """Delayed-commit asynchronous query pipeline bound to an `AsyncOracleDriver`."""

    __slots__ = ()

    _driver: "AsyncOracleDriver"

    async def __aenter__(self) -> Self:
        """Pin a session and open an async transaction or nested `SAVEPOINT _vtb_pipe_<n>`."""
        if self._driver._pipeline_active:
            raise InterfaceError("An Oracle pipeline is already active on this driver")
        self._driver._pipeline_active = True
        self._entered = True
        try:
            return await super().__aenter__()
        except BaseException:
            self._driver._pipeline_active = False
            self._entered = False
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Flush queued operations and commit on clean exit, or discard and roll back on error."""
        try:
            await super().__aexit__(exc_type, exc_val, exc_tb)
        finally:
            self._driver._pipeline_active = False
            self._entered = False

    async def results(self) -> list[Any]:
        """Flush queued pipeline operations asynchronously on the pinned worker thread without committing."""
        if not self._entered:
            raise InterfaceError("Oracle pipeline must be entered via 'async with driver.pipeline() as pipe:'")
        ops = list(self._ops)
        self._ops.clear()
        self._flushed = True
        if not ops:
            self._outcomes = ()
            self._driver._last_pipeline_outcomes = ()
            return []
        batch_payload, features = self._build_batch_payload(ops)
        try:
            async with self._driver._checkout_client() as active_client:
                raw_outcomes = tuple(await active_client.execute_pipeline_batch(batch_payload, continue_on_error=False))
        except BaseException:
            self._failed = True
            raise
        return self._finalize_outcomes(ops, raw_outcomes, features)
