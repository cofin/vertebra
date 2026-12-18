"""Transactional query pipelining (`SyncSybasePipeline` and `AsyncSybasePipeline`) for Sybase ASE."""

import itertools
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Self

from anyio import CancelScope

if TYPE_CHECKING:
    from vertebra.db.adapters.sybase.driver import AsyncSybaseDriver, SyncSybaseDriver

__all__ = (
    "AsyncSybasePipeline",
    "SyncSybasePipeline",
)


class _SybasePipelineBase[DriverT]:
    """Shared no-I/O state and operation queueing for Sybase ASE pipelines."""

    __slots__ = (
        "_driver",
        "_failed",
        "_owns_outer_tx",
        "_queue",
        "_savepoint_name",
        "_tx_active",
    )

    def __init__(self, driver: DriverT) -> None:
        """Initialize a pipeline bound to the given Sybase ASE driver without performing I/O."""
        self._driver: DriverT = driver
        self._queue: list[tuple[str, str, Sequence[Any] | Mapping[str, Any] | None]] = []
        self._tx_active: bool = False
        self._owns_outer_tx: bool = False
        self._savepoint_name: str | None = None
        self._failed: bool = False

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Queue a DML or DDL statement for batched pipeline execution."""
        self._queue.append(("execute", sql, parameters))

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Queue a row-returning ``SELECT`` statement for batched pipeline execution."""
        self._queue.append(("select", sql, parameters))


class SyncSybasePipeline(_SybasePipelineBase["SyncSybaseDriver"]):
    """Synchronous Sybase ASE query pipeline with delayed commit and ``SAVE TRANSACTION`` nesting."""

    __slots__ = ()

    _driver: "SyncSybaseDriver"

    def __enter__(self) -> Self:
        """Enter the synchronous pipeline context without performing I/O."""
        self._failed = False
        self._tx_active = False
        self._owns_outer_tx = False
        self._savepoint_name = None
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush queued operations and commit on clean exit, or discard and roll back on error."""
        if exc_type is not None or self._failed:
            self._queue.clear()
            if self._tx_active:
                self._rollback_active()
            return
        if self._queue:
            try:
                self.results()
            except BaseException:
                self._queue.clear()
                if self._tx_active:
                    self._rollback_active()
                raise
        if self._tx_active:
            self._commit_active()

    def results(self) -> list[Any]:
        """Execute all queued pipeline operations inside a delayed-commit transaction or savepoint."""
        if self._failed or not self._queue:
            self._queue.clear()
            return []
        ops = list(self._queue)
        self._queue.clear()
        out: list[Any] = []
        try:
            self._ensure_tx_started()
            for kind, sql, parameters in ops:
                if kind == "execute":
                    out.append(self._driver.execute(sql, parameters))
                else:
                    out.append(self._driver.select(sql, parameters))
        except BaseException:
            self._failed = True
            if self._tx_active:
                self._rollback_active()
            raise
        return out

    def _ensure_tx_started(self) -> None:
        if self._tx_active:
            return
        if self._driver.in_transaction:
            sp_name = f"_vtb_pipe_{next(_PIPELINE_SAVEPOINT_COUNTER)}"
            self._driver.savepoint(sp_name)
            self._savepoint_name = sp_name
            self._owns_outer_tx = False
        else:
            self._driver.begin()
            self._savepoint_name = None
            self._owns_outer_tx = True
        self._tx_active = True

    def _commit_active(self) -> None:
        try:
            if self._owns_outer_tx:
                self._driver.commit()
        finally:
            self._tx_active = False
            self._owns_outer_tx = False
            self._savepoint_name = None

    def _rollback_active(self) -> None:
        try:
            if self._owns_outer_tx:
                self._driver.rollback()
            elif self._savepoint_name is not None:
                self._driver.rollback_to_savepoint(self._savepoint_name)
        finally:
            self._tx_active = False
            self._owns_outer_tx = False
            self._savepoint_name = None


_PIPELINE_SAVEPOINT_COUNTER = itertools.count(1)


class AsyncSybasePipeline(_SybasePipelineBase["AsyncSybaseDriver"]):
    """Asynchronous Sybase ASE query pipeline with delayed commit and ``SAVE TRANSACTION`` nesting."""

    __slots__ = ()

    _driver: "AsyncSybaseDriver"

    async def __aenter__(self) -> Self:
        """Enter the asynchronous pipeline context without performing I/O."""
        self._failed = False
        self._tx_active = False
        self._owns_outer_tx = False
        self._savepoint_name = None
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush queued operations and commit on clean exit, or discard and roll back on error."""
        if exc_type is not None or self._failed:
            self._queue.clear()
            if self._tx_active:
                with CancelScope(shield=True):
                    await self._rollback_active()
            return
        if self._queue:
            try:
                await self.results()
            except BaseException:
                self._queue.clear()
                if self._tx_active:
                    with CancelScope(shield=True):
                        await self._rollback_active()
                raise
        if self._tx_active:
            await self._commit_active()

    async def results(self) -> list[Any]:
        """Execute all queued pipeline operations asynchronously inside a transaction or savepoint."""
        if self._failed or not self._queue:
            self._queue.clear()
            return []
        ops = list(self._queue)
        self._queue.clear()
        out: list[Any] = []
        try:
            await self._ensure_tx_started()
            for kind, sql, parameters in ops:
                if kind == "execute":
                    out.append(await self._driver.execute(sql, parameters))
                else:
                    out.append(await self._driver.select(sql, parameters))
        except BaseException:
            self._failed = True
            if self._tx_active:
                with CancelScope(shield=True):
                    await self._rollback_active()
            raise
        return out

    async def _ensure_tx_started(self) -> None:
        if self._tx_active:
            return
        if self._driver.in_transaction:
            sp_name = f"_vtb_pipe_{next(_PIPELINE_SAVEPOINT_COUNTER)}"
            await self._driver.savepoint(sp_name)
            self._savepoint_name = sp_name
            self._owns_outer_tx = False
        else:
            await self._driver.begin()
            self._savepoint_name = None
            self._owns_outer_tx = True
        self._tx_active = True

    async def _commit_active(self) -> None:
        try:
            if self._owns_outer_tx:
                await self._driver.commit()
        finally:
            self._tx_active = False
            self._owns_outer_tx = False
            self._savepoint_name = None

    async def _rollback_active(self) -> None:
        try:
            if self._owns_outer_tx:
                await self._driver.rollback()
            elif self._savepoint_name is not None:
                await self._driver.rollback_to_savepoint(self._savepoint_name)
        finally:
            self._tx_active = False
            self._owns_outer_tx = False
            self._savepoint_name = None


_PIPELINE_SAVEPOINT_COUNTER = itertools.count(1)
