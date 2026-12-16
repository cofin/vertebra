"""Transactional query pipelines (`SyncSpannerPipeline` and `AsyncSpannerPipeline`) for Cloud Spanner."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Self

from anyio import CancelScope

if TYPE_CHECKING:
    from vertebra.db.adapters.spanner.driver import AsyncSpannerDriver, SyncSpannerDriver

__all__ = (
    "AsyncSpannerPipeline",
    "SyncSpannerPipeline",
)

_DDL_KEYWORDS = frozenset({"CREATE", "ALTER", "DROP"})


def _strip_leading_comments(sql: str) -> str:
    text = sql.lstrip()
    while text:
        if text.startswith("--"):
            newline = text.find("\n")
            text = "" if newline < 0 else text[newline + 1 :].lstrip()
            continue
        if text.startswith("/*"):
            end = text.find("*/")
            text = "" if end < 0 else text[end + 2 :].lstrip()
            continue
        break
    return text


def _is_ddl_sql(sql: str) -> bool:
    parts = _strip_leading_comments(sql).split(None, 1)
    return bool(parts and parts[0].upper() in _DDL_KEYWORDS)


def _partition_pipeline_ops(
    ops: Sequence[tuple[str, str, Sequence[Any] | Mapping[str, Any] | None, type[Any] | None]],
    *,
    batch_dml: bool,
) -> list[tuple[str, Any, Any, Any]]:
    steps: list[tuple[str, Any, Any, Any]] = []
    dml_run: list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]] = []

    def _flush_dml() -> None:
        if not dml_run:
            return
        if len(dml_run) > 1:
            steps.append(("batch_dml", list(dml_run), None, None))
        else:
            sql, params = dml_run[0]
            steps.append(("execute", sql, params, None))
        dml_run.clear()

    for kind, sql, params, schema_type in ops:
        if kind == "execute" and batch_dml and not _is_ddl_sql(sql):
            dml_run.append((sql, params))
        else:
            _flush_dml()
            steps.append((kind, sql, params, schema_type))
    _flush_dml()
    return steps


class _SpannerPipelineBase[DriverT]:
    """Shared no-I/O state and operation queueing for Cloud Spanner pipelines."""

    __slots__ = (
        "_driver",
        "_exclude_txn_from_change_streams",
        "_failed",
        "_max_commit_delay_ms",
        "_opened_transaction",
        "_ops",
        "_transaction",
        "_transaction_tag",
    )

    def __init__(
        self,
        driver: DriverT,
        *,
        transaction: bool = True,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> None:
        """Initialize a Cloud Spanner pipeline bound to `driver` without performing I/O."""
        self._driver: DriverT = driver
        self._transaction: bool = bool(transaction)
        self._transaction_tag: str | None = transaction_tag
        self._max_commit_delay_ms: int | None = max_commit_delay_ms
        self._exclude_txn_from_change_streams: bool = bool(exclude_txn_from_change_streams)
        self._opened_transaction: bool = False
        self._failed: bool = False
        self._ops: list[tuple[str, str, Sequence[Any] | Mapping[str, Any] | None, type[Any] | None]] = []

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Queue a DML or DDL statement for ordered pipeline execution."""
        self._ops.append(("execute", sql, parameters, None))

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> None:
        """Queue a `SELECT` query for ordered pipeline execution."""
        self._ops.append(("select", sql, parameters, schema_type))


class SyncSpannerPipeline(_SpannerPipelineBase["SyncSpannerDriver"]):
    """Synchronous Cloud Spanner pipeline batching contiguous DML via `execute_batch_dml`."""

    __slots__ = ()

    _driver: "SyncSpannerDriver"

    def __enter__(self) -> Self:
        """Enter the synchronous pipeline context without eagerly starting a transaction."""
        self._failed = False
        self._opened_transaction = False
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush queued operations and commit on clean exit, or roll back owned transactions on error."""
        if exc_type is not None or self._failed:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                self._driver.rollback()
            return

        try:
            if self._ops:
                self.results()
        except BaseException:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                self._driver.rollback()
            raise

        if self._opened_transaction:
            self._opened_transaction = False
            self._driver.commit()

    def results(self) -> list[Any]:
        """Execute queued operations in FIFO order, coalescing contiguous DML inside a transaction."""
        if self._failed or not self._ops:
            self._ops.clear()
            return []

        if self._transaction and not self._opened_transaction and not self._driver.in_transaction:
            self._driver.begin(
                transaction_tag=self._transaction_tag,
                max_commit_delay_ms=self._max_commit_delay_ms,
                exclude_txn_from_change_streams=self._exclude_txn_from_change_streams,
            )
            self._opened_transaction = True

        queued = list(self._ops)
        self._ops.clear()
        steps = _partition_pipeline_ops(queued, batch_dml=self._driver.in_transaction)
        out: list[Any] = []
        try:
            for kind, first, second, third in steps:
                if kind == "batch_dml":
                    counts = self._driver.execute_batch_dml(first)
                    out.extend(int(count) for count in counts)
                elif kind == "select":
                    out.append(self._driver.select(first, second, schema_type=third))
                else:
                    out.append(self._driver.execute(first, second))
        except BaseException:
            self._failed = True
            if self._opened_transaction:
                self._opened_transaction = False
                self._driver.rollback()
            raise
        return out


class AsyncSpannerPipeline(_SpannerPipelineBase["AsyncSpannerDriver"]):
    """Asynchronous Cloud Spanner pipeline batching contiguous DML via `execute_batch_dml`."""

    __slots__ = ()

    _driver: "AsyncSpannerDriver"

    async def __aenter__(self) -> Self:
        """Enter the asynchronous pipeline context without eagerly starting a transaction."""
        self._failed = False
        self._opened_transaction = False
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Flush queued operations and commit on clean exit, or roll back under a shielded scope on error."""
        if exc_type is not None or self._failed:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                with CancelScope(shield=True):
                    await self._driver.rollback()
            return

        try:
            if self._ops:
                await self.results()
        except BaseException:
            self._ops.clear()
            if self._opened_transaction:
                self._opened_transaction = False
                with CancelScope(shield=True):
                    await self._driver.rollback()
            raise

        if self._opened_transaction:
            self._opened_transaction = False
            await self._driver.commit()

    async def results(self) -> list[Any]:
        """Execute queued operations asynchronously in FIFO order, coalescing contiguous DML."""
        if self._failed or not self._ops:
            self._ops.clear()
            return []

        if self._transaction and not self._opened_transaction and not self._driver.in_transaction:
            await self._driver.begin(
                transaction_tag=self._transaction_tag,
                max_commit_delay_ms=self._max_commit_delay_ms,
                exclude_txn_from_change_streams=self._exclude_txn_from_change_streams,
            )
            self._opened_transaction = True

        queued = list(self._ops)
        self._ops.clear()
        steps = _partition_pipeline_ops(queued, batch_dml=self._driver.in_transaction)
        out: list[Any] = []
        try:
            for kind, first, second, third in steps:
                if kind == "batch_dml":
                    counts = await self._driver.execute_batch_dml(first)
                    out.extend(int(count) for count in counts)
                elif kind == "select":
                    out.append(await self._driver.select(first, second, schema_type=third))
                else:
                    out.append(await self._driver.execute(first, second))
        except BaseException:
            self._failed = True
            if self._opened_transaction:
                self._opened_transaction = False
                with CancelScope(shield=True):
                    await self._driver.rollback()
            raise
        return out
