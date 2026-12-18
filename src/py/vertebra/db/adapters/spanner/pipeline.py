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

_DML_KEYWORDS = frozenset({"INSERT", "UPDATE", "DELETE"})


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


def _is_ident_char(ch: str) -> bool:
    return ch.isascii() and (ch.isalnum() or ch == "_")


def _is_ident_start(ch: str) -> bool:
    return ch.isascii() and (ch.isalpha() or ch == "_")


def _skip_hint_block(sql: str, start: int) -> int:
    n = len(sql)
    i = start + 2
    depth = 1
    quote: str | None = None
    while i < n and depth > 0:
        ch = sql[i]
        if quote is not None:
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == quote:
                quote = None
            i += 1
            continue
        if ch in {"'", '"'}:
            quote = ch
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        i += 1
    return i


def _skip_sql_trivia(sql: str, i: int) -> int:
    n = len(sql)
    while i < n:
        while i < n and sql[i] in " \t\r\n\f\v":
            i += 1
        if i + 1 < n and sql[i] == "-" and sql[i + 1] == "-":
            newline = sql.find("\n", i + 2)
            i = n if newline < 0 else newline + 1
            continue
        if i + 1 < n and sql[i] == "/" and sql[i + 1] == "*":
            end = sql.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if i + 1 < n and sql[i] == "@" and sql[i + 1] == "{":
            i = _skip_hint_block(sql, i)
            continue
        break
    return i


def _skip_quoted_literal(sql: str, start: int) -> int:
    n = len(sql)
    quote = sql[start]
    if quote in {"'", '"'} and start + 2 < n and sql[start + 1] == quote and sql[start + 2] == quote:
        triple = quote * 3
        i = start + 3
        while i < n:
            if sql[i] == "\\" and i + 1 < n:
                i += 2
                continue
            if sql.startswith(triple, i):
                return i + 3
            i += 1
        return n
    i = start + 1
    while i < n:
        ch = sql[i]
        if ch == "\\" and quote != "`" and i + 1 < n:
            i += 2
            continue
        if ch == quote:
            i += 1
            if i < n and sql[i] == quote:
                i += 1
                continue
            return i
        i += 1
    return n


def _skip_dollar_quoted(sql: str, start: int) -> int | None:
    n = len(sql)
    j = start + 1
    if j >= n:
        return None
    if sql[j] == "$":
        j += 1
    elif _is_ident_start(sql[j]):
        j += 1
        while j < n and _is_ident_char(sql[j]):
            j += 1
        if j >= n or sql[j] != "$":
            return None
        j += 1
    else:
        return None
    tag = sql[start:j]
    end = sql.find(tag, j)
    return n if end < 0 else end + len(tag)


def _skip_parenthesized(sql: str, start: int) -> int:
    n = len(sql)
    i = start + 1
    depth = 1
    while i < n and depth > 0:
        next_i = _skip_sql_trivia(sql, i)
        if next_i > i:
            i = next_i
            continue
        ch = sql[i]
        if ch in {"'", '"', "`"}:
            i = _skip_quoted_literal(sql, i)
        elif ch == "$":
            after = _skip_dollar_quoted(sql, i)
            i = after if after is not None else i + 1
        elif ch == "(":
            depth += 1
            i += 1
        elif ch == ")":
            depth -= 1
            i += 1
        else:
            i += 1
    return i


def _read_sql_word(sql: str, start: int) -> tuple[str, int]:
    n = len(sql)
    i = start
    while i < n and _is_ident_char(sql[i]):
        i += 1
    return sql[start:i], i


def _skip_cte_prefix(sql: str, i: int) -> int:
    n = len(sql)
    i = _skip_sql_trivia(sql, i)
    first_word, after_first = _read_sql_word(sql, i)
    if first_word.upper() == "RECURSIVE":
        i = _skip_sql_trivia(sql, after_first)
    while True:
        i = _skip_sql_trivia(sql, i)
        if i >= n:
            return i
        ch = sql[i]
        if ch in {"'", '"', "`"}:
            i = _skip_quoted_literal(sql, i)
        elif _is_ident_start(ch):
            _, i = _read_sql_word(sql, i)
        else:
            return i

        i = _skip_sql_trivia(sql, i)
        if i < n and sql[i] == "(":
            i = _skip_parenthesized(sql, i)
            i = _skip_sql_trivia(sql, i)

        as_word, after_as = _read_sql_word(sql, i)
        if as_word.upper() != "AS":
            return i
        i = _skip_sql_trivia(sql, after_as)

        mod_word, after_mod = _read_sql_word(sql, i)
        mod_upper = mod_word.upper()
        if mod_upper == "NOT":
            next_i = _skip_sql_trivia(sql, after_mod)
            mat_word, after_mat = _read_sql_word(sql, next_i)
            i = _skip_sql_trivia(sql, after_mat) if mat_word.upper() == "MATERIALIZED" else next_i
        elif mod_upper == "MATERIALIZED":
            i = _skip_sql_trivia(sql, after_mod)

        if i < n and sql[i] == "(":
            i = _skip_parenthesized(sql, i)
        else:
            return i

        i = _skip_sql_trivia(sql, i)
        if i < n and sql[i] == ",":
            i += 1
            continue
        return i


def _dml_has_returning_clause(sql: str) -> bool:
    n = len(sql)
    i = 0
    prev_was_then = False
    while i < n:
        next_i = _skip_sql_trivia(sql, i)
        if next_i > i:
            i = next_i
            continue
        ch = sql[i]
        if ch in {"'", '"', "`"}:
            i = _skip_quoted_literal(sql, i)
            prev_was_then = False
            continue
        if ch == "$":
            after = _skip_dollar_quoted(sql, i)
            if after is not None:
                i = after
                prev_was_then = False
                continue
        if _is_ident_start(ch):
            word, i = _read_sql_word(sql, i)
            upper = word.upper()
            if upper == "RETURNING" or (prev_was_then and upper == "RETURN"):
                return True
            prev_was_then = upper == "THEN"
            continue
        prev_was_then = False
        i += 1
    return False


def _is_batch_dml_eligible(sql: str) -> bool:
    """Return whether ``sql`` is a non-returning top-level DML statement eligible for ``execute_batch_dml``."""
    i = _skip_sql_trivia(sql, 0)
    keyword, next_i = _read_sql_word(sql, i)
    if keyword.upper() == "WITH":
        post_cte = _skip_cte_prefix(sql, next_i)
        keyword, _ = _read_sql_word(sql, post_cte)
    if keyword.upper() not in _DML_KEYWORDS:
        return False
    return not _dml_has_returning_clause(sql)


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
        if kind == "execute" and batch_dml and _is_batch_dml_eligible(sql):
            dml_run.append((sql, params))
        else:
            _flush_dml()
            steps.append((kind, sql, params, schema_type))
    _flush_dml()
    return steps
