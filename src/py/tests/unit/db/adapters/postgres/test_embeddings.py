"""Unit tests for PostgreSQL embedding pushdown and similarity search."""

from __future__ import annotations

from typing import Any

import pytest

from vertebra.db.adapters.postgres import PostgresEmbeddingPushdown, SyncPostgreSQLDriver
from vertebra.db.driver import DataError


class _NativeEmbeddingQueryCursor:
    """Pool cursor double that records one statement on its owning pool double."""

    description: tuple[tuple[Any, ...], ...] | None
    rowcount: int
    lastrowid: Any | None
    arraysize: int

    def __init__(self, port: _NativeEmbeddingQueryPort) -> None:
        self._port = port
        self.description = None
        self.rowcount = -1
        self.lastrowid = None
        self.arraysize = 1
        self._rows: list[tuple[Any, ...]] = []

    def execute(
        self,
        sql: str,
        params: Any = (),
        *,
        parameter_oids: Any = None,
        timeout: float | None = None,
    ) -> _NativeEmbeddingQueryCursor:
        """Record the statement on the owning pool double and buffer its rows."""
        _ = (parameter_oids, timeout)
        self._port.calls.append((sql, tuple(params) if params is not None else ()))
        self.description = tuple((name, 25, None, None, None, None, None) for name in self._port.columns)
        self._rows = list(self._port.rows)
        self.rowcount = len(self._rows)
        return self

    def executemany(self, sql: str, seq_of_params: Any) -> _NativeEmbeddingQueryCursor:
        """Record each parameter set and clear buffered result state."""
        for params in seq_of_params:
            self.execute(sql, params)
        self.description = None
        self._rows.clear()
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return and remove the first buffered row or ``None``."""
        if not self._rows:
            return None
        return self._rows.pop(0)

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return and remove up to ``size`` rows, or ``arraysize`` when ``size`` is ``None``."""
        count = self.arraysize if size is None else size
        if count <= 0:
            return []
        batch = self._rows[:count]
        del self._rows[:count]
        return batch

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and clear all remaining buffered rows."""
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        """Clear any remaining buffered rows."""
        self._rows.clear()


class _NativeEmbeddingQueryPort:
    """Native pool port handing out a recording pool cursor for embedding pushdown tests."""

    __slots__ = ("calls", "columns", "rows")

    def __init__(self, columns: tuple[str, ...], rows: list[tuple[Any, ...]]) -> None:
        self.columns = columns
        self.rows = tuple(tuple(r) for r in rows)
        self.calls: list[tuple[str, Any]] = []

    def acquire(self) -> _NativeEmbeddingQueryPort:
        """Return the pool port itself to satisfy injected pool validation."""
        return self

    def cursor(self, *, lazy_begin: bool = False) -> _NativeEmbeddingQueryCursor:
        """Return a recording pool cursor bound to this pool double."""
        _ = lazy_begin
        return _NativeEmbeddingQueryCursor(self)

    def fetch_dicts(
        self,
        sql: str,
        params: Any = None,
        *,
        parameter_oids: Any = None,
        timeout: Any = None,
    ) -> list[dict[str, Any]]:
        """Record the query and return configured rows as dictionaries."""
        _ = (parameter_oids, timeout)
        self.calls.append((sql, params))
        return [dict(zip(self.columns, row, strict=True)) for row in self.rows]

    def fetch_rows(
        self,
        sql: str,
        params: Any = None,
        *,
        parameter_oids: Any = None,
        timeout: Any = None,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Record the query and return configured rows and column names."""
        _ = (parameter_oids, timeout)
        self.calls.append((sql, params))
        return list(self.rows), self.columns

    def close(self) -> None:
        """Keep the externally owned connection port available for assertions."""
        return None


class _PgEmbeddingRowPort:
    """Observable row port for PostgreSQL embedding pushdown unit tests."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.calls: list[tuple[str, Any]] = []

    def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        self.calls.append((sql, parameters))
        return list(self.rows)


@pytest.mark.anyio
async def test_postgres_sync_embedding_pushdown_binds_with_native_dollar_pool() -> None:
    """Embedding pushdown binds the model and documents through native $1/$2 SQL."""
    port = _NativeEmbeddingQueryPort(("embedding",), [([3.0, 4.0],)])
    driver = SyncPostgreSQLDriver(pool=port)
    try:
        pushdown = PostgresEmbeddingPushdown(driver, dimensions=2, normalize=False)
        assert (await pushdown.embed_query("document")).to_list() == [3.0, 4.0]
        sql, parameters = port.calls[0]
        assert parameters == ("gemini-embedding-001", ["document"])
        assert "$1" in sql and "$2" in sql
    finally:
        driver.close()


@pytest.mark.anyio
async def test_postgres_sync_similarity_search_binds_with_native_dollar_pool() -> None:
    """Similarity search binds the query vector and limit through native $1/$2 SQL."""
    port = _NativeEmbeddingQueryPort(("id", "distance"), [(7, 0.25)])
    driver = SyncPostgreSQLDriver(pool=port)
    try:
        pushdown = PostgresEmbeddingPushdown(driver, dimensions=2, normalize=False)
        assert await pushdown.similarity_search([3.0, 4.0], table="docs", top_k=2) == [{"id": 7, "distance": 0.25}]
        sql, parameters = port.calls[0]
        assert parameters == ([3.0, 4.0], 2)
        assert "$1" in sql and "$2" in sql
    finally:
        driver.close()


@pytest.mark.anyio
async def test_postgres_pushdown_embed_batch() -> None:
    """PostgresEmbeddingPushdown exposes embed_batch delegating to embed_documents."""
    port = _PgEmbeddingRowPort([{"embedding": [3.0, 4.0]}, {"embedding": [0.0, 2.0]}])
    pushdown = PostgresEmbeddingPushdown(port, dimensions=2, normalize=False)
    batch = await pushdown.embed_batch(["alpha", "beta"])
    assert batch.to_list() == [[3.0, 4.0], [0.0, 2.0]]


@pytest.mark.anyio
@pytest.mark.parametrize("bad_top_k", [0, -4])
async def test_postgres_pushdown_rejects_non_positive_top_k(bad_top_k: int) -> None:
    """PostgresEmbeddingPushdown.similarity_search rejects non-positive top_k."""
    pushdown = PostgresEmbeddingPushdown(_PgEmbeddingRowPort([]), dimensions=2, normalize=False)
    with pytest.raises(ValueError, match="top_k must be positive"):
        await pushdown.similarity_search([1.0, 0.0], table="docs", top_k=bad_top_k)


@pytest.mark.anyio
@pytest.mark.parametrize("bad_vec", [[True, False], [1.0], [1.0, 2.0, 3.0]])
async def test_postgres_pushdown_rejects_invalid_vector_rows(bad_vec: list[Any]) -> None:
    """PostgresEmbeddingPushdown rejects boolean elements and dimension drift with DataError."""
    bad_pushdown = PostgresEmbeddingPushdown(
        _PgEmbeddingRowPort([{"embedding": bad_vec}]),
        dimensions=2,
        normalize=False,
    )
    with pytest.raises(DataError, match="PostgreSQL embedding row"):
        await bad_pushdown.embed_documents(["alpha"])
