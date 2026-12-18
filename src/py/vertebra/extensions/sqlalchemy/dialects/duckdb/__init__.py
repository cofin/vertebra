"""SQLAlchemy 2.1 synchronous and asynchronous dialects for DuckDB (+vtb / +vertebra)."""

from vertebra.extensions.sqlalchemy.dialects.duckdb.compiler import (
    DuckDBDDLCompiler,
    DuckDBIdentifierPreparer,
)
from vertebra.extensions.sqlalchemy.dialects.duckdb.dialect import (
    AsyncDuckDBDialect,
    DuckDBExecutionContext,
    SyncDuckDBDialect,
)
from vertebra.extensions.sqlalchemy.dialects.duckdb.reflection import DuckDBInspector

__all__ = (
    "AsyncDuckDBDialect",
    "DuckDBDDLCompiler",
    "DuckDBExecutionContext",
    "DuckDBIdentifierPreparer",
    "DuckDBInspector",
    "SyncDuckDBDialect",
)
