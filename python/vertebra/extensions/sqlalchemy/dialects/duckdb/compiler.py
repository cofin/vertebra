"""DuckDB SQLAlchemy DDL compiler and identifier preparer."""

from typing import Any, Final

from sqlalchemy.dialects.postgresql.base import PGDDLCompiler, PGIdentifierPreparer
from sqlalchemy.sql import quoted_name

__all__ = (
    "DuckDBDDLCompiler",
    "DuckDBIdentifierPreparer",
)

_DUCKDB_RESERVED_WORDS: Final[set[str]] = set(PGIdentifierPreparer.reserved_words) | {
    "describe",
    "lambda",
    "pivot",
    "pivot_longer",
    "pivot_wider",
    "qualify",
    "show",
    "summarize",
    "try_cast",
    "unpivot",
}


class DuckDBDDLCompiler(PGDDLCompiler):
    """DDL compiler emitting standard DuckDB integer types instead of PostgreSQL SERIAL types."""

    def get_column_specification(self, column: Any, **kwargs: Any) -> str:
        """Render column DDL using INTEGER/BIGINT/SMALLINT instead of SERIAL/BIGSERIAL/SMALLSERIAL."""
        _ = kwargs
        colspec = self.preparer.format_column(column)
        colspec += " " + self.dialect.type_compiler_instance.process(
            column.type,
            type_expression=column,
            identifier_preparer=self.preparer,
        )
        default = self.get_column_default_string(column)
        if default is not None:
            colspec += " DEFAULT " + default
        if column.computed is not None:
            colspec += " " + self.process(column.computed)
        if not column.nullable:
            colspec += " NOT NULL"
        return colspec


class DuckDBIdentifierPreparer(PGIdentifierPreparer):
    """Identifier preparer supporting DuckDB reserved keywords and database.schema paths."""

    reserved_words = _DUCKDB_RESERVED_WORDS

    def format_schema(self, name: str) -> str:
        """Prepare a potentially database-qualified schema name."""
        return ".".join(self.quote(part) for part in self._separate(name))

    def quote_schema(self, schema: str) -> str:
        """Conditionally quote a potentially database-qualified schema name."""
        return ".".join(self.quote(part) for part in self._separate(schema))

    def _separate(self, schema: str) -> tuple[str, ...]:
        if isinstance(schema, quoted_name) and schema.quote:
            return (schema,)
        return tuple(schema.split("."))
