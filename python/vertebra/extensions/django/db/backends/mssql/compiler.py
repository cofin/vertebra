"""Django SQL Server (T-SQL) SQL compiler subclasses."""

from functools import partial
from itertools import chain
from typing import TYPE_CHECKING, Any, Final, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from django.db.models.expressions import DatabaseDefault
    from django.db.models.sql.compiler import SQLAggregateCompiler as BaseSQLAggregateCompiler
    from django.db.models.sql.compiler import SQLCompiler as BaseSQLCompiler
    from django.db.models.sql.compiler import SQLDeleteCompiler as BaseSQLDeleteCompiler
    from django.db.models.sql.compiler import SQLUpdateCompiler as BaseSQLUpdateCompiler

    class BaseSQLInsertCompiler:
        """Type-checking stub matching Django 6.0 ``SQLInsertCompiler``."""

        query: Any
        connection: Any
        returning_fields: Any
        returning_params: Any

        def quote_name(self, name: str) -> str: ...
        def prepare_value(self, field: Any, value: Any) -> Any: ...
        def pre_save_val(self, field: Any, obj: Any) -> Any: ...
        def assemble_as_sql(self, fields: Any, value_rows: Any) -> tuple[list[list[str]], list[list[Any]]]: ...
        def as_sql(self) -> list[tuple[str, tuple[Any, ...]]]: ...
        def execute_sql(self, returning_fields: Any = None) -> list[Any]: ...
        def get_converters(self, expressions: Any) -> Any: ...
        def apply_converters(self, rows: Any, converters: Any) -> Any: ...
else:
    _compiler_mod = ensure_module("django.db.models.sql.compiler", package="django")
    BaseSQLCompiler = _compiler_mod.SQLCompiler
    BaseSQLInsertCompiler = _compiler_mod.SQLInsertCompiler
    BaseSQLUpdateCompiler = _compiler_mod.SQLUpdateCompiler
    BaseSQLDeleteCompiler = _compiler_mod.SQLDeleteCompiler
    BaseSQLAggregateCompiler = _compiler_mod.SQLAggregateCompiler
    DatabaseDefault = ensure_module("django.db.models.expressions", package="django").DatabaseDefault

__all__ = (
    "SQLAggregateCompiler",
    "SQLCompiler",
    "SQLDeleteCompiler",
    "SQLInsertCompiler",
    "SQLUpdateCompiler",
)

_IDENTITY_FIELD_TYPES: Final[frozenset[str]] = frozenset({"AutoField", "BigAutoField", "SmallAutoField"})


class SQLCompiler(BaseSQLCompiler):
    """T-SQL query compiler injecting ``ORDER BY (SELECT NULL)`` before ``OFFSET`` when unordered."""

    _has_order_by: bool = False
    _is_wrapped_subquery: bool = False

    def pre_sql_setup(self, with_col_aliases: bool = False) -> tuple[Any, Any, Any]:
        """Track whether the compiled query has an effective ``ORDER BY`` clause or wrapped subquery."""
        extra_select, order_by, group_by = super().pre_sql_setup(with_col_aliases=with_col_aliases)
        meta_ordering_dropped = bool(group_by) and bool(getattr(self, "_meta_ordering", None))
        self._has_order_by = bool(order_by) and not meta_ordering_dropped
        self._is_wrapped_subquery = bool(self.query.subquery and extra_select)
        return extra_select, order_by, group_by

    def as_sql(self, with_limits: bool = True, with_col_aliases: bool = False) -> tuple[str, tuple[Any, ...]]:
        """Compile SQL, injecting ``ORDER BY (SELECT NULL)`` before ``OFFSET`` on unordered slices."""
        if not (with_limits and self.query.is_sliced):
            return super().as_sql(with_limits=with_limits, with_col_aliases=with_col_aliases)
        low_mark = self.query.low_mark or 0
        high_mark = self.query.high_mark
        if high_mark is not None and high_mark <= low_mark:
            sql, params = super().as_sql(with_limits=False, with_col_aliases=with_col_aliases)
            return _inject_top_zero(sql), params
        limit_sql = self.connection.ops.limit_offset_sql(self.query.low_mark, high_mark)
        if not limit_sql:
            return super().as_sql(with_limits=with_limits, with_col_aliases=with_col_aliases)
        self._has_order_by = False
        self._is_wrapped_subquery = False
        sql, params = super().as_sql(with_limits=False, with_col_aliases=with_col_aliases)
        clause = limit_sql if self._has_order_by else f"ORDER BY (SELECT NULL) {limit_sql}"
        if self._is_wrapped_subquery and sql.endswith(") subquery"):
            inner = sql[: -len(") subquery")]
            return f"{inner} {clause}) subquery", params
        return f"{sql} {clause}", params


class SQLInsertCompiler(BaseSQLInsertCompiler):
    """T-SQL insert compiler placing ``OUTPUT INSERTED`` before ``VALUES`` and handling ``IDENTITY_INSERT``."""

    def as_sql(self) -> list[tuple[str, tuple[Any, ...]]]:
        """Compile T-SQL ``INSERT`` with ``OUTPUT INSERTED`` before ``VALUES`` and single-batch ``IDENTITY_INSERT``."""
        compiled = self._compile_insert_sql()
        if not self._needs_identity_insert():
            return compiled
        table = self.quote_name(self.query.get_meta().db_table)
        return [(_wrap_identity_insert(table, sql), params) for sql, params in compiled]

    def execute_sql(self, returning_fields: Any = None) -> list[Any]:
        """Execute compiled T-SQL insert statements and collect returned rows across all rows."""
        opts = self.query.get_meta()
        self.returning_fields = returning_fields
        statements = self.as_sql()
        if not self.returning_fields:
            with self.connection.cursor() as cursor:
                for sql, params in statements:
                    cursor.execute(sql, params)
            return []
        rows: list[Any] = []
        with self.connection.cursor() as cursor:
            if self.connection.features.can_return_columns_from_insert:
                for sql, params in statements:
                    cursor.execute(sql, params)
                    rows.extend(self.connection.ops.fetch_returned_rows(cursor, self.returning_params))
                cols = [field.get_col(opts.db_table) for field in self.returning_fields]
            elif len(self.query.objs) == 1 and self.returning_fields[0].get_internal_type() in _IDENTITY_FIELD_TYPES:
                for sql, params in statements:
                    cursor.execute(sql, params)
                returning_field = self.returning_fields[0]
                cols = [returning_field.get_col(opts.db_table)]
                rows = [(self.connection.ops.last_insert_id(cursor, opts.db_table, returning_field.column),)]
            else:
                for sql, params in statements:
                    cursor.execute(sql, params)
                return []
        converters = self.get_converters(cols)
        if converters:
            rows = self.apply_converters(rows, converters)
        return list(rows)

    def _compile_insert_sql(self) -> list[tuple[str, tuple[Any, ...]]]:
        """Compile raw T-SQL ``INSERT`` statements before optional ``IDENTITY_INSERT`` wrapping."""
        qn = self.quote_name
        opts = self.query.get_meta()
        on_conflict = getattr(self.query, "on_conflict", None)
        insert_statement = self.connection.ops.insert_statement(on_conflict=on_conflict)
        table_header = f"{insert_statement} {qn(opts.db_table)}"
        returning_fields = list(self.returning_fields or ())
        returning_enabled = bool(returning_fields and self.connection.features.can_return_columns_from_insert)

        if not self.query.fields:
            if returning_enabled:
                r_sql, self.returning_params = self.connection.ops.returning_columns(returning_fields)
                parts = [table_header, r_sql, "DEFAULT VALUES"] if r_sql else [table_header, "DEFAULT VALUES"]
                stmt = " ".join(parts)
                return [(stmt, tuple(self.returning_params)) for _ in self.query.objs]
            return [(f"{table_header} DEFAULT VALUES", ()) for _ in self.query.objs]

        if not returning_enabled:
            return list(super().as_sql())

        fields = list(self.query.fields)
        supports_default_keyword = self.connection.features.supports_default_keyword_in_bulk_insert
        value_cols: list[list[Any]] = []
        for field in list(fields):
            field_prepare = partial(self.prepare_value, field)
            field_pre_save = partial(self.pre_save_val, field)
            field_values: list[Any] = []
            for obj in self.query.objs:
                value = field_pre_save(obj)
                if not isinstance(value, DatabaseDefault):
                    value = field_prepare(value)
                field_values.append(value)

            if not field.has_db_default():
                value_cols.append(field_values)
                continue
            if len(fields) > 1 and all(isinstance(v, DatabaseDefault) for v in field_values):
                fields.remove(field)
                continue
            if supports_default_keyword:
                value_cols.append(field_values)
                continue
            prepared_db_default = field_prepare(field.db_default)
            value_cols.append([prepared_db_default if isinstance(v, DatabaseDefault) else v for v in field_values])

        value_rows = list(zip(*value_cols, strict=True))
        placeholder_rows, param_rows = self.assemble_as_sql(fields, value_rows)
        r_sql, self.returning_params = self.connection.ops.returning_columns(returning_fields)
        prefix_parts = [table_header, f"({', '.join(qn(cast('str', f.column)) for f in fields)})"]
        if r_sql:
            prefix_parts.append(r_sql)
        prefix = " ".join(prefix_parts)
        statements: list[tuple[str, tuple[Any, ...]]] = []
        for placeholders, row_params in zip(placeholder_rows, param_rows, strict=True):
            sql = f"{prefix} VALUES ({', '.join(placeholders)})"
            params = tuple(chain(self.returning_params, row_params)) if r_sql else tuple(row_params)
            statements.append((sql, params))
        return statements

    def _needs_identity_insert(self) -> bool:
        """Return True when the insert supplies explicit non-null values for an identity column."""
        for field in self.query.fields:
            if field.get_internal_type() in _IDENTITY_FIELD_TYPES:
                attname = getattr(field, "attname", getattr(field, "name", None))
                if attname and any(getattr(obj, attname, None) is not None for obj in self.query.objs):
                    return True
        return False


class SQLUpdateCompiler(BaseSQLUpdateCompiler):
    """T-SQL UPDATE compiler."""


class SQLDeleteCompiler(BaseSQLDeleteCompiler):
    """T-SQL DELETE compiler."""


class SQLAggregateCompiler(BaseSQLAggregateCompiler):
    """T-SQL aggregate query compiler."""


def _inject_top_zero(sql: str) -> str:
    """Inject T-SQL ``TOP (0)`` into a ``SELECT`` statement for empty slices."""
    if sql.startswith("SELECT DISTINCT "):
        return f"SELECT DISTINCT TOP (0) {sql[len('SELECT DISTINCT ') :]}"
    if sql.startswith("SELECT "):
        return f"SELECT TOP (0) {sql[len('SELECT ') :]}"
    return sql


def _wrap_identity_insert(table: str, sql: str) -> str:
    """Wrap an ``INSERT`` statement in a single T-SQL batch enabling ``IDENTITY_INSERT`` with ``TRY/CATCH``."""
    body = sql.rstrip().rstrip(";")
    return (
        f"SET IDENTITY_INSERT {table} ON; "
        f"BEGIN TRY {body}; SET IDENTITY_INSERT {table} OFF; END TRY "
        f"BEGIN CATCH SET IDENTITY_INSERT {table} OFF; THROW; END CATCH;"
    )
