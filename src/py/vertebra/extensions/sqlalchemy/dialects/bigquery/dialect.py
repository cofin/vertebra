"""Google BigQuery execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

from collections.abc import Callable, Mapping, MutableMapping
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.schema import Column, SchemaItem, Table
from sqlalchemy.sql import compiler
from sqlalchemy.sql.base import DialectKWArgs
from sqlalchemy.sql.elements import ClauseElement
from sqlalchemy.sql.type_api import TypeEngine

from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects.bigquery.compiler import (
    BigQueryCompiler,
    BigQueryDDLCompiler,
    BigQueryIdentifierPreparer,
    BigQueryTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.bigquery.reflection import BigQueryReflectionMixin
from vertebra.extensions.sqlalchemy.dialects.bigquery.types import BIGQUERY_COLSPECS, BIGQUERY_ISCHEMA_NAMES

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import ExecutionContext

__all__ = (
    "AsyncBigQueryDialect",
    "BigQueryDialectBase",
    "BigQueryExecutionContext",
    "SyncBigQueryDialect",
)

_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"57P01", "57P02", "57P03"})
_GCP_DISCONNECT_PHRASES: Final[tuple[str, ...]] = (
    "unavailable",
    "channel closed",
    "closed channel",
    "channel is closed",
    "transport is closing",
    "goaway",
    "reset by peer",
)


class BigQueryExecutionContext(DefaultExecutionContext):
    """Execution context for Vertebra BigQuery dialects."""

    def create_cursor(self) -> Any:
        """Create a DBAPI cursor and apply configured dialect arraysize when present."""
        cursor = super().create_cursor()
        arraysize = getattr(self.dialect, "arraysize", None)
        if arraysize:
            cursor.arraysize = arraysize
        return cursor

    def get_insert_default(self, column: Column[Any]) -> Any:
        """Evaluate SQLAlchemy column insert defaults cleanly without autoincrement assumptions."""
        super_default: Callable[[Column[Any]], Any] = super().get_insert_default
        return super_default(column)

    def pre_exec(self) -> None:
        """Run pre-execution setup cleanly for BigQuery DBAPI statements."""
        super_pre_exec: Callable[[], None] = super().pre_exec
        super_pre_exec()


class BigQueryDialectBase(BigQueryReflectionMixin):
    """Shared SQLAlchemy 2.1 dialect behavior for Google BigQuery (+vtb / +vtb_async)."""

    name = "bigquery"
    preparer: type[compiler.IdentifierPreparer] = BigQueryIdentifierPreparer
    statement_compiler: type[compiler.SQLCompiler] = BigQueryCompiler
    ddl_compiler: type[compiler.DDLCompiler] = BigQueryDDLCompiler
    type_compiler_cls: Any = BigQueryTypeCompiler
    execution_ctx_cls: type["ExecutionContext"] = BigQueryExecutionContext

    supports_alter = True
    supports_comments = True
    inline_comments = True
    supports_pk_autoincrement = False
    supports_default_values = False
    supports_empty_insert = False
    supports_multivalues_insert = True
    supports_sequences = False
    supports_identity_columns = False
    supports_native_boolean = True
    supports_native_decimal = True
    supports_native_jsonb = False
    supports_native_uuid = False
    postfetch_lastrowid = False
    insert_returning = False
    update_returning = False
    delete_returning = False
    implicit_returning = False
    supports_statement_cache = True
    requires_name_normalize = False
    supports_unicode_statements = True
    supports_unicode_binds = True
    supports_simple_order_by_label = True
    preexecute_autoincrement_sequences = False
    paramstyle = "named"
    default_paramstyle = "named"
    positional = False

    ischema_names: dict[str, Any] = dict(BIGQUERY_ISCHEMA_NAMES)
    colspecs: MutableMapping[type[TypeEngine[Any]], type[TypeEngine[Any]]] = dict(BIGQUERY_COLSPECS)

    construct_arguments: list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None = [
        (
            Table,
            {
                "time_partitioning": None,
                "range_partitioning": None,
                "clustering": None,
                "clustering_fields": None,
                "description": None,
                "friendly_name": None,
                "expiration_timestamp": None,
                "require_partition_filter": None,
                "default_rounding_mode": None,
                "partition_expiration_days": None,
            },
        ),
    ]

    _json_serializer: Any
    _json_deserializer: Any
    _disconnect_sqlstates = _DISCONNECT_SQLSTATES
    _extra_disconnect_phrases = _GCP_DISCONNECT_PHRASES
    _check_connection_closed = True
    _check_grpc_unavailable = True
    _guard_parent_dbapi = True
    _use_null_pool_when_unbrokered = True

    def __init__(
        self,
        json_serializer: Any = None,
        json_deserializer: Any = None,
        arraysize: int = 5000,
        location: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the BigQuery dialect while preserving optional JSON serializer hooks."""
        super().__init__(**kwargs)
        self.arraysize = arraysize
        self.location = location
        if json_serializer is not None:
            self._json_serializer = json_serializer
        if json_deserializer is not None:
            self._json_deserializer = json_deserializer

    def do_ping(self, dbapi_connection: Any) -> Literal[True]:
        """Verify BigQuery connection liveness with SELECT 1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
        finally:
            cursor.close()
        return True

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Roll back the active BigQuery DBAPI transaction cleanly."""
        rollback_fn = getattr(dbapi_connection, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()


class SyncBigQueryDialect(BigQueryDialectBase, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for Google BigQuery (+vtb / +vertebra)."""

    name = "bigquery"
    driver = "vtb"
    supports_statement_cache = True


class AsyncBigQueryDialect(BigQueryDialectBase, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Google BigQuery (+vtb_async / +vertebra_async)."""

    name = "bigquery"
    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


if BigQueryDialectBase.construct_arguments is not None:
    cast("Any", DialectKWArgs)._kw_registry.setdefault(
        "bigquery",
        dict(BigQueryDialectBase.construct_arguments),
    )
