"""DuckDB synchronous and asynchronous SQLSpec drivers and data dictionaries."""

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.data_dictionary.dialects.duckdb.dictionary import (
    DuckDBAsyncDataDictionary as _UpstreamDuckDBAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.duckdb.dictionary import (
    DuckDBSyncDataDictionary as _UpstreamDuckDBSyncDataDictionary,
)

from vertebra.extensions.sqlspec.adapters.duckdb.core import (
    build_duckdb_copy_sql,
    default_statement_config,
    description_has_arrow_divergent_types,
    duckdb_copy_filename_follows_query,
    map_duckdb_exception,
    order_duckdb_copy_parameters,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

if TYPE_CHECKING:
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

__all__ = (
    "DuckDBAsyncDataDictionary",
    "DuckDBAsyncDriver",
    "DuckDBSyncDataDictionary",
    "DuckDBSyncDriver",
)


class DuckDBSyncDataDictionary(_UpstreamDuckDBSyncDataDictionary):
    """Synchronous DuckDB data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "duckdb"

    def resolve_connection_schema(self, driver: "SyncDriverAdapterBase", schema: str | None) -> str | None:
        """Resolve an explicit schema or query DuckDB's `current_schema()`."""
        if schema is not None:
            return self.resolve_schema(schema)
        current_schema = driver.select_value_or_none("SELECT current_schema()")
        return str(current_schema) if current_schema else self.get_dialect_config().default_schema


class DuckDBAsyncDataDictionary(_UpstreamDuckDBAsyncDataDictionary):
    """Asynchronous DuckDB data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "duckdb"

    async def resolve_connection_schema(self, driver: "AsyncDriverAdapterBase", schema: str | None) -> str | None:
        """Resolve an explicit schema or query DuckDB's `current_schema()` asynchronously."""
        if schema is not None:
            return self.resolve_schema(schema)
        current_schema = await driver.select_value_or_none("SELECT current_schema()")
        return str(current_schema) if current_schema else self.get_dialect_config().default_schema


class _DuckDBDriverMixin:
    """Shared pure-Python DuckDB driver metadata, COPY SQL compiler, and exception hook."""

    __slots__ = ()

    dialect: Any = "duckdb"
    _cache_hit_supports_list_names: ClassVar[bool] = True
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK

    if TYPE_CHECKING:
        connection: Any

    def prepare_copy_to_query(
        self,
        statement: Any,
        *parameters: Any,
        destination: str,
        file_format: str = "parquet",
        filename_follows_query: bool | None = None,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> tuple[str, tuple[Any, ...]]:
        """Compile `statement` into DuckDB `COPY (<query>) TO ?` with DuckDB 2.0+ lexical bind ordering."""
        driver = cast("Any", self)
        cfg = statement_config or driver.statement_config
        prepared = driver.prepare_statement(statement, parameters, statement_config=cfg, kwargs=kwargs)
        compiled_sql, compiled_params = driver._compiled_sql(prepared, cfg)
        copy_sql = build_duckdb_copy_sql(compiled_sql, file_format)
        if copy_sql is None:
            msg = f"Cannot wrap DuckDB COPY statement for format={file_format!r}: {compiled_sql!r}"
            raise ValueError(msg)
        seq_params: Sequence[Any]
        if compiled_params is None:
            seq_params = ()
        elif isinstance(compiled_params, Mapping):
            seq_params = tuple(compiled_params.values())
        elif isinstance(compiled_params, Sequence) and not isinstance(compiled_params, (str, bytes)):
            seq_params = compiled_params
        else:
            seq_params = (compiled_params,)
        ordered = order_duckdb_copy_parameters(
            seq_params,
            destination,
            filename_follows_query=(
                duckdb_copy_filename_follows_query() if filename_follows_query is None else filename_follows_query
            ),
        )
        return copy_sql, ordered

    def should_bypass_arrow_materialization(self, description: Sequence[Any] | None) -> bool:
        """Return True when DuckDB's Arrow export diverges from native Python `fetchall()` fidelity."""
        return description_has_arrow_divergent_types(description)

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default DuckDB `StatementConfig` supporting `?` and `$1` placeholders."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_duckdb_exception(exc)

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the client-bound callables the native driver holds, or `None` to register no executor."""
        native = self.connection
        if getattr(native, "_dynamic_secrets", ()):
            return BaseSyncDriver._single_call_pair(native, "execute_with_description", "execute_dml")
        return BaseSyncDriver._single_call_pair(native, "_fetch_rows", "_run_dml")


class DuckDBSyncDriver(_DuckDBDriverMixin, BaseSyncDriver):
    """Synchronous DuckDB SQLSpec driver backed by Vertebra `SyncDuckDBDriver`."""

    __slots__ = ()

    _data_dictionary_cls = DuckDBSyncDataDictionary


class DuckDBAsyncDriver(_DuckDBDriverMixin, BaseAsyncDriver):
    """Asynchronous DuckDB SQLSpec driver backed by Vertebra `AsyncDuckDBDriver`."""

    __slots__ = ()

    _data_dictionary_cls = DuckDBAsyncDataDictionary
