"""Fail-closed Apache DataFusion federated query engine over object stores, lakehouses, and relational drivers."""

import asyncio
import contextlib
import re
import threading
import weakref
from collections.abc import Mapping
from typing import Any, ClassVar, Literal, Self, cast
from urllib.parse import urlparse

from vertebra.db.adapters.datafusion.config import (
    REDACTED_URI_QUERY_KEYS,
    DataFusionConfig,
    TableFormat,
    TableRegistration,
)
from vertebra.db.adapters.datafusion.core import (
    ARROW_STREAM_MEDIA_TYPE,
    LAKE_FORMATS,
    RELATIONAL_FORMATS,
    DataFusionCore,
)
from vertebra.db.adapters.datafusion.providers import (
    AsyncDriverStreamBridge,
    LakeTableDataset,
    RelationalPredicateTranslator,
    RelationalTableDataset,
    introspect_relational_schema_async,
    introspect_relational_schema_sync,
    is_async_driver,
)
from vertebra.db.driver._common import redact_dsn
from vertebra.db.registry import DatabaseRegistry
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_optional

__all__ = (
    "ARROW_STREAM_MEDIA_TYPE",
    "DataFusionEngine",
)

_RELATIONAL_FORMAT_SCHEMES: dict[str, frozenset[str]] = {
    "duckdb": frozenset({"duckdb"}),
    "postgres": frozenset({"postgres", "postgresql"}),
    "oracle": frozenset({"oracle"}),
    "bigquery": frozenset({"bigquery", "bq"}),
    "snowflake": frozenset({"snowflake"}),
    "spanner": frozenset({"spanner", "spangres", "spanner+googlesql", "spanner+spangres"}),
}


class DataFusionEngine:
    """Federated query engine joining object stores, lakehouses, Arrow tables, and relational drivers."""

    __slots__ = (
        "_arrow_tables",
        "_bridges",
        "_config",
        "_ctx",
        "_lake_tables",
        "_materialize_locks",
        "_native_stores",
        "_owned_drivers",
        "_owned_lake_catalogs",
        "_pending_async_relational",
        "_relational_datasets",
        "_stores",
        "_tables",
    )

    ARROW_STREAM_MEDIA_TYPE: ClassVar[str] = ARROW_STREAM_MEDIA_TYPE

    def __init__(self, config: DataFusionConfig | None = None, *, ctx: Any = None) -> None:
        self._config = config or DataFusionConfig()
        self._tables: dict[str, TableRegistration] = {}
        self._arrow_tables: dict[str, Any] = {}
        self._stores: dict[str, SyncObjectStore] = {}
        self._native_stores: dict[str, tuple[str, str | None, Any]] = {}
        self._lake_tables: dict[str, LakeTableDataset] = {}
        self._relational_datasets: dict[str, RelationalTableDataset] = {}
        self._pending_async_relational: dict[str, tuple[Any, str, str, int, AsyncDriverStreamBridge]] = {}
        self._materialize_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )
        self._bridges: list[AsyncDriverStreamBridge] = []
        self._owned_drivers: list[Any] = []
        self._owned_lake_catalogs: list[Any] = []
        if ctx is not None:
            self._ctx: Any = ctx
        else:
            datafusion_mod = import_optional("datafusion")
            self._ctx = (
                DataFusionCore.build_session_context(self._config, datafusion_mod=datafusion_mod)
                if datafusion_mod is not None
                else None
            )

    @property
    def config(self) -> DataFusionConfig:
        """Return the active DataFusionConfig."""
        return self._config

    @property
    def tables(self) -> dict[str, TableRegistration]:
        """Return registered table descriptors keyed by SQL alias."""
        return dict(self._tables)

    @property
    def supports_cloud_run_ingress(self) -> bool:
        """Return True when the engine operates over single-port HTTP/2 Arrow IPC streaming."""
        return self._config.mode == "in_process"

    def __enter__(self) -> Self:
        """Enter the engine context manager."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close owned relational drivers and async loop bridges upon exiting."""
        self.close()

    def register_object_store(
        self,
        prefix_or_store: str | SyncObjectStore | Any,
        store: SyncObjectStore | Mapping[str, Any] | Any | None = None,
    ) -> None:
        """Bind a ``SyncObjectStore``, native ``datafusion.object_store``, or options dict to a URI prefix."""
        if isinstance(prefix_or_store, str):
            if store is None:
                msg = "An object store instance or options mapping is required when registering a prefix"
                raise ImproperConfigurationError(msg)
            if isinstance(store, Mapping):
                norm_prefix = DataFusionCore.normalize_store_prefix(prefix_or_store, allow_http=True)
                scheme, host, native_store = DataFusionCore.build_native_object_store(
                    prefix_or_store,
                    options=store,
                )
                self._bind_native_store(norm_prefix, scheme, host, native_store)
                return
            if DataFusionCore.is_native_object_store(store):
                norm_prefix = DataFusionCore.normalize_store_prefix(prefix_or_store, allow_http=True)
                scheme, host = self._extract_scheme_and_host(prefix_or_store)
                self._bind_native_store(norm_prefix, scheme, host, store)
                return
            norm_prefix = DataFusionCore.normalize_store_prefix(prefix_or_store)
            resolved_store = store
        else:
            if store is not None:
                msg = "Pass either (prefix, store) or a single object store instance to register_object_store"
                raise ImproperConfigurationError(msg)
            if DataFusionCore.is_native_object_store(prefix_or_store):
                raw_url = getattr(prefix_or_store, "url", None)
                if isinstance(raw_url, str) and raw_url.strip():
                    norm_prefix = DataFusionCore.normalize_store_prefix(raw_url, allow_http=True)
                    scheme, host = self._extract_scheme_and_host(raw_url)
                elif type(prefix_or_store).__name__ == "LocalFileSystem":
                    norm_prefix = "file://"
                    scheme = "file://"
                    host = None
                else:
                    msg = "Native object store requires a URI prefix when registering with DataFusionEngine"
                    raise ImproperConfigurationError(msg)
                self._bind_native_store(norm_prefix, scheme, host, prefix_or_store)
                return
            resolved_store = prefix_or_store
            raw_url = getattr(resolved_store, "url", None)
            if not isinstance(raw_url, str) or not raw_url.strip():
                msg = "ObjectStore instance must expose a non-empty string 'url' attribute"
                raise ImproperConfigurationError(msg)
            norm_prefix = DataFusionCore.normalize_store_prefix(raw_url)

        if not callable(getattr(resolved_store, "get", None)):
            msg = "ObjectStore instance must implement a callable 'get(key)' method"
            raise ImproperConfigurationError(msg)
        self._native_stores.pop(norm_prefix, None)
        self._stores[norm_prefix] = resolved_store

    def register_table(self, registration: TableRegistration) -> TableRegistration:
        """Register an ObjectStore dataset, file/listing source, lakehouse table, Arrow table, or relational table."""
        if registration.format == "arrow":
            if registration.name not in self._arrow_tables:
                msg = f"Table {registration.name!r} uses format='arrow' without registered Arrow data"
                raise ImproperConfigurationError(msg)
            if self._ctx is not None:
                DataFusionCore.register_arrow_source(
                    self._ctx, registration.name, self._arrow_tables[registration.name]
                )
            self._evict_alias(registration.name, keep="arrow")
            self._tables[registration.name] = registration
            return registration

        if registration.format in LAKE_FORMATS:
            return self.register_lake_table(
                registration.name,
                registration,
                snapshot_id=registration.snapshot_id,
            )

        if registration.format in RELATIONAL_FORMATS:
            self._validate_relational_registration_uri(registration)
            resolved_dialect = None if registration.format == "spanner" else registration.format
            return self.register_relational_table(
                registration.name,
                registration.uri,
                table=registration.source_table,
                dialect=resolved_dialect,
            )

        DataFusionCore.validate_table_registration(registration, native_stores=self._native_stores)
        if self._ctx is not None:
            DataFusionCore.register_listing_source(
                self._ctx,
                registration,
                native_stores=self._native_stores,
                stores=self._stores,
            )
        self._evict_alias(registration.name)
        self._tables[registration.name] = registration
        return registration

    def register_lake_table(
        self,
        name: str,
        table: Any,
        *,
        snapshot_id: int | None = None,
    ) -> TableRegistration:
        """Register an opened ``vertebra.db.lake`` table or ``TableRegistration`` for federated queries."""
        reg, dataset, owned_catalog = DataFusionCore.open_lake_dataset(
            name,
            table,
            snapshot_id=snapshot_id,
        )
        try:
            if self._ctx is not None:
                DataFusionCore.register_dataset(self._ctx, name, dataset)
        except BaseException:
            if owned_catalog is not None:
                self._close_driver(owned_catalog)
            raise
        if owned_catalog is not None:
            self._owned_lake_catalogs.append(owned_catalog)
        self._evict_alias(name, keep="lake")
        self._lake_tables[name] = dataset
        self._tables[name] = reg
        return reg

    def register_relational_table(
        self,
        name: str,
        driver_or_uri: Any,
        *,
        table: str | None = None,
        dialect: str | None = None,
        schema: Any = None,
        batch_size: int = 8192,
    ) -> TableRegistration:
        """Register a live relational database table backed by a pushdown ``RelationalTableDataset``."""
        if not name or not name.strip():
            msg = "Registered table alias must not be empty"
            raise ImproperConfigurationError(msg)

        owned_driver: Any = None
        if isinstance(driver_or_uri, str):
            if table is None or not table.strip():
                msg = f"Relational URI registration for {name!r} requires a non-empty source table name"
                raise ImproperConfigurationError(msg)
            target_table = table
            if dialect is not None:
                RelationalPredicateTranslator.quote_qualified_table(target_table, dialect)
            driver, resolved_dialect, uri = self._resolve_driver_from_uri(
                driver_or_uri,
                dialect=dialect,
                target_table=target_table,
            )
            owned_driver = driver
        else:
            driver = driver_or_uri
            inferred_dialect = (
                dialect or getattr(driver, "dialect", None) or getattr(getattr(driver, "config", None), "dialect", None)
            )
            if not isinstance(inferred_dialect, str) or not inferred_dialect.strip():
                msg = f"Could not infer SQL dialect for relational driver {type(driver)!r}; pass dialect=..."
                raise ImproperConfigurationError(msg)
            resolved_dialect = inferred_dialect.strip().lower()
            target_table = table if table is not None else name
            RelationalPredicateTranslator.quote_qualified_table(target_table, resolved_dialect)
            uri = f"{resolved_dialect}://{target_table}"

        bridge: AsyncDriverStreamBridge | None = None
        try:
            spec = RelationalPredicateTranslator.resolve_dialect_spec(resolved_dialect)
            driver_is_async = is_async_driver(driver)
            bridge = AsyncDriverStreamBridge(driver) if driver_is_async else None

            reg_format = cast(
                "TableFormat",
                "spanner" if spec.dialect == "spangres" else spec.dialect,
            )
            redacted_uri = redact_dsn(uri, redacted_query_keys=REDACTED_URI_QUERY_KEYS)
            reg = TableRegistration(
                name=name,
                uri=redacted_uri,
                format=reg_format,
                source_table=target_table,
            )

            if schema is None and bridge is not None and self._has_running_loop():
                self._evict_alias(name, keep="pending_async")
                self._pending_async_relational[name] = (driver, target_table, resolved_dialect, batch_size, bridge)
                self._tables[name] = reg
            else:
                resolved_schema = (
                    schema
                    if schema is not None
                    else introspect_relational_schema_sync(
                        driver,
                        table_name=target_table,
                        dialect=resolved_dialect,
                        async_bridge=bridge,
                    )
                )
                dataset = RelationalTableDataset(
                    driver,
                    table_name=target_table,
                    dialect=resolved_dialect,
                    schema=resolved_schema,
                    batch_size=batch_size,
                    async_bridge=bridge,
                )
                if self._ctx is not None:
                    DataFusionCore.register_dataset(self._ctx, name, dataset)
                self._evict_alias(name, keep="relational")
                self._relational_datasets[name] = dataset
                self._tables[name] = reg
        except BaseException:
            if bridge is not None:
                bridge.close()
            if owned_driver is not None:
                self._close_driver(owned_driver)
            raise

        if owned_driver is not None:
            self._owned_drivers.append(owned_driver)
        if bridge is not None:
            self._bridges.append(bridge)
        return reg

    def register_arrow_table(self, name: str, table: Any) -> TableRegistration:
        """Normalize and register an in-memory PyArrow table or ArrowCursor on the session context."""
        arrow_table = DataFusionCore.coerce_arrow_table(table)
        if self._ctx is not None:
            DataFusionCore.register_arrow_source(self._ctx, name, arrow_table)
        self._evict_alias(name, keep="arrow")
        self._arrow_tables[name] = arrow_table
        reg = TableRegistration(name=name, uri=f"arrow://{name}", format="arrow")
        self._tables[name] = reg
        return reg

    def register_store_source(
        self,
        name: str,
        store: SyncObjectStore,
        key: str,
        *,
        format: Literal["parquet", "csv", "ndjson"] = "parquet",
    ) -> TableRegistration:
        """Register a Parquet, CSV, or NDJSON dataset located in an ObjectStore."""
        reg, arrow_table = DataFusionCore.register_store_source(
            self._ctx,
            name,
            store,
            key,
            file_format=format,
        )
        if arrow_table is not None:
            self._evict_alias(name, keep="arrow")
            self._arrow_tables[name] = arrow_table
        else:
            self._evict_alias(name)
        self._tables[name] = reg
        return reg

    def register_parquet_from_store(
        self,
        name: str,
        store: SyncObjectStore,
        key: str,
    ) -> TableRegistration:
        """Register a Parquet dataset located in an ObjectStore."""
        return self.register_store_source(name, store, key, format="parquet")

    def explain_plan(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Return a federated execution plan descriptor for ``sql``."""
        if self._pending_async_relational:
            if self._has_running_loop():
                msg = (
                    "Cannot call synchronous DataFusionEngine.explain_plan() with pending async relational tables "
                    "on a running asyncio event-loop thread; await engine.aexplain_plan(...) instead."
                )
                raise ImproperConfigurationError(msg)
            self._materialize_pending_async_relational_sync()
        return self._explain_plan_sync(sql, param_values=param_values)

    async def aexplain_plan(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Materialize pending async tables and return a federated execution plan descriptor for ``sql``."""
        await self._materialize_pending_async_relational()
        return self._explain_plan_sync(sql, param_values=param_values)

    def execute_arrow(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> Any:
        """Execute ``sql`` on the DataFusion SessionContext and return a PyArrow Table."""
        if self._has_async_relational_providers() and self._has_running_loop():
            msg = (
                "Cannot execute synchronous DataFusionEngine.execute_arrow() with an AsyncDatabaseDriver "
                "on a running asyncio event-loop thread; await engine.aexecute_arrow(...) instead."
            )
            raise ImproperConfigurationError(msg)
        if self._pending_async_relational:
            self._materialize_pending_async_relational_sync()
        return self._execute_arrow_worker(sql, param_values=param_values)

    async def aexecute_arrow(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> Any:
        """Execute ``sql`` off the event loop with safe per-invocation async relational driver bridging."""
        await self._materialize_pending_async_relational()
        loop = asyncio.get_running_loop()
        tid = threading.get_ident()
        scope = AsyncDriverStreamBridge.create_execution_scope(loop, tid)

        def _scoped_worker() -> Any:
            with AsyncDriverStreamBridge.use_execution_scope(scope):
                return self._execute_arrow_worker(sql, param_values=param_values)

        try:
            return await asyncio.to_thread(_scoped_worker)
        except asyncio.CancelledError:
            scope.cancel()
            raise

    def execute_dicts(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Execute ``sql`` on the DataFusion SessionContext and return rows as dictionaries."""
        arrow_table = self.execute_arrow(sql, param_values=param_values)
        return list(arrow_table.to_pylist())

    def stream_arrow_ipc(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> bytes:
        """Execute ``sql`` and serialize the resulting PyArrow table as Arrow IPC stream bytes."""
        arrow_table = DataFusionCore.coerce_arrow_table(self.execute_arrow(sql, param_values=param_values))
        return self._encode_arrow_ipc(arrow_table)

    async def astream_arrow_ipc(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> bytes:
        """Execute ``sql`` asynchronously and serialize the resulting PyArrow table as Arrow IPC stream bytes."""
        arrow_table = DataFusionCore.coerce_arrow_table(await self.aexecute_arrow(sql, param_values=param_values))
        return self._encode_arrow_ipc(arrow_table)

    def execute_sql(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Execute ``sql`` and return results as a list of dictionaries."""
        return self.execute_dicts(sql, param_values=param_values)

    def close(self) -> None:
        """Release any owned relational drivers, lake catalogs, and background async event-loop bridges."""
        bridges = list(self._bridges)
        self._bridges.clear()
        for bridge in bridges:
            bridge.close()

        owned = list(self._owned_drivers)
        self._owned_drivers.clear()
        for driver in owned:
            self._close_driver(driver)

        owned_catalogs = list(self._owned_lake_catalogs)
        self._owned_lake_catalogs.clear()
        for catalog in owned_catalogs:
            self._close_driver(catalog)

        self._pending_async_relational.clear()

    def _evict_alias(self, name: str, *, keep: str | None = None) -> None:
        if keep != "arrow":
            self._arrow_tables.pop(name, None)
        if keep != "lake":
            self._lake_tables.pop(name, None)
        if keep != "relational":
            self._relational_datasets.pop(name, None)
        if keep != "pending_async":
            self._pending_async_relational.pop(name, None)

    def _explain_plan_sync(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self._ctx is not None:
            return DataFusionCore.format_explain_plan(
                self._ctx,
                sql,
                mode=self._config.mode,
                media_type=ARROW_STREAM_MEDIA_TYPE,
                registered_tables=self._tables,
                param_values=param_values,
            )
        referenced = [name for name in self._tables if re.search(rf"\b{re.escape(name)}\b", sql)]
        return {
            "mode": self._config.mode,
            "media_type": ARROW_STREAM_MEDIA_TYPE,
            "logical_plan": "",
            "physical_plan": "",
            "plan": "",
            "referenced_tables": referenced,
            "sql": sql,
        }

    def _execute_arrow_worker(
        self,
        sql: str,
        *,
        param_values: Mapping[str, Any] | None = None,
    ) -> Any:
        ctx = self._ensure_context()
        df = ctx.sql(sql, param_values=dict(param_values)) if param_values else ctx.sql(sql)
        return df.to_arrow_table()

    def _materialize_pending_async_relational_sync(self) -> None:
        if not self._pending_async_relational:
            return
        pending = list(self._pending_async_relational.items())
        for name, (driver, target_table, resolved_dialect, batch_size, bridge) in pending:
            schema = introspect_relational_schema_sync(
                driver,
                table_name=target_table,
                dialect=resolved_dialect,
                async_bridge=bridge,
            )
            dataset = RelationalTableDataset(
                driver,
                table_name=target_table,
                dialect=resolved_dialect,
                schema=schema,
                batch_size=batch_size,
                async_bridge=bridge,
            )
            self._relational_datasets[name] = dataset
            self._pending_async_relational.pop(name, None)
            if self._ctx is not None:
                DataFusionCore.register_dataset(self._ctx, name, dataset)

    async def _materialize_pending_async_relational(self) -> None:
        if not self._pending_async_relational:
            return
        loop = asyncio.get_running_loop()
        lock = self._materialize_locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._materialize_locks[loop] = lock
        async with lock:
            if not self._pending_async_relational:
                return
            pending = list(self._pending_async_relational.items())
            for name, (driver, target_table, resolved_dialect, batch_size, bridge) in pending:
                schema = await introspect_relational_schema_async(
                    driver,
                    table_name=target_table,
                    dialect=resolved_dialect,
                )
                dataset = RelationalTableDataset(
                    driver,
                    table_name=target_table,
                    dialect=resolved_dialect,
                    schema=schema,
                    batch_size=batch_size,
                    async_bridge=bridge,
                )
                self._relational_datasets[name] = dataset
                self._pending_async_relational.pop(name, None)
                if self._ctx is not None:
                    DataFusionCore.register_dataset(self._ctx, name, dataset)

    def _bind_native_store(self, norm_prefix: str, scheme: str, host: str | None, native_store: Any) -> None:
        self._stores.pop(norm_prefix, None)
        self._native_stores[norm_prefix] = (scheme, host, native_store)
        if self._ctx is not None:
            register_fn = getattr(self._ctx, "register_object_store", None)
            if callable(register_fn):
                register_fn(scheme, native_store, host)

    @staticmethod
    def _extract_scheme_and_host(prefix: str) -> tuple[str, str | None]:
        parsed = urlparse(prefix.strip())
        scheme = parsed.scheme.lower()
        if scheme == "r2":
            return ("s3://", parsed.netloc or None)
        if scheme in {"file", "local"}:
            return ("file://", None)
        if scheme in {"http", "https"}:
            return (f"{scheme}://", parsed.netloc.lower() or None)
        return (f"{scheme}://", parsed.netloc or None)

    @staticmethod
    def _validate_relational_registration_uri(registration: TableRegistration) -> None:
        cleaned = registration.uri.strip()
        if not cleaned or "://" not in cleaned:
            msg = f"Relational table {registration.name!r} requires a valid database URI, got {registration.uri!r}"
            raise ImproperConfigurationError(msg)
        parsed = urlparse(cleaned)
        scheme = parsed.scheme.lower()
        base_scheme = scheme.split("+", 1)[0]
        allowed = _RELATIONAL_FORMAT_SCHEMES.get(registration.format, frozenset())
        if scheme not in allowed and base_scheme not in allowed:
            msg = (
                f"URI scheme {scheme!r} does not match relational format {registration.format!r} "
                f"for table {registration.name!r}"
            )
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _resolve_driver_from_uri(
        uri: str,
        *,
        dialect: str | None = None,
        target_table: str | None = None,
    ) -> tuple[Any, str, str]:
        try:
            config = DatabaseRegistry.parse_url(uri)
        except ValueError as exc:
            msg = f"Unsupported or invalid relational database URI {uri!r}: {exc}"
            raise ImproperConfigurationError(msg) from exc
        resolved_dialect = (dialect or getattr(config, "dialect", "")).strip().lower()
        RelationalPredicateTranslator.resolve_dialect_spec(resolved_dialect)
        if target_table is not None:
            RelationalPredicateTranslator.quote_qualified_table(target_table, resolved_dialect)
        build_sync = getattr(config, "build_sync_driver", None)
        if not callable(build_sync):
            msg = f"Database URI {uri!r} does not provide a synchronous relational driver"
            raise ImproperConfigurationError(msg)
        driver = build_sync(DatabaseRegistry.default())
        connect_fn = getattr(driver, "connect", None)
        if callable(connect_fn):
            try:
                connect_fn()
            except BaseException:
                DataFusionEngine._close_driver(driver)
                raise
        return driver, resolved_dialect, uri

    @staticmethod
    def _close_driver(driver: Any) -> None:
        close_fn = getattr(driver, "close", None)
        if callable(close_fn):
            with contextlib.suppress(RuntimeError, OSError, ValueError):
                close_fn()

    @staticmethod
    def _encode_arrow_ipc(arrow_table: Any) -> bytes:
        pa = ensure_module("pyarrow", package="pyarrow")
        ipc = ensure_module("pyarrow.ipc", package="pyarrow")
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, arrow_table.schema) as writer:
            writer.write_table(arrow_table)
        return bytes(sink.getvalue().to_pybytes())

    @staticmethod
    def _has_running_loop() -> bool:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return False
        return True

    def _has_async_relational_providers(self) -> bool:
        if self._pending_async_relational:
            return True
        return any(dataset.is_async_driver for dataset in self._relational_datasets.values())

    def _ensure_context(self) -> Any:
        """Resolve or lazily initialize the underlying DataFusion SessionContext."""
        if self._ctx is None:
            datafusion_mod = ensure_module("datafusion", package="datafusion")
            ctx = DataFusionCore.build_session_context(self._config, datafusion_mod=datafusion_mod)
            register_obj_store = getattr(ctx, "register_object_store", None)
            if callable(register_obj_store):
                for scheme, host, native_store in self._native_stores.values():
                    register_obj_store(scheme, native_store, host)
            for tbl_name, tbl_obj in self._arrow_tables.items():
                DataFusionCore.register_arrow_source(ctx, tbl_name, tbl_obj)
            for tbl_name, lake_ds in self._lake_tables.items():
                DataFusionCore.register_dataset(ctx, tbl_name, lake_ds)
            for tbl_name, rel_ds in self._relational_datasets.items():
                DataFusionCore.register_dataset(ctx, tbl_name, rel_ds)
            for tbl_name, reg in self._tables.items():
                if (
                    tbl_name not in self._arrow_tables
                    and tbl_name not in self._lake_tables
                    and tbl_name not in self._relational_datasets
                    and tbl_name not in self._pending_async_relational
                ):
                    DataFusionCore.register_listing_source(
                        ctx,
                        reg,
                        native_stores=self._native_stores,
                        stores=self._stores,
                    )
            self._ctx = ctx
        return self._ctx
