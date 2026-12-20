"""Shared Vertebra DatabaseWrapper mixin for Django database backends."""

import contextlib
import logging
import threading
import types
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, cast

import msgspec

from vertebra._vertebra import AlloyDBDialer, CloudSQLDialer, LeaseBroker, LeaseGrant
from vertebra.db.dbapi import SyncDBAPIConnection
from vertebra.db.driver import BaseDatabaseConfig
from vertebra.db.driver._common import cached_pid
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.django.db.backends._cursor import (
    _FormatCursorWrapper as _FormatCursorWrapper,
)
from vertebra.extensions.django.db.backends._cursor import (
    _NamedFormatCursorWrapper as _NamedFormatCursorWrapper,
)
from vertebra.extensions.django.db.backends._cursor import (
    _QmarkFormatCursorWrapper as _QmarkFormatCursorWrapper,
)
from vertebra.extensions.django.db.backends._cursor import (
    bind_named_args as bind_named_args,
)
from vertebra.extensions.django.orm import rows_to_structs
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from django.db.utils import DatabaseErrorWrapper
    from django.utils.functional import cached_property

__all__ = (
    "BackendPoolerConfig",
    "DatabaseWrapperMixin",
    "bind_named_args",
    "translate_format_placeholders",
)

_logger = logging.getLogger(__name__)
_DEFAULT_PORTS: Final[dict[str, int]] = {
    "postgresql": 5432,
    "mysql": 3306,
    "oracle": 1521,
    "mssql": 1433,
    "sqlite": 0,
    "duckdb": 0,
}


class BackendPoolerConfig(msgspec.Struct, frozen=True, gc=False):
    """Connection pooler, Cloud Dialer, and SHM LeaseBroker settings for a Django database backend."""

    vendor: str
    pooler_mode: str = "session"
    pgbouncer: bool = False
    direct_dsn: str | None = None
    direct_host: str | None = None
    direct_port: int | None = None
    cloud_sql_instance: str | None = None
    alloydb_instance_uri: str | None = None
    wallet_zip: str | bytes | None = None
    enable_vector_handlers: bool = True
    max_connections: int = 32

    def needs_direct_for_ddl(self) -> bool:
        """Return True when DDL migrations require bypassing transaction/statement pooling."""
        return bool(
            self.pgbouncer
            or self.pooler_mode in ("transaction", "statement")
            or self.direct_dsn is not None
            or self.direct_host is not None
            or self.direct_port is not None
        )


class DatabaseWrapperMixin:
    """Mixin enhancing Django ``BaseDatabaseWrapper`` with SHM ``LeaseBroker``, Cloud Dialers, and PgBouncer."""

    vendor: str = "generic"
    display_name: str = "Generic (Vertebra)"
    driver_scheme: str = "generic"
    ping_sql: str = "SELECT 1"

    if TYPE_CHECKING:
        connection: SyncDBAPIConnection | None
        Database: Any
        settings_dict: dict[str, Any]
        pooler_config: BackendPoolerConfig

        @cached_property
        def wrap_database_errors(self) -> "DatabaseErrorWrapper": ...

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        normalized = dict(settings_dict)
        for key, default in (
            ("TIME_ZONE", None),
            ("AUTOCOMMIT", True),
            ("ATOMIC_REQUESTS", False),
            ("CONN_MAX_AGE", 0),
            ("CONN_HEALTH_CHECKS", False),
            ("OPTIONS", {}),
            ("HOST", ""),
            ("PORT", ""),
            ("USER", ""),
            ("PASSWORD", ""),
        ):
            normalized.setdefault(key, default)
        self._ddl_local = threading.local()
        self._ddl_lock = threading.RLock()
        self._lease_lock = threading.Lock()
        self._base_settings_dict: dict[str, Any] = normalized
        self.alias = alias
        options = dict(normalized.get("OPTIONS") or {})
        self._base_pooler_config = BackendPoolerConfig(
            vendor=self.vendor,
            pooler_mode=str(options.get("pooler_mode", "transaction" if options.get("pgbouncer") else "session")),
            pgbouncer=bool(options.get("pgbouncer", False)),
            direct_dsn=options.get("direct_dsn"),
            direct_host=options.get("direct_host"),
            direct_port=int(options["direct_port"]) if options.get("direct_port") is not None else None,
            cloud_sql_instance=options.get("cloud_sql_instance"),
            alloydb_instance_uri=options.get("alloydb_instance_uri"),
            wallet_zip=options.get("wallet_zip"),
            enable_vector_handlers=bool(options.get("enable_vector_handlers", True)),
            max_connections=int(options.get("max_connections", 32)),
        )
        self._share_pool: bool = bool(options.get("share_pool", True))
        self._broker = (
            DatabaseRegistry.default_broker(pool_size=self._base_pooler_config.max_connections)
            if self._share_pool
            else LeaseBroker(pool_size=self._base_pooler_config.max_connections)
        )
        self._active_lease: LeaseGrant | None = None
        self._cloud_dialer: CloudSQLDialer | AlloyDBDialer | None = None
        if self._base_pooler_config.cloud_sql_instance:
            self._cloud_dialer = CloudSQLDialer(self._base_pooler_config.cloud_sql_instance)
        elif self._base_pooler_config.alloydb_instance_uri:
            self._cloud_dialer = AlloyDBDialer(self._base_pooler_config.alloydb_instance_uri)
        self._native_driver: Any = None
        self._async_native_driver: Any = None

    if not TYPE_CHECKING:

        @property
        def settings_dict(self) -> dict[str, Any]:
            """Active Django settings dict, reflecting thread-local direct DDL overrides when active."""
            ddl_local = getattr(self, "_ddl_local", None)
            if ddl_local is not None and getattr(ddl_local, "active", False):
                return cast("dict[str, Any]", ddl_local.settings_dict)
            return self._base_settings_dict

        @settings_dict.setter
        def settings_dict(self, value: dict[str, Any]) -> None:
            self._base_settings_dict = value

        @property
        def pooler_config(self) -> BackendPoolerConfig:
            """Active pooler configuration, reflecting thread-local direct DDL overrides when active."""
            ddl_local = getattr(self, "_ddl_local", None)
            if ddl_local is not None and getattr(ddl_local, "active", False):
                return cast("BackendPoolerConfig", ddl_local.pooler_config)
            return self._base_pooler_config

        @pooler_config.setter
        def pooler_config(self, value: BackendPoolerConfig) -> None:
            self._base_pooler_config = value

    @property
    def share_pool(self) -> bool:
        """Whether this wrapper shares its native driver pool and ``LeaseBroker`` via ``DatabaseRegistry.default()``."""
        return self._share_pool

    @property
    def native_driver(self) -> Any:
        """Synchronous Vertebra native driver instance backing this wrapper."""
        if self._native_driver is None:
            cfg = self._build_native_config()
            registry = DatabaseRegistry.default() if self._share_pool else DatabaseRegistry(broker=self._broker)
            self._native_driver = registry.get_shared_sync_driver(cfg)
        return self._native_driver

    @property
    def async_native_driver(self) -> Any:
        """Asynchronous Vertebra native driver instance backing this wrapper."""
        if self._async_native_driver is None:
            cfg = self._build_native_config()
            registry = DatabaseRegistry.default() if self._share_pool else DatabaseRegistry(broker=self._broker)
            self._async_native_driver = registry.get_shared_driver(cfg)
        return self._async_native_driver

    @property
    def engine(self) -> str:
        """Canonical Django backend engine identifier."""
        return "sqlite3" if self.vendor == "sqlite" else self.vendor

    @property
    def wallet_zip(self) -> str | bytes | None:
        """Configured Oracle Autonomous Database wallet archive."""
        return self.pooler_config.wallet_zip

    @property
    def broker(self) -> LeaseBroker:
        """Rust SHM ``LeaseBroker`` governing this database backend."""
        return self._broker

    @property
    def cloud_dialer(self) -> CloudSQLDialer | AlloyDBDialer | None:
        """Configured ``CloudSQLDialer`` or ``AlloyDBDialer`` when enabled."""
        return self._cloud_dialer

    @property
    def disables_server_side_cursors(self) -> bool:
        """Whether transaction pooling is enabled so Django disables server-side cursors."""
        return self.pooler_config.pgbouncer or self.pooler_config.pooler_mode == "transaction"

    def build_cloud_sql_dialer(self) -> CloudSQLDialer | None:
        """Return the ``CloudSQLDialer`` when ``cloud_sql_instance`` is configured."""
        if isinstance(self._cloud_dialer, CloudSQLDialer):
            return self._cloud_dialer
        if self.pooler_config.cloud_sql_instance:
            return CloudSQLDialer(self.pooler_config.cloud_sql_instance)
        return None

    def build_alloydb_dialer(self) -> AlloyDBDialer | None:
        """Return the ``AlloyDBDialer`` when ``alloydb_instance_uri`` is configured."""
        if isinstance(self._cloud_dialer, AlloyDBDialer):
            return self._cloud_dialer
        if self.pooler_config.alloydb_instance_uri:
            return AlloyDBDialer(self.pooler_config.alloydb_instance_uri)
        return None

    def acquire_lease(self, timeout_ms: int = 5000) -> int:
        """Acquire a connection slot lease from ``LeaseBroker``, releasing any prior held lease first."""
        with self._lease_lock:
            self._release_lease_locked()
            grant = self._broker.acquire(worker_pid=cached_pid(), timeout_ms=timeout_ms)
            self._active_lease = grant
            return int(grant.slot_index) if grant is not None else -1

    def release_lease(self) -> None:
        """Release the currently held ``LeaseGrant`` if any."""
        with self._lease_lock:
            self._release_lease_locked()

    def get_connection_params(self) -> dict[str, Any]:
        """Build driver connection parameters including Cloud Dialer port and PgBouncer flags."""
        params: dict[str, Any] = {
            "database": self.settings_dict.get("NAME", ""),
            "user": self.settings_dict.get("USER", ""),
            "password": self.settings_dict.get("PASSWORD", ""),
            "host": self.settings_dict.get("HOST", "localhost"),
            "port": self.settings_dict.get("PORT") or self._default_port(),
        }
        if isinstance(self._cloud_dialer, CloudSQLDialer):
            params["cloud_sql_instance"] = self.pooler_config.cloud_sql_instance
            params["dialer_port"] = 3307
        elif isinstance(self._cloud_dialer, AlloyDBDialer):
            params["alloydb_instance_uri"] = self.pooler_config.alloydb_instance_uri
            params["dialer_port"] = 5433
        if self.disables_server_side_cursors:
            params["statement_cache_size"] = 0
        if self.pooler_config.wallet_zip:
            params["wallet_zip"] = self.pooler_config.wallet_zip
        return params

    def get_new_connection(self, conn_params: Mapping[str, Any]) -> SyncDBAPIConnection:
        """Open a native ``SyncDBAPIConnection`` with ``autocommit = True``."""
        conn = SyncDBAPIConnection(conn_params["config"])
        conn.autocommit = True
        return conn

    def derive_direct_settings(self) -> dict[str, Any]:
        """Return a copy of ``settings_dict`` routed to the direct non-pooled endpoint for migrations."""
        derived = dict(self._base_settings_dict)
        opts = dict(derived.get("OPTIONS") or {})
        opts["pgbouncer"] = False
        opts["pooler_mode"] = "session"
        derived["OPTIONS"] = opts
        if self._base_pooler_config.direct_host:
            derived["HOST"] = self._base_pooler_config.direct_host
        if self._base_pooler_config.direct_port is not None:
            derived["PORT"] = self._base_pooler_config.direct_port
        if self._base_pooler_config.direct_dsn:
            opts["dsn"] = self._base_pooler_config.direct_dsn
        return derived

    def schema_editor(self, *args: Any, **kwargs: Any) -> Any:
        """Delegate to Django's ``schema_editor``, isolating direct-DDL settings on the editor context.

        ``settings_dict`` and ``pooler_config`` overrides are thread-local and nested calls
        on an already-active direct-DDL thread reuse the open direct connection without
        re-wrapping. ``self.connection`` itself remains per-wrapper, matching Django's
        single-thread-per-``BaseDatabaseWrapper`` contract, so callers must not issue
        concurrent queries on the same wrapper instance while a direct schema editor is open.
        """
        super_schema_editor = getattr(super(), "schema_editor", None)
        if not callable(super_schema_editor):
            msg = f"{type(self).__name__} does not inherit a Django schema_editor() implementation"
            raise ImproperConfigurationError(msg)
        if getattr(self._ddl_local, "active", False) or not self.pooler_config.needs_direct_for_ddl():
            return super_schema_editor(*args, **kwargs)
        direct_settings = self.derive_direct_settings()
        direct_pooler = msgspec.structs.replace(
            self._base_pooler_config,
            pooler_mode="session",
            pgbouncer=False,
            direct_dsn=None,
            direct_host=None,
            direct_port=None,
        )
        with self._ddl_lock:
            prev_active = getattr(self._ddl_local, "active", False)
            prev_settings = getattr(self._ddl_local, "settings_dict", None)
            prev_pooler = getattr(self._ddl_local, "pooler_config", None)
            self._ddl_local.settings_dict = direct_settings
            self._ddl_local.pooler_config = direct_pooler
            self._ddl_local.active = True
            try:
                editor: Any = super_schema_editor(*args, **kwargs)
            finally:
                self._ddl_local.active = prev_active
                self._ddl_local.settings_dict = prev_settings
                self._ddl_local.pooler_config = prev_pooler
        editor.__class__ = _direct_schema_editor_class(type(editor))
        editor._vtb_wrapper = self
        return editor

    def select_to_arrow(
        self,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        rows: Sequence[dict[str, Any]] | None = None,
    ) -> Any:
        """Execute ``sql`` via native ``select_to_arrow()`` when available, else columnar cursor fetch."""
        pa = import_optional("pyarrow")
        if pa is None:
            msg = "pyarrow is required for select_to_arrow()"
            raise RuntimeError(msg)
        if rows is not None:
            return pa.Table.from_pylist(list(rows))
        active_conn = getattr(self, "connection", None)
        driver = getattr(active_conn, "driver", None) if active_conn is not None else self._native_driver
        native_arrow = getattr(driver, "select_to_arrow", None)
        if callable(native_arrow):
            arrow_result: Any = native_arrow(sql, params) if params is not None else native_arrow(sql)
            if isinstance(arrow_result, pa.Table):
                return arrow_result
            for attr in ("to_table", "to_arrow"):
                conv = getattr(arrow_result, attr, None)
                if callable(conv):
                    return conv()
            if hasattr(arrow_result, "__arrow_c_stream__") or hasattr(arrow_result, "__arrow_c_array__"):
                return pa.table(arrow_result)
        tuple_rows, columns = self._execute_select_cursor(sql, params)
        if not tuple_rows:
            return pa.table({col: [] for col in columns}) if columns else pa.Table.from_pylist([])
        return pa.table({col: [row[idx] for row in tuple_rows] for idx, col in enumerate(columns)})

    def select_to_schema[T](
        self,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        schema_type: type[T],
        rows: Sequence[dict[str, Any] | Sequence[Any]] | None = None,
    ) -> list[T]:
        """Execute ``sql`` via ``self.cursor()`` when ``rows`` is ``None`` and hydrate rows into ``list[schema_type]``."""
        if rows is not None:
            return rows_to_structs(list(rows), schema_type)
        tuple_rows, columns = self._execute_select_cursor(sql, params)
        return rows_to_structs(tuple_rows, schema_type, columns=columns or None)

    def is_usable(self) -> bool:
        """Verify connection liveness with a ping."""
        if self.connection is None or self.connection.closed:
            return False
        try:
            with self.connection.cursor() as cur:
                cur.execute(self.ping_sql)
        except Exception:
            _logger.debug("Django database usability ping failed", exc_info=True)
            return False
        else:
            return True

    def _open_cursor(self) -> Any:
        """Return a raw DB-API cursor from ``self.connection``, raising ``InterfaceError`` when closed."""
        if self.connection is None:
            msg = "Database connection is not open"
            raise self.Database.InterfaceError(msg)
        return self.connection.cursor()

    def _release_lease_locked(self) -> None:
        if self._active_lease is not None:
            self._broker.release(self._active_lease.slot_index, self._active_lease.generation)
            self._active_lease = None

    def _build_native_config(self) -> BaseDatabaseConfig:
        params = self.get_connection_params()
        cfg = params.get("config")
        if isinstance(cfg, BaseDatabaseConfig):
            return cfg
        msg = f"Database configuration not available for {self.vendor}"
        raise ImproperConfigurationError(msg)

    def _execute_select_cursor(
        self,
        sql: str,
        params: Sequence[Any] | None = None,
    ) -> tuple[list[tuple[Any, ...]], list[str]]:
        cursor_fn = getattr(self, "cursor", None)
        if not callable(cursor_fn):
            msg = f"{type(self).__name__} does not expose cursor() for SQL execution"
            raise ImproperConfigurationError(msg)
        cursor_cm: Any = cursor_fn()
        with cursor_cm as cur:
            if params is not None:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
            cols = [str(col[0]) for col in (cur.description or ())]
            fetched = [tuple(row) for row in cur.fetchall()]
        return fetched, cols

    def _default_port(self) -> int:
        return _DEFAULT_PORTS.get(self.vendor, 0)

    def _set_autocommit(self, autocommit: bool) -> None:
        if self.connection is None:
            return
        with self.wrap_database_errors:
            self.connection.autocommit = autocommit


def translate_format_placeholders(
    sql: str,
    *,
    placeholder: str,
    indexed: bool = False,
    index_start: int = 0,
    require_dash_ws: bool = False,
    allow_hash_comment: bool = False,
    string_quotes: tuple[str, ...] = ("'", '"'),
    identifier_quotes: tuple[str, ...] = (),
    bracket_identifiers: bool = False,
    triple_quotes: bool = False,
    backslash_escape: bool = False,
    backslash_escape_identifiers: bool = False,
) -> tuple[str, int]:
    """Translate unquoted ``%s`` placeholders and unescape ``%%``, skipping SQL comments, quotes, and brackets."""
    if "%" not in sql:
        return sql, 0
    out: list[str] = []
    length = len(sql)
    idx = 0
    arg_index = 0
    all_quotes = string_quotes + identifier_quotes
    while idx < length:
        ch = sql[idx]
        if (
            ch == "-"
            and idx + 1 < length
            and sql[idx + 1] == "-"
            and (not require_dash_ws or idx + 2 == length or sql[idx + 2] in (" ", "\t", "\r", "\n"))
        ):
            nl = sql.find("\n", idx + 2)
            end = length if nl == -1 else nl + 1
            out.append(sql[idx:end])
            idx = end
            continue
        if allow_hash_comment and ch == "#":
            nl = sql.find("\n", idx + 1)
            end = length if nl == -1 else nl + 1
            out.append(sql[idx:end])
            idx = end
            continue
        if ch == "/" and idx + 1 < length and sql[idx + 1] == "*":
            close_idx = sql.find("*/", idx + 2)
            end = length if close_idx == -1 else close_idx + 2
            out.append(sql[idx:end])
            idx = end
            continue
        if bracket_identifiers and ch == "[":
            out.append(ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                out.append(c)
                if c == "]":
                    if idx + 1 < length and sql[idx + 1] == "]":
                        out.append("]")
                        idx += 2
                        continue
                    idx += 1
                    break
                idx += 1
            continue
        if ch in all_quotes:
            quote_ch = ch
            is_string = quote_ch in string_quotes
            if triple_quotes and is_string and sql[idx : idx + 3] == quote_ch * 3:
                delim = quote_ch * 3
                out.append(delim)
                idx += 3
                while idx < length:
                    c = sql[idx]
                    if backslash_escape and c == "\\" and idx + 1 < length:
                        out.append(sql[idx : idx + 2])
                        idx += 2
                        continue
                    if sql[idx : idx + 3] == delim:
                        out.append(delim)
                        idx += 3
                        break
                    if c == "%" and idx + 1 < length and sql[idx + 1] == "%":
                        out.append("%")
                        idx += 2
                        continue
                    out.append(c)
                    idx += 1
                continue
            out.append(quote_ch)
            idx += 1
            allow_bs = backslash_escape if is_string else backslash_escape_identifiers
            allow_double_quote = is_string or not backslash_escape_identifiers
            while idx < length:
                c = sql[idx]
                if allow_bs and c == "\\" and idx + 1 < length:
                    out.append(sql[idx : idx + 2])
                    idx += 2
                    continue
                if c == quote_ch:
                    out.append(c)
                    if allow_double_quote and idx + 1 < length and sql[idx + 1] == quote_ch:
                        out.append(quote_ch)
                        idx += 2
                        continue
                    idx += 1
                    break
                if is_string and c == "%" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "%" and idx + 1 < length:
            nxt = sql[idx + 1]
            if nxt == "s":
                out.append(f"{placeholder}{arg_index + index_start}" if indexed else placeholder)
                arg_index += 1
                idx += 2
                continue
            if nxt == "%":
                out.append("%")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out), arg_index


_DIRECT_SCHEMA_EDITOR_LOCK: Final[threading.Lock] = threading.Lock()
_MAX_DIRECT_SCHEMA_EDITOR_CACHE: Final[int] = 128
_DIRECT_SCHEMA_EDITOR_CLASSES: dict[type[Any], type[Any]] = {}


def _direct_schema_editor_class(base_cls: type[Any]) -> type[Any]:
    """Return a subclass of ``base_cls`` activating thread-isolated direct DDL settings under lock."""
    global _DIRECT_SCHEMA_EDITOR_CLASSES
    cached = _DIRECT_SCHEMA_EDITOR_CLASSES.get(base_cls)
    if cached is not None:
        return cached
    with _DIRECT_SCHEMA_EDITOR_LOCK:
        current = _DIRECT_SCHEMA_EDITOR_CLASSES
        cached = current.get(base_cls)
        if cached is not None:
            return cached

        def _enter(self: Any) -> Any:
            wrapper = getattr(self, "_vtb_wrapper", None)
            if wrapper is None:
                return base_cls.__enter__(self)
            wrapper._ddl_lock.acquire()
            saved: tuple[bool, Any, Any, Any] | None = None
            try:
                prev_active = bool(getattr(wrapper._ddl_local, "active", False))
                prev_settings = getattr(wrapper._ddl_local, "settings_dict", None)
                prev_pooler = getattr(wrapper._ddl_local, "pooler_config", None)
                orig_conn = getattr(wrapper, "connection", None)
                saved = (prev_active, prev_settings, prev_pooler, orig_conn)
                self._vtb_saved_state = saved
                if not prev_active:
                    direct_settings = wrapper.derive_direct_settings()
                    direct_pooler = msgspec.structs.replace(
                        wrapper._base_pooler_config,
                        pooler_mode="session",
                        pgbouncer=False,
                        direct_dsn=None,
                        direct_host=None,
                        direct_port=None,
                    )
                    wrapper._ddl_local.settings_dict = direct_settings
                    wrapper._ddl_local.pooler_config = direct_pooler
                    wrapper._ddl_local.active = True
                    if hasattr(wrapper, "connection"):
                        wrapper.connection = None
                return base_cls.__enter__(self)
            except BaseException:
                self._vtb_saved_state = None
                if saved is not None:
                    _restore_direct_ddl(wrapper, saved)
                else:
                    wrapper._ddl_lock.release()
                raise

        def _exit(self: Any, exc_type: Any, exc_val: Any, exc_tb: Any) -> Any:
            wrapper = getattr(self, "_vtb_wrapper", None)
            saved = getattr(self, "_vtb_saved_state", None)
            try:
                return base_cls.__exit__(self, exc_type, exc_val, exc_tb)
            finally:
                if wrapper is not None and saved is not None:
                    self._vtb_saved_state = None
                    _restore_direct_ddl(wrapper, saved)

        direct_cls: type[Any] = types.new_class(
            f"Direct{base_cls.__name__}",
            (base_cls,),
            exec_body=lambda ns: ns.update({"__enter__": _enter, "__exit__": _exit}),
        )
        direct_cls.__qualname__ = f"Direct{base_cls.__qualname__}"
        updated = dict(current)
        while len(updated) >= _MAX_DIRECT_SCHEMA_EDITOR_CACHE:
            del updated[next(iter(updated))]
        updated[base_cls] = direct_cls
        _DIRECT_SCHEMA_EDITOR_CLASSES = updated
        return direct_cls


def _restore_direct_ddl(wrapper: Any, saved: tuple[bool, Any, Any, Any]) -> None:
    """Restore thread-local DDL overrides, close any temporary direct connection, and release ``_ddl_lock``."""
    prev_active, prev_settings, prev_pooler, orig_conn = saved
    try:
        if not prev_active:
            temp_conn = getattr(wrapper, "connection", None)
            if temp_conn is not None and temp_conn is not orig_conn:
                with contextlib.suppress(Exception):
                    temp_conn.close()
            if hasattr(wrapper, "connection"):
                wrapper.connection = orig_conn
        wrapper._ddl_local.active = prev_active
        wrapper._ddl_local.settings_dict = prev_settings
        wrapper._ddl_local.pooler_config = prev_pooler
    finally:
        wrapper._ddl_lock.release()
