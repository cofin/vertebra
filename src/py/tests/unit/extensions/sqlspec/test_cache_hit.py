"""Unit tests for Vertebra SQLSpec cached statement executor dispatch."""

import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from threading import Barrier
from typing import Any, Literal, cast

import msgspec
import pytest
from sqlspec import SQLResult
from sqlspec.core import DriverParameterProfile, ParameterStyle, ParameterStyleConfig, StatementConfig
from sqlspec.core.cache import get_cache_config
from sqlspec.driver import (
    AsyncCachedStatementExecutor,
    SyncCachedStatementExecutor,
)
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import (
    ImproperConfigurationError,
    OperationalError,
    OperationCancelledError,
    SQLParsingError,
    UniqueViolationError,
)
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime

from tests._support import settle
from tests._support.sql import (
    EMBEDDED_NATIVE_DRIVERS,
    CountingDriver,
    RecordingAsyncCursor,
    RecordingAsyncNativeDriver,
    RecordingSyncCursor,
    RecordingSyncNativeDriver,
    SampleAsyncAdapter,
    SampleSyncAdapter,
)
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import (
    InterfaceError,
    ProgrammingError,
    QueryCancelledError,
)
from vertebra._vertebra import OperationalError as NativeOperationalError
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.driver import DelegatedAsyncDatabaseDriver
from vertebra.extensions.sqlspec.adapters.bigquery.driver import BigQueryAsyncDriver, BigQuerySyncDriver
from vertebra.extensions.sqlspec.adapters.duckdb.core import driver_profile as duckdb_profile
from vertebra.extensions.sqlspec.adapters.duckdb.driver import DuckDBAsyncDriver, DuckDBSyncDriver
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
from vertebra.extensions.sqlspec.adapters.mysql.core import driver_profile as mysql_profile
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres.driver import PostgresAsyncDriver, PostgresSyncDriver
from vertebra.extensions.sqlspec.adapters.spanner.config import SpannerAsyncConfig, SpannerSyncConfig
from vertebra.extensions.sqlspec.adapters.spanner.driver import SpannerAsyncDriver, SpannerSyncDriver
from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
from vertebra.extensions.sqlspec.adapters.sqlite.driver import SQLiteAsyncDriver, SQLiteSyncDriver
from vertebra.extensions.sqlspec.driver import (
    BaseAsyncDriver,
    BaseSyncDriver,
    build_cached_statement_config,
    native_statement_config,
)
from vertebra.extensions.sqlspec.driver.projection import _prepare_raw_select_hit
from vertebra.utils.serializers import decode_json, encode_json


def test_statement_templates_isolate_driver_and_cache_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """The compiled cache switch selects the template without exposing mutable state to drivers."""
    calls = 0

    def factory() -> DriverParameterProfile:
        nonlocal calls
        calls += 1
        return mysql_profile()

    setting = get_cache_config()
    for enabled in (True, False, True):
        monkeypatch.setattr(setting, "compiled_cache_enabled", enabled)
        for build in (
            partial(build_cached_statement_config, "mysql", factory),
            partial(build_cached_statement_config, "duckdb", duckdb_profile),
            partial(native_statement_config, "sqlite", ParameterStyle.QMARK),
        ):
            first = build()
            assert first.enable_caching is enabled
            first.enable_caching = not enabled
            first.parameter_config.type_coercion_map[bytes] = repr
            second = build()
            assert first is not second
            assert first.parameter_config is not second.parameter_config
            assert first.parameter_validator is not second.parameter_validator
            assert first.parameter_converter is not second.parameter_converter
            assert second.enable_caching is enabled
            assert second.parameter_config.json_serializer is encode_json
            assert second.parameter_config.json_deserializer is decode_json
            assert bytes not in second.parameter_config.type_coercion_map
    assert calls == 2


def test_cached_profile_construction_across_threads() -> None:
    """A concurrent first use resolves a profile once and gives each driver independent coercions."""
    start = Barrier(8)
    profiles: list[DriverParameterProfile] = []

    def factory() -> DriverParameterProfile:
        profile = mysql_profile()
        profiles.append(profile)
        return profile

    def build(_: int) -> StatementConfig:
        start.wait(timeout=5)
        return build_cached_statement_config("mysql", factory)

    with ThreadPoolExecutor(max_workers=8) as pool:
        configs = list(pool.map(build, range(8)))
    assert len(profiles) == 1
    assert len({id(config.parameter_config.type_coercion_map) for config in configs}) == 8
    assert all(config.parameter_config.type_coercion_map[dict] is encode_json for config in configs)


def test_statement_config_customizations_do_not_pollute_defaults() -> None:
    """Custom codecs, transformations, and unhashable callables apply only to their own query."""

    @dataclass(slots=True)
    class Factory:
        calls: list[DriverParameterProfile]

        def __call__(self) -> DriverParameterProfile:
            profile = mysql_profile()
            self.calls.append(profile)
            return profile

    @dataclass(slots=True)
    class Coercion:
        def __call__(self, value: Any) -> str:
            return str(value)

    def transform(sql: str, params: Any) -> tuple[str, Any]:
        return sql.upper(), params

    factory = Factory([])
    with pytest.raises(TypeError):
        hash(factory)
    for _ in range(2):
        assert build_cached_statement_config("mysql", factory).dialect == "mysql"
    assert len(factory.calls) == 2
    custom = build_cached_statement_config(
        "duckdb",
        duckdb_profile,
        json_serializer=repr,
        json_deserializer=str,
        custom_type_coercions={bytes: str},
        output_transformer=transform,
        enable_validation=False,
    )
    assert not custom.enable_validation
    assert custom.parameter_config.json_serializer is repr
    assert custom.parameter_config.json_deserializer is str
    assert custom.parameter_config.type_coercion_map[bytes] is str
    assert custom.parameter_config.output_transformer is transform
    default = build_cached_statement_config("duckdb", duckdb_profile)
    assert default.enable_validation
    assert default.parameter_config.output_transformer is None
    assert default.parameter_config.json_serializer is encode_json
    assert bytes not in default.parameter_config.type_coercion_map
    coercion = Coercion()
    with pytest.raises(TypeError):
        hash(coercion)
    for handler in (coercion, str, repr):
        native = native_statement_config("sqlite", ParameterStyle.QMARK, type_coercion_map={bytes: handler})
        assert native.parameter_config.type_coercion_map[bytes] is handler
    assert not native_statement_config("sqlite", ParameterStyle.QMARK, enable_caching=False).enable_caching
    explicit = ParameterStyleConfig(default_parameter_style=ParameterStyle.NAMED_AT)
    assert (
        native_statement_config("sqlite", ParameterStyle.QMARK, parameter_config=explicit).parameter_config is explicit
    )


class _SingleCallSyncCursor(RecordingSyncCursor):
    """Sync cursor double propagating configured errors, rowcount, and lastrowid."""

    _driver: "_SingleCallSyncNative"

    def __init__(self, driver: "_SingleCallSyncNative") -> None:
        super().__init__(driver)

    def execute(self, sql: str, parameters: Any = None) -> "_SingleCallSyncCursor":
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        super().execute(sql, parameters)
        self.lastrowid = self._driver.lastrowid
        if self.description is None:
            self.rowcount = self._driver.rowcount
        return self


class _SingleCallSyncClient:
    """Sync client double recording single-call fetch_rows and execute_dml invocations."""

    def __init__(self, driver: "_SingleCallSyncNative") -> None:
        self._driver = driver

    def fetch_rows(
        self, sql: str, params: Any = (), *, list_names: bool = False
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        self._driver.calls.append(("fetch_rows", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        cols = self._driver._columns or (list(self._driver._rows[0].keys()) if self._driver._rows else [])
        tuple_rows = [tuple(r.get(c) for c in cols) for r in self._driver._rows]
        return tuple_rows, list(cols) if list_names else tuple(cols)

    def execute_dml(self, sql: str, params: Any = ()) -> tuple[int, int | None]:
        self._driver.calls.append(("client_execute_dml", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        return self._driver.rowcount, self._driver.lastrowid


class _SingleCallSyncNative(RecordingSyncNativeDriver):
    """Sync native driver double supporting single-call methods and optional bound client methods."""

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        *,
        rowcount: int = 1,
        lastrowid: int | None = 7,
        with_client: bool = False,
        fail_with: BaseException | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self.fail_with = fail_with
        if with_client:
            self._client = _SingleCallSyncClient(self)
            self._fetch_rows = self._client.fetch_rows
            self._run_dml = self._client.execute_dml

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        if self.fail_with is not None:
            raise self.fail_with
        return super().execute_with_description(sql, parameters, **kwargs)

    def execute_dml(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        _ = kwargs
        self.calls.append(("execute_dml", sql, parameters))
        if self.fail_with is not None:
            raise self.fail_with
        return self.rowcount, self.lastrowid

    def cursor(self, *, lazy_begin: bool = False) -> _SingleCallSyncCursor:
        _ = lazy_begin
        self.calls.append(("cursor", "", None))
        return _SingleCallSyncCursor(self)


class _SingleCallAsyncCursor(RecordingAsyncCursor):
    """Async cursor double propagating configured errors, rowcount, and lastrowid."""

    _driver: "_SingleCallAsyncNative"

    def __init__(self, driver: "_SingleCallAsyncNative") -> None:
        super().__init__(driver)

    async def execute(self, sql: str, parameters: Any = None) -> "_SingleCallAsyncCursor":
        self._driver.awaited += 1
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        await super().execute(sql, parameters)
        self.lastrowid = self._driver.lastrowid
        if self.description is None:
            self.rowcount = self._driver.rowcount
        return self


class _SingleCallAsyncClient:
    """Async client double recording single-call fetch_rows and execute_dml invocations."""

    def __init__(self, driver: "_SingleCallAsyncNative") -> None:
        self._driver = driver

    async def fetch_rows(
        self, sql: str, params: Any = (), *, list_names: bool = False
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        self._driver.awaited += 1
        self._driver.calls.append(("fetch_rows", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        cols = self._driver._columns or (list(self._driver._rows[0].keys()) if self._driver._rows else [])
        tuple_rows = [tuple(r.get(c) for c in cols) for r in self._driver._rows]
        return tuple_rows, list(cols) if list_names else tuple(cols)

    async def execute_dml(self, sql: str, params: Any = ()) -> tuple[int, int | None]:
        self._driver.awaited += 1
        self._driver.calls.append(("client_execute_dml", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        return self._driver.rowcount, self._driver.lastrowid


class _SingleCallAsyncNative(RecordingAsyncNativeDriver):
    """Async native driver double supporting single-call methods and optional bound client methods."""

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        *,
        rowcount: int = 1,
        lastrowid: int | None = 7,
        with_client: bool = False,
        fail_with: BaseException | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self.fail_with = fail_with
        self.awaited: int = 0
        if with_client:
            self._client = _SingleCallAsyncClient(self)
            self._fetch_rows = self._client.fetch_rows
            self._run_dml = self._client.execute_dml

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        self.awaited += 1
        if self.fail_with is not None:
            raise self.fail_with
        return await super().execute_with_description(sql, parameters, **kwargs)

    async def execute_dml(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        _ = kwargs
        self.awaited += 1
        self.calls.append(("execute_dml", sql, parameters))
        if self.fail_with is not None:
            raise self.fail_with
        return self.rowcount, self.lastrowid

    def cursor(self, *, lazy_begin: bool = False) -> _SingleCallAsyncCursor:
        _ = lazy_begin
        self.calls.append(("cursor", "", None))
        return _SingleCallAsyncCursor(self)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_native_cache_hit_opens_no_cursor(mode: Literal["sync", "async"]) -> None:
    """A cached sync or async SQLSpec query calls the bound client directly without opening a cursor."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, "sqlite")]
    native = native_cls(cfg)
    counting = CountingDriver(native, mode)
    adapter = adapter_cls(counting)
    try:
        assert counting.forwarded_names.count("_fetch_rows") == 1
        assert counting.forwarded_names.count("_run_dml") == 1

        first = await settle(mode, adapter.execute("SELECT ? AS a", 10))
        assert first.all() == [{"a": 10}]

        cursor_calls_before = counting.cursor_calls
        execute_calls_before = counting.cursor_counts.get("execute", 0)
        counting.forwarded_names.clear()

        second = await settle(mode, adapter.execute("SELECT ? AS a", 25))
        assert second.all() == [{"a": 25}]
        assert counting.cursor_calls == cursor_calls_before
        assert counting.cursor_counts.get("execute", 0) == execute_calls_before
        assert counting.forwarded_names == []
    finally:
        await settle(mode, native.close())


_SINGLE_CALL_NATIVE_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _SingleCallSyncNative,
    "async": _SingleCallAsyncNative,
}


_BASE_DRIVER_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": BaseSyncDriver,
    "async": BaseAsyncDriver,
}


_SAMPLE_ADAPTER_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SampleSyncAdapter,
    "async": SampleAsyncAdapter,
}


_RECORDING_NATIVE_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": RecordingSyncNativeDriver,
    "async": RecordingAsyncNativeDriver,
}


_CACHE_HIT_ADAPTERS = [
    pytest.param(
        {"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver},
        True,
        True,
        True,
        "fetch_rows",
        "client_execute_dml",
        id="sqlite",
    ),
    pytest.param(
        {"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver},
        True,
        True,
        True,
        "fetch_rows",
        "client_execute_dml",
        id="duckdb",
    ),
    pytest.param(
        {"sync": PostgresSyncDriver, "async": PostgresAsyncDriver},
        True,
        True,
        False,
        "execute_with_description",
        "execute_dml",
        id="postgres",
    ),
    pytest.param(
        {"sync": MySQLSyncDriver, "async": MySQLAsyncDriver},
        True,
        True,
        False,
        "execute_with_description",
        "execute_dml",
        id="mysql",
    ),
    pytest.param(
        {"sync": MSSQLSyncDriver, "async": MSSQLAsyncDriver},
        True,
        True,
        False,
        "execute_with_description",
        "execute_dml",
        id="mssql",
    ),
    pytest.param(
        {"sync": OracleSyncDriver, "async": OracleAsyncDriver},
        False,
        False,
        False,
        "",
        "",
        id="oracle",
    ),
    pytest.param(
        {"sync": SpannerSyncDriver, "async": SpannerAsyncDriver},
        False,
        True,
        False,
        "",
        "",
        id="spanner",
    ),
    pytest.param(
        {"sync": BigQuerySyncDriver, "async": BigQueryAsyncDriver},
        False,
        True,
        False,
        "",
        "",
        id="bigquery",
    ),
]


_REGISTERED_CACHE_HIT_ADAPTERS = [
    pytest.param(
        {"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver},
        True,
        "fetch_rows",
        "client_execute_dml",
        id="sqlite",
    ),
    pytest.param(
        {"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver},
        True,
        "fetch_rows",
        "client_execute_dml",
        id="duckdb",
    ),
    pytest.param(
        {"sync": PostgresSyncDriver, "async": PostgresAsyncDriver},
        False,
        "execute_with_description",
        "execute_dml",
        id="postgres",
    ),
    pytest.param(
        {"sync": MySQLSyncDriver, "async": MySQLAsyncDriver},
        False,
        "execute_with_description",
        "execute_dml",
        id="mysql",
    ),
    pytest.param(
        {"sync": MSSQLSyncDriver, "async": MSSQLAsyncDriver},
        False,
        "execute_with_description",
        "execute_dml",
        id="mssql",
    ),
]


_CACHE_HIT_MAPPED_ERRORS = [
    pytest.param(
        lambda: NativeIntegrityError("UNIQUE constraint failed: t.id"),
        UniqueViolationError,
        id="integrity",
    ),
    pytest.param(
        lambda: ProgrammingError("syntax error"),
        SQLParsingError,
        id="programming",
    ),
    pytest.param(
        lambda: NativeOperationalError("database is locked"),
        OperationalError,
        id="operational",
    ),
    pytest.param(
        lambda: InterfaceError("closed"),
        OperationalError,
        id="interface",
    ),
    pytest.param(
        lambda: QueryCancelledError("stopped"),
        OperationCancelledError,
        id="cancelled",
    ),
]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "base_hooks_unchanged", "registered", "with_client", "fetch_call", "dml_call"),
    _CACHE_HIT_ADAPTERS,
)
async def test_cache_hit_executor_registration_follows_hook_overrides(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    base_hooks_unchanged: bool,
    registered: bool,
    with_client: bool,
    fetch_call: str,
    dml_call: str,
) -> None:
    """Cache-hit executor accepts base driver owner only when base hooks match and runs one call."""
    _ = dml_call
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], with_client=with_client)
    adapter = adapter_classes[mode](native)
    if registered:
        await settle(mode, adapter.execute("SELECT 1 AS a"))
        native.calls.clear()
        if mode == "async":
            native.awaited = 0
        cached_res = await settle(mode, adapter.execute("SELECT 1 AS a"))
        assert cached_res.all() == [{"a": 1}]
        if fetch_call:
            assert len(native.calls) == 1
            assert native.calls[0][0] == fetch_call
            if mode == "async":
                assert native.awaited == 1

    probe_calls = 0

    def _sync_probe_fetch(sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        nonlocal probe_calls
        _ = (sql, params)
        probe_calls += 1
        return [(99,)], ("a",)

    def _sync_probe_dml(sql: str, params: Any = ()) -> tuple[int, int | None]:
        _ = (sql, params)
        return 1, None

    async def _async_probe_fetch(sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        nonlocal probe_calls
        _ = (sql, params)
        probe_calls += 1
        return [(99,)], ("a",)

    async def _async_probe_dml(sql: str, params: Any = ()) -> tuple[int, int | None]:
        _ = (sql, params)
        return 1, None

    probe_fetch: Any = _sync_probe_fetch if mode == "sync" else _async_probe_fetch
    probe_dml: Any = _sync_probe_dml if mode == "sync" else _async_probe_dml
    base_driver_cls = _BASE_DRIVER_BY_MODE[mode]
    accepted = adapter.set_cached_statement_executor(
        base_driver_cls._run_cached_statement,
        state=(probe_fetch, probe_dml, adapter._map_exception, False, None, adapter.connection),
        owner=base_driver_cls,
    )
    assert accepted is base_hooks_unchanged
    if registered:
        after_probe = await settle(mode, adapter.execute("SELECT 1 AS a"))
        if base_hooks_unchanged:
            assert probe_calls == 1
            assert after_probe.all() == [{"a": 99}]
        else:
            assert probe_calls == 0
            assert after_probe.all() == [{"a": 1}]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
@pytest.mark.parametrize(
    ("sql", "kind"),
    [
        pytest.param("SELECT 1 AS a", "fetch", id="select"),
        pytest.param("UPDATE t SET a = 2", "dml", id="update"),
    ],
)
async def test_cache_hit_makes_one_driver_call(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
    sql: str,
    kind: str,
) -> None:
    """A cached statement makes exactly one single-call driver invocation with no cursor opened."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], with_client=with_client)
    adapter = adapter_classes[mode](native)

    await settle(mode, adapter.execute(sql))
    native.calls.clear()
    if mode == "async":
        native.awaited = 0
    await settle(mode, adapter.execute(sql))

    expected_call = fetch_call if kind == "fetch" else dml_call
    cached = adapter._stmt_cache.get(sql)
    assert cached is not None
    assert len(native.calls) == 1
    assert native.calls[0][0] == expected_call
    assert native.calls[0][1] == cached.compiled_sql
    if mode == "async":
        assert native.awaited == 1
    assert all(entry[0] != "cursor" for entry in native.calls)


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
async def test_cache_miss_runs_through_cursor(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
) -> None:
    """The first execution of a statement misses the cache and runs through a native cursor."""
    _ = (fetch_call, dml_call)
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], with_client=with_client)
    adapter = adapter_classes[mode](native)

    result = await settle(mode, adapter.execute("SELECT 1 AS a"))

    call_names = [entry[0] for entry in native.calls]
    assert "cursor" in call_names
    assert "execute" in call_names
    assert result.all() == [{"a": 1}]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
@pytest.mark.parametrize(
    ("case_name", "sql", "rows", "columns", "rowcount", "lastrowid"),
    [
        pytest.param("select", "SELECT 1 AS a", [{"a": 1}], ["a"], 1, 7, id="select"),
        pytest.param("empty_select", "SELECT 1 AS a", [], ["a"], 0, None, id="empty-select"),
        pytest.param("insert", "INSERT INTO t (a) VALUES (1)", [], [], 1, 7, id="insert"),
        pytest.param("update", "UPDATE t SET a = 2", [], [], 3, 7, id="update"),
        pytest.param("update_no_match", "UPDATE t SET a = 2", [], [], 0, 7, id="update-no-match"),
    ],
)
async def test_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
    case_name: str,
    sql: str,
    rows: list[dict[str, Any]],
    columns: list[str],
    rowcount: int,
    lastrowid: int | None,
) -> None:
    """Cached execution results match the method path across SELECT and DML shapes."""
    _ = (fetch_call, dml_call)
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls = adapter_classes[mode]
    exec_native = native_cls(
        rows=rows,
        columns=columns,
        rowcount=rowcount,
        lastrowid=lastrowid,
        with_client=with_client,
    )
    method_native = native_cls(
        rows=rows,
        columns=columns,
        rowcount=rowcount,
        lastrowid=lastrowid,
        with_client=with_client,
    )
    exec_adapter = adapter_cls(exec_native)
    method_adapter = adapter_cls(method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    exec_result = await settle(mode, exec_adapter.execute(sql))
    method_result = await settle(mode, method_adapter.execute(sql))

    assert exec_result.all() == method_result.all()
    assert exec_result.column_names == method_result.column_names
    assert exec_result.rows_affected == method_result.rows_affected
    assert exec_result.last_inserted_id == method_result.last_inserted_id

    if case_name == "select":
        assert exec_result.all() == [{"a": 1}]
    elif case_name == "empty_select":
        assert exec_result.all() == []
        assert exec_result.column_names == ["a"]
    elif case_name == "insert":
        assert exec_result.rows_affected == 1
        assert exec_result.last_inserted_id == 7
    elif case_name == "update":
        assert exec_result.rows_affected == 3
        assert exec_result.last_inserted_id is None
    elif case_name == "update_no_match":
        assert exec_result.rows_affected == 0
        assert exec_result.last_inserted_id is None


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call"),
    [
        pytest.param({"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver}, True, "fetch_rows", id="sqlite"),
        pytest.param({"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver}, True, "fetch_rows", id="duckdb"),
        pytest.param(
            {"sync": PostgresSyncDriver, "async": PostgresAsyncDriver},
            False,
            "execute_with_description",
            id="postgres",
        ),
    ],
)
async def test_cache_hit_returning_clause_builds_row_result(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
) -> None:
    """INSERT ... RETURNING routes through the fetch callable and matches the method path."""
    sql = "INSERT INTO t (a) VALUES (1) RETURNING a"
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls = adapter_classes[mode]
    exec_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    method_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    exec_adapter = adapter_cls(exec_native)
    method_adapter = adapter_cls(method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    exec_native.calls.clear()
    if mode == "async":
        exec_native.awaited = 0

    exec_result = await settle(mode, exec_adapter.execute(sql))
    method_result = await settle(mode, method_adapter.execute(sql))

    assert len(exec_native.calls) == 1
    assert exec_native.calls[0][0] == fetch_call
    if mode == "async":
        assert exec_native.awaited == 1
    assert exec_result.all() == [{"a": 1}]
    assert exec_result.all() == method_result.all()
    assert exec_result.column_names == method_result.column_names
    assert exec_result.rows_affected == method_result.rows_affected


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
@pytest.mark.parametrize(
    ("exc_factory", "mapped"),
    [
        pytest.param(lambda: NativeIntegrityError("UNIQUE constraint failed: t.id"), True, id="integrity"),
        pytest.param(lambda: ProgrammingError("syntax error"), True, id="programming"),
        pytest.param(lambda: NativeOperationalError("database is locked"), True, id="operational"),
        pytest.param(lambda: InterfaceError("closed"), True, id="interface"),
        pytest.param(lambda: QueryCancelledError("stopped"), True, id="cancelled"),
        pytest.param(lambda: ValueError("boom"), False, id="unmapped"),
    ],
)
async def test_cache_hit_errors_match_method_path(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
    exc_factory: Any,
    mapped: bool,
) -> None:
    """Errors raised on the cache-hit executor match the method path class and preserve __cause__."""
    _ = (fetch_call, dml_call)
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls = adapter_classes[mode]
    exec_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    method_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    exec_adapter = adapter_cls(exec_native)
    method_adapter = adapter_cls(method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute("SELECT 1 AS a"))
    await settle(mode, method_adapter.execute("SELECT 1 AS a"))

    exec_error = exc_factory()
    method_error = exc_factory()
    exec_native.fail_with = exec_error
    method_native.fail_with = method_error

    with pytest.raises(Exception) as exec_info:
        await settle(mode, exec_adapter.execute("SELECT 1 AS a"))
    with pytest.raises(Exception) as method_info:
        await settle(mode, method_adapter.execute("SELECT 1 AS a"))

    assert type(exec_info.value) is type(method_info.value)
    if mapped:
        assert exec_info.value.__cause__ is exec_error
    else:
        assert exec_info.value is exec_error


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(("exc_factory", "expected_cls"), _CACHE_HIT_MAPPED_ERRORS)
async def test_cache_hit_error_classes_on_base_adapter(
    mode: Literal["sync", "async"],
    exc_factory: Any,
    expected_cls: type[Exception],
) -> None:
    """BaseSyncDriver and BaseAsyncDriver cache-hit executors map native errors to expected SQLSpec exception classes."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _SAMPLE_ADAPTER_BY_MODE[mode](native)

    await settle(mode, adapter.execute("SELECT 1 AS a"))
    native_error = exc_factory()
    native.fail_with = native_error

    with pytest.raises(expected_cls) as exc_info:
        await settle(mode, adapter.execute("SELECT 1 AS a"))
    assert exc_info.value.__cause__ is native_error


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cache_hit_with_active_observability_uses_observed_path(mode: Literal["sync", "async"]) -> None:
    """Active statement observers route cached statements through the observed cursor path."""
    events: list[Any] = []
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _SAMPLE_ADAPTER_BY_MODE[mode](
        native,
        observability=ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))),
    )

    await settle(mode, adapter.execute("SELECT 1 AS a"))
    native.calls.clear()
    await settle(mode, adapter.execute("SELECT 1 AS a"))

    call_names = [entry[0] for entry in native.calls]
    assert "cursor" in call_names
    assert "execute_with_description" not in call_names
    assert len(events) == 2


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_cache_hit_on_real_embedded_engines(mode: Literal["sync", "async"], engine: str) -> None:
    """Real SQLite and DuckDB drivers execute cached DML, SELECT, duplicate-key, and closed-client paths."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, engine)]
    native = native_cls(cfg)
    exec_adapter = adapter_cls(native)
    method_adapter = adapter_cls(native)
    method_adapter.set_cached_statement_executor(None)

    try:
        await settle(mode, exec_adapter.execute("CREATE TABLE cache_hit_items (id INTEGER PRIMARY KEY, name TEXT)"))

        first_insert = await settle(
            mode,
            exec_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (1, "alpha")),
        )
        assert first_insert.rows_affected == 1

        second_insert = await settle(
            mode,
            exec_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (2, "beta")),
        )
        assert second_insert.rows_affected == 1
        if engine == "sqlite":
            assert second_insert.last_inserted_id == 2
            method_first = await settle(
                mode,
                method_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (3, "gamma")),
            )
            method_second = await settle(
                mode,
                method_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (4, "delta")),
            )
            assert method_first.last_inserted_id == 3
            assert method_second.last_inserted_id == 4

        first_select = await settle(mode, exec_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
        second_select = await settle(mode, exec_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
        expected_rows = (
            [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
                {"id": 3, "name": "gamma"},
                {"id": 4, "name": "delta"},
            ]
            if engine == "sqlite"
            else [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
        )
        assert first_select.all() == expected_rows
        assert second_select.all() == expected_rows

        with pytest.raises(UniqueViolationError) as dup_info:
            await settle(mode, exec_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (1, "dup")))
        assert type(dup_info.value.__cause__) is NativeIntegrityError

        await settle(mode, method_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
    finally:
        await settle(mode, native.close())

    with pytest.raises(Exception) as exec_closed:
        await settle(mode, exec_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
    with pytest.raises(Exception) as method_closed:
        await settle(mode, method_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))

    assert type(exec_closed.value.__cause__) is InterfaceError
    assert type(exec_closed.value) is type(method_closed.value)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_base_execute_dml_runs_one_cursor_statement(mode: Literal["sync", "async"]) -> None:
    """Sync and async DatabaseDriver.execute_dml execute once on a cursor, normalize empty params, and close the cursor."""
    recording_cls: Any = _RECORDING_NATIVE_BY_MODE[mode]
    native = recording_cls()
    result = await settle(mode, native.execute_dml("UPDATE t SET a = 2"))
    assert result == (1, None)
    assert native.calls == [("execute", "UPDATE t SET a = 2", ())]

    def _capturing_init(self: Any) -> None:
        recording_cls.__init__(self)
        self.last_cursor = None

    def _capturing_cursor(self: Any, *, lazy_begin: bool = False) -> RecordingSyncCursor | RecordingAsyncCursor:
        cursor = recording_cls.cursor(self, lazy_begin=lazy_begin)
        self.last_cursor = cursor
        return cast("RecordingSyncCursor | RecordingAsyncCursor", cursor)

    capturing_cls = type(
        "_CapturingCursorNative",
        (recording_cls,),
        {"__init__": _capturing_init, "cursor": _capturing_cursor},
    )
    capturing = capturing_cls()
    assert await settle(mode, capturing.execute_dml("UPDATE t SET a = 2")) == (1, None)
    assert capturing.last_cursor is not None
    assert capturing.last_cursor.closed is True


async def test_thread_offload_execute_dml_delegates_to_sync_driver() -> None:
    """DelegatedAsyncDatabaseDriver.execute_dml runs the paired sync driver's execute_dml on a worker thread."""
    sync_native = RecordingSyncNativeDriver()
    driver = DelegatedAsyncDatabaseDriver(SQLiteConfig(path=":memory:"), sync_native)
    result = await driver.execute_dml("UPDATE t SET a = 2")
    assert result == (1, None)
    assert sync_native.calls == [("execute", "UPDATE t SET a = 2", ())]


def test_cached_statement_executors_conform_to_sqlspec_protocols() -> None:
    """Static and runtime check that BaseSyncDriver and BaseAsyncDriver executors match sqlspec 0.73.0 protocols."""
    sync_exec: SyncCachedStatementExecutor = BaseSyncDriver._run_cached_statement
    async_exec: AsyncCachedStatementExecutor = BaseAsyncDriver._run_cached_statement
    assert callable(sync_exec)
    assert callable(async_exec)


_WATCHED_CACHE_HIT_HOOKS = (
    "build_statement_result",
    "dispatch_execute",
    "create_execution_result",
    "with_cursor",
    "collect_rows",
    "resolve_rowcount",
    "resolve_last_inserted_id",
    "handle_database_exceptions",
    "build_cached_select_result",
    "_execute_cache_hit",
    "_execute_cache_hit_with_cursor",
)


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("hook_name", _WATCHED_CACHE_HIT_HOOKS)
@pytest.mark.parametrize(
    ("adapter_classes", "with_client"),
    [
        pytest.param({"sync": PostgresSyncDriver, "async": PostgresAsyncDriver}, False, id="postgres"),
        pytest.param({"sync": MySQLSyncDriver, "async": MySQLAsyncDriver}, False, id="mysql"),
        pytest.param({"sync": MSSQLSyncDriver, "async": MSSQLAsyncDriver}, False, id="mssql"),
        pytest.param({"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver}, True, id="sqlite"),
        pytest.param({"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver}, True, id="duckdb"),
        pytest.param({"sync": BigQuerySyncDriver, "async": BigQueryAsyncDriver}, False, id="bigquery"),
        pytest.param({"sync": SpannerSyncDriver, "async": SpannerAsyncDriver}, False, id="spanner"),
    ],
)
async def test_subclass_overriding_watched_hook_declines_executor(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    hook_name: str,
) -> None:
    """An adapter subclass overriding any watched cache-hit hook invokes it once on a cached execute."""
    adapter_cls = adapter_classes[mode]
    override_calls = 0

    def _override(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal override_calls
        override_calls += 1
        return getattr(adapter_cls, hook_name)(self, *args, **kwargs)

    sub_cls = type(f"Sub_{adapter_cls.__name__}_{hook_name}", (adapter_cls,), {hook_name: _override})
    adapter = sub_cls(
        _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], rowcount=1, with_client=with_client)
    )
    sql = (
        "INSERT INTO items (a) VALUES (1)"
        if hook_name in {"resolve_rowcount", "resolve_last_inserted_id"}
        else "SELECT 1 AS a"
    )
    await settle(mode, adapter.execute(sql))
    override_calls = 0
    if hook_name == "handle_database_exceptions":
        adapter.connection.fail_with = ProgrammingError("syntax error")
        with pytest.raises(SQLParsingError):
            await settle(mode, adapter.execute(sql))
    else:
        await settle(mode, adapter.execute(sql))
    assert override_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_subclass_resolve_last_inserted_id_controls_cached_insert(mode: Literal["sync", "async"]) -> None:
    """Overriding resolve_last_inserted_id declines the executor and applies custom IDs on cached INSERT."""
    base_cls: Any = {
        "sync": SQLiteSyncDriver,
        "async": SQLiteAsyncDriver,
    }[mode]
    expected_id = f"custom-{mode}-id"

    def _resolve_last_inserted_id(self: Any, cursor: Any) -> int | str | None:
        _ = (self, cursor)
        return expected_id

    custom_driver_cls = type(
        "_CustomLastIdDriver",
        (base_cls,),
        {"resolve_last_inserted_id": _resolve_last_inserted_id},
    )
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rowcount=1, lastrowid=99, with_client=True)
    driver = custom_driver_cls(native)
    sql = "INSERT INTO items (name) VALUES (1)"
    await settle(mode, driver.execute(sql))
    cached_res = await settle(mode, driver.execute(sql))
    assert cached_res.rows_affected == 1
    assert cached_res.last_inserted_id == expected_id


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("raw_rowcount", "raw_lastrowid", "expected_rc", "expected_id"),
    [
        pytest.param(True, 7, 0, None, id="bool-rowcount"),
        pytest.param(False, 7, 0, None, id="false-rowcount"),
        pytest.param(-1, 7, 0, None, id="negative-rowcount"),
        pytest.param(0, 7, 0, None, id="zero-rowcount"),
        pytest.param(1, True, 1, None, id="bool-lastrowid"),
        pytest.param(1, object(), 1, None, id="object-lastrowid"),
        pytest.param(1, 42, 1, 42, id="int-lastrowid"),
        pytest.param(1, "rowid-1", 1, "rowid-1", id="str-lastrowid"),
    ],
)
async def test_cache_hit_normalizes_rowcount_and_lastrowid(
    mode: Literal["sync", "async"],
    raw_rowcount: Any,
    raw_lastrowid: Any,
    expected_rc: int,
    expected_id: int | str | None,
) -> None:
    """Reject bool and invalid sentinels across resolve_rowcount, executor, and method cache-hit paths."""
    sql = "INSERT INTO t (a) VALUES (1)"
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": PostgresSyncDriver,
        "async": PostgresAsyncDriver,
    }
    exec_native = native_cls(rowcount=raw_rowcount, lastrowid=raw_lastrowid)
    method_native = native_cls(rowcount=raw_rowcount, lastrowid=raw_lastrowid)
    exec_adapter = adapter_cls[mode](exec_native)
    method_adapter = adapter_cls[mode](method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    exec_res = await settle(mode, exec_adapter.execute(sql))
    method_res = await settle(mode, method_adapter.execute(sql))

    assert exec_res.rows_affected == expected_rc
    assert method_res.rows_affected == expected_rc
    assert exec_res.last_inserted_id == expected_id
    assert method_res.last_inserted_id == expected_id


class _RawSelectSyncAdapter(SampleSyncAdapter):
    """Sync adapter opting into the zero-SQLResult raw select executor."""

    _enable_raw_select_executor = True


class _RawSelectAsyncAdapter(SampleAsyncAdapter):
    """Async adapter opting into the zero-SQLResult raw select executor."""

    _enable_raw_select_executor = True


_RAW_SELECT_ADAPTER_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _RawSelectSyncAdapter,
    "async": _RawSelectAsyncAdapter,
}


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("method_name", "expected"),
    [
        pytest.param("select", [{"a": 1}], id="select"),
        pytest.param("select_one", {"a": 1}, id="select_one"),
        pytest.param("select_one_or_none", {"a": 1}, id="select_one_or_none"),
        pytest.param("select_value", 1, id="select_value"),
        pytest.param("select_value_or_none", 1, id="select_value_or_none"),
    ],
)
async def test_raw_select_executor_skips_sql_result_allocation(
    mode: Literal["sync", "async"],
    method_name: str,
    expected: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Opt-in raw select executor runs state[0] directly without allocating SQLResult on warm select calls."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _RAW_SELECT_ADAPTER_BY_MODE[mode](native)
    original_create = SQLResult.create_cached_select
    create_calls = 0

    def _spy_create_cached_select(*args: Any, **kwargs: Any) -> Any:
        nonlocal create_calls
        create_calls += 1
        return original_create(*args, **kwargs)

    monkeypatch.setattr(SQLResult, "create_cached_select", staticmethod(_spy_create_cached_select))

    await settle(mode, getattr(adapter, method_name)("SELECT 1 AS a"))
    native.calls.clear()
    create_calls = 0

    result = await settle(mode, getattr(adapter, method_name)("SELECT 1 AS a"))
    assert result == expected
    assert create_calls == 0
    assert native.calls == [("execute_with_description", "SELECT 1 AS a", ())]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_raw_select_with_active_observability_declines_fast_path(mode: Literal["sync", "async"]) -> None:
    """Active statement observers decline _try_raw_select_hit and record observer events on every call."""
    events: list[Any] = []
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _RAW_SELECT_ADAPTER_BY_MODE[mode](
        native,
        observability=ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))),
    )

    await settle(mode, adapter.select_value("SELECT 1 AS a"))
    native.calls.clear()

    assert await settle(mode, adapter.select_value("SELECT 1 AS a")) == 1
    call_names = [entry[0] for entry in native.calls]
    assert "cursor" in call_names
    assert "execute_with_description" not in call_names
    assert len(events) == 2


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_raw_select_declines_json_decode_mode_raw_and_execute_override(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Passing json_decode_mode='raw' or overriding execute declines _try_raw_select_hit."""
    raw_native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": '{"x": 1}'}], columns=["a"])
    raw_adapter = _RAW_SELECT_ADAPTER_BY_MODE[mode](raw_native)
    raw_executor_calls = 0
    original_raw_executor = raw_adapter._raw_select_executor
    assert original_raw_executor is not None

    def _spy_raw_executor(*args: Any, **kwargs: Any) -> Any:
        nonlocal raw_executor_calls
        raw_executor_calls += 1
        return original_raw_executor(*args, **kwargs)

    monkeypatch.setattr(raw_adapter, "_raw_select_executor", _spy_raw_executor)

    await settle(mode, raw_adapter.select_one("SELECT 1 AS a"))
    raw_executor_calls = 0
    raw_row = await settle(mode, raw_adapter.select_one("SELECT 1 AS a", json_decode_mode="raw"))
    assert isinstance(raw_row["a"], msgspec.Raw)
    assert raw_executor_calls == 0

    execute_calls = 0
    if mode == "sync":

        class _SubSync(_RawSelectSyncAdapter):
            def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
                nonlocal execute_calls
                execute_calls += 1
                return super().execute(statement, *parameters, **kwargs)

        sub_cls: type[Any] = _SubSync
    else:

        class _SubAsync(_RawSelectAsyncAdapter):
            async def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
                nonlocal execute_calls
                execute_calls += 1
                return await super().execute(statement, *parameters, **kwargs)

        sub_cls = _SubAsync

    sub_native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    sub_adapter = sub_cls(sub_native)
    await settle(mode, sub_adapter.select_one("SELECT 1 AS a"))
    execute_calls = 0
    sub_native.calls.clear()
    assert await settle(mode, sub_adapter.select_one("SELECT 1 AS a")) == {"a": 1}
    assert execute_calls == 1
    assert "cursor" in [entry[0] for entry in sub_native.calls]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_raw_select_set_cached_statement_executor_none_uses_cursor_path(mode: Literal["sync", "async"]) -> None:
    """Calling set_cached_statement_executor(None) clears _raw_select_executor and uses the cursor path."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _RAW_SELECT_ADAPTER_BY_MODE[mode](native)

    await settle(mode, adapter.select_value("SELECT 1 AS a"))
    adapter.set_cached_statement_executor(None)
    assert adapter._raw_select_executor is None
    native.calls.clear()

    assert await settle(mode, adapter.select_value("SELECT 1 AS a")) == 1
    call_names = [entry[0] for entry in native.calls]
    assert "cursor" in call_names
    assert "execute_with_description" not in call_names


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("exc_factory", "expected_cls"),
    [
        pytest.param(
            lambda: NativeIntegrityError("UNIQUE constraint failed: t.a"),
            UniqueViolationError,
            id="unique-violation",
        ),
        pytest.param(
            lambda: ProgrammingError("syntax error"),
            SQLParsingError,
            id="sql-parsing",
        ),
    ],
)
async def test_raw_select_maps_native_errors_and_preserves_cause(
    mode: Literal["sync", "async"],
    exc_factory: Any,
    expected_cls: type[Exception],
) -> None:
    """Native database errors raised inside _run_raw_select map to SQLSpec exceptions with __cause__ preserved."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _RAW_SELECT_ADAPTER_BY_MODE[mode](native)

    assert await settle(mode, adapter.select_value("SELECT 1 AS a")) == 1
    native_error = exc_factory()
    native.fail_with = native_error

    with pytest.raises(expected_cls) as exc_info:
        await settle(mode, adapter.select_value("SELECT 1 AS a"))
    assert exc_info.value.__cause__ is native_error


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_raw_select_closed_connection_raises_improper_configuration(mode: Literal["sync", "async"]) -> None:
    """Closed sessions raise ImproperConfigurationError inside _try_raw_select_hit."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _RAW_SELECT_ADAPTER_BY_MODE[mode](native)

    assert await settle(mode, adapter.select_value("SELECT 1 AS a")) == 1
    adapter.connection = _CLOSED_CONNECTION

    with pytest.raises(ImproperConfigurationError):
        await settle(mode, adapter.select_value("SELECT 1 AS a"))


@pytest.mark.parametrize("adapter_kind", ["sqlite-sync", "sqlite-async", "spanner-sync", "spanner-async"])
async def test_statement_cache_holder_reused_and_released_after_close(
    adapter_kind: Literal["sqlite-sync", "sqlite-async", "spanner-sync", "spanner-async"],
) -> None:
    """Consecutive sessions reuse one StatementCacheHolder and closing releases it for garbage collection."""
    cfg: Any
    mode: Literal["sync", "async"]
    if adapter_kind == "sqlite-sync":
        mode = "sync"
        cfg = SQLiteSyncConfig(database=":memory:")
    elif adapter_kind == "sqlite-async":
        mode = "async"
        cfg = SQLiteAsyncConfig(database=":memory:")
    elif adapter_kind == "spanner-sync":
        mode = "sync"
        cfg = SpannerSyncConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            connection_instance=RecordingSyncNativeDriver(rows=[{"a": 1}], columns=["a"]),
        )
    else:
        mode = "async"
        cfg = SpannerAsyncConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            connection_instance=RecordingAsyncNativeDriver(rows=[{"a": 1}], columns=["a"]),
        )

    holder = cfg.driver_features["_statement_cache_holder"]
    holder_id = id(holder)
    cfg_ref = weakref.ref(cfg)
    if mode == "sync":
        with cfg.provide_session() as first:
            first_holder = first._cache_holder
        with cfg.provide_session() as second:
            second_holder = second._cache_holder
        cfg.close_pool()
    else:
        async with cfg.provide_session() as first:
            first_holder = first._cache_holder
        async with cfg.provide_session() as second:
            second_holder = second._cache_holder
        await cfg.close_pool()

    assert first_holder is holder
    assert second_holder is holder
    assert first_holder.statement_config is cfg.statement_config
    del first, second, first_holder, second_holder, holder, cfg
    gc.collect()
    assert cfg_ref() is None
    assert not any(id(obj) == holder_id for obj in gc.get_objects())


class _CachedItem(msgspec.Struct, frozen=True, gc=False):
    """Frozen struct used to verify warm _stmt_cache projection fast paths."""

    id: int
    name: str


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_projection_wire_and_arrow_stmt_cache_fast_paths(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Warm projection, wire, and Arrow queries hit _stmt_cache without calling prepare_statement."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[mode, "sqlite"]
    driver: Any = adapter_cls(native_cls(cfg))
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, payload JSON)"))
        await settle(mode, driver.execute("INSERT INTO items VALUES (1, 'alpha', '{\"ok\":true}')"))

        select_sql = "SELECT id, name FROM items WHERE id = ?"
        json_val_sql = "SELECT payload FROM items WHERE id = ?"
        write_sql = "INSERT INTO items VALUES (?, ?, '{\"ok\":false}')"

        assert await settle(mode, driver.select_one(select_sql, 1, schema_type=_CachedItem)) == _CachedItem(
            id=1, name="alpha"
        )
        raw_val = await settle(mode, driver.select_raw_json_value(json_val_sql, 1))
        assert bytes(raw_val.buffer_view()) == b'{"ok":true}'
        wire_json = await settle(mode, driver.execute(select_sql, 1, return_format="json_bytes"))
        assert decode_json(wire_json.buffer_view()) == [{"id": 1, "name": "alpha"}]
        wire_mp = await settle(mode, driver.execute(select_sql, 1, return_format="msgpack_bytes"))
        assert msgspec.msgpack.decode(wire_mp.buffer_view()) == [{"id": 1, "name": "alpha"}]
        wire_write = await settle(mode, driver.execute(write_sql, (2, "beta"), return_format="json_bytes"))
        assert decode_json(wire_write.buffer_view()) == []
        arrow_first = await settle(mode, driver.select_to_arrow(select_sql, 1))
        assert arrow_first.rows_affected == 1

        prepare_calls = 0
        orig_prepare = adapter_cls.prepare_statement

        def _counting_prepare(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal prepare_calls
            if self is driver:
                prepare_calls += 1
            return orig_prepare(self, *args, **kwargs)

        monkeypatch.setattr(adapter_cls, "prepare_statement", _counting_prepare)

        assert await settle(mode, driver.select(select_sql, 1, schema_type=_CachedItem)) == [
            _CachedItem(id=1, name="alpha")
        ]
        assert await settle(mode, driver.select_one(select_sql, 1, schema_type=_CachedItem)) == _CachedItem(
            id=1, name="alpha"
        )
        assert await settle(mode, driver.select_one_or_none(select_sql, 1, schema_type=_CachedItem)) == _CachedItem(
            id=1, name="alpha"
        )
        raw_val_2 = await settle(mode, driver.select_raw_json_value(json_val_sql, 1))
        assert bytes(raw_val_2.buffer_view()) == b'{"ok":true}'
        wire_json_2 = await settle(mode, driver.execute(select_sql, 1, return_format="json_bytes"))
        assert decode_json(wire_json_2.buffer_view()) == [{"id": 1, "name": "alpha"}]
        wire_mp_2 = await settle(mode, driver.execute(select_sql, 1, return_format="msgpack_bytes"))
        assert msgspec.msgpack.decode(wire_mp_2.buffer_view()) == [{"id": 1, "name": "alpha"}]
        wire_write_2 = await settle(mode, driver.execute(write_sql, (3, "gamma"), return_format="json_bytes"))
        assert decode_json(wire_write_2.buffer_view()) == []
        arrow_second = await settle(mode, driver.select_to_arrow(select_sql, 1))
        assert arrow_second.rows_affected == 1

        batches: list[Any] = []
        if mode == "sync":
            batches.extend(driver.stream_arrow_batches(select_sql, 1))
        else:
            batches.extend([batch async for batch in driver.stream_arrow_batches(select_sql, 1)])
        assert batches
        assert prepare_calls == 0
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_closed_session_projections_execute_many_and_custom_hook_safety(
    mode: Literal["sync", "async"],
) -> None:
    """Closed sessions reject warm cached projections and execute_many; custom dispatch_execute_many is never bypassed."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[mode, "sqlite"]
    driver: Any = adapter_cls(native_cls(cfg))
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"))
        await settle(mode, driver.execute_many("INSERT INTO items VALUES (?, ?)", [(1, "a"), (2, "b")]))
        await settle(mode, driver.execute_many("INSERT INTO items VALUES (?, ?)", [(3, "c")]))
        assert await settle(
            mode, driver.select_one("SELECT id, name FROM items WHERE id = ?", 1, schema_type=_CachedItem)
        ) == _CachedItem(id=1, name="a")
        driver._mark_closed()
        assert driver._bound_connection is None
        assert driver._fetch_structs_fn is None
        assert driver._execute_many_hit_executor is None

        with pytest.raises(ImproperConfigurationError, match="closed"):
            await settle(mode, driver.select_one("SELECT id, name FROM items WHERE id = ?", 1, schema_type=_CachedItem))
        with pytest.raises(ImproperConfigurationError, match="closed"):
            await settle(mode, driver.execute("SELECT id, name FROM items WHERE id = ?", 1, return_format="json_bytes"))
        with pytest.raises(ImproperConfigurationError, match="closed"):
            await settle(mode, driver.select_raw_json_value("SELECT '1'"))
        with pytest.raises(ImproperConfigurationError, match="closed"):
            await settle(mode, driver.select_to_arrow("SELECT id, name FROM items WHERE id = ?", 1))
        with pytest.raises(ImproperConfigurationError, match="closed"):
            if mode == "sync":
                list(driver.stream_arrow_batches("SELECT id, name FROM items WHERE id = ?", 1))
            else:
                [batch async for batch in driver.stream_arrow_batches("SELECT id, name FROM items WHERE id = ?", 1)]
        with pytest.raises(ImproperConfigurationError, match="closed"):
            await settle(mode, driver.execute_many("INSERT INTO items VALUES (?, ?)", [(4, "d")]))
    finally:
        pass

    custom_calls = 0
    if mode == "sync":

        class _CustomManySync(SQLiteSyncDriver):
            def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
                nonlocal custom_calls
                custom_calls += 1
                return super().dispatch_execute_many(cursor, statement)

        custom_driver: Any = _CustomManySync(native_cls(cfg))
    else:

        class _CustomManyAsync(SQLiteAsyncDriver):
            async def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
                nonlocal custom_calls
                custom_calls += 1
                return await super().dispatch_execute_many(cursor, statement)

        custom_driver = _CustomManyAsync(native_cls(cfg))

    try:
        assert custom_driver._execute_many_hit_executor is None
        await settle(mode, custom_driver.execute("CREATE TABLE t (id INTEGER)"))
        await settle(mode, custom_driver.execute_many("INSERT INTO t VALUES (?)", [(1,), (2,)]))
        await settle(mode, custom_driver.execute_many("INSERT INTO t VALUES (?)", [(3,), (4,)]))
        assert custom_calls == 2
    finally:
        await settle(mode, custom_driver.close())


def test_prepare_raw_select_hit_skips_when_sqlcommenter_enabled() -> None:
    """_prepare_raw_select_hit bypasses cached raw select when enable_sqlcommenter is True."""
    cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    try:
        with cfg.provide_session() as driver:
            driver.select("SELECT 1 AS n")
            assert (
                _prepare_raw_select_hit(driver, driver._cache_hit_owner().execute, "SELECT 1 AS n", (), None, {})
                is not None
            )
            driver.statement_config = driver.statement_config.replace(enable_sqlcommenter=True)
            assert (
                _prepare_raw_select_hit(driver, driver._cache_hit_owner().execute, "SELECT 1 AS n", (), None, {})
                is None
            )
    finally:
        cfg.close_pool()
