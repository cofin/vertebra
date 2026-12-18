"""Offline unit tests for external benchmark drivers, XSS HTML, DSN sanitization, and SQLSpec SHM proxy."""

import asyncio
import contextlib
import os
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as sa_postgresql
from sqlalchemy.dialects import sqlite as sa_sqlite
from sqlspec.config import AsyncDatabaseConfig
from sqlspec.core import SQL, SQLResult, StatementConfig
from sqlspec.core.parameters import ParameterStyle, ParameterStyleConfig
from tools.benchmarks.apps._data_backend import (
    VALID_DB_ADAPTER_FLAVORS,
    AsyncDbItem,
    AsyncDbRating,
    DataBackend,
    DataBackendConfig,
    FortuneRow,
    WorldRow,
    encode_json_hello,
    load_backend_config,
    render_fortunes_html,
)
from tools.benchmarks.apps._db_orm_drivers import AdvancedAlchemyWorldDriver, SQLSpecWorldDriver, _get_aa_types
from tools.benchmarks.apps.data_asgi import create_asgi_data_app, create_vertebra_asgi_app
from tools.benchmarks.apps.data_native import create_native_data_app
from tools.benchmarks.apps.db import core as db_core
from tools.benchmarks.apps.db import postgres as db_postgres
from tools.benchmarks.apps.db.core import (
    POSTGRES_BENCH_INSTALL_HINT,
    build_world_driver,
    parse_item_tags,
    resolve_async_broker_transport,
    resolve_sync_broker_transport,
    strip_shm_broker_dsn,
)
from tools.benchmarks.apps.db.postgres import AsyncpgWorldDriver, PostgresWorldDriver, PsycopgAsyncWorldDriver
from tools.benchmarks.apps.db.seed import fortune_seed_rows, item_seed_rows
from tools.benchmarks.apps.db.sqlite import Sqlite3WorldDriver, SQLiteWorldDriver
from tools.benchmarks.runner import BrokerHookConfig, BrokerHostHook

from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.sqlalchemy.dialects.postgresql import AsyncPostgreSQLDialect, SyncPostgreSQLDialect
from vertebra.extensions.sqlspec import plugin as sqlspec_plugin
from vertebra.extensions.sqlspec.plugin import ProxyAsyncConfig
from vertebra.extensions.sqlspec.provider import SQLSpecAsyncProvider
from vertebra.utils.module_loader import import_optional as real_import_optional
from vertebra.utils.serializers import decode_json


class _FakeAsyncContext:
    """Async context manager yielding a pre-constructed fake connection or transaction."""

    def __init__(self, target: Any) -> None:
        self._target = target

    async def __aenter__(self) -> Any:
        return self._target

    async def __aexit__(self, *_args: object) -> None:
        return None


class _FakeSyncContext:
    """Sync context manager yielding a pre-constructed fake connection or cursor."""

    def __init__(self, target: Any) -> None:
        self._target = target

    def __enter__(self) -> Any:
        return self._target

    def __exit__(self, *_args: object) -> None:
        return None


class _FakeAsyncpgConnection:
    """Minimal fake asyncpg connection recording executed SQL and returning seeded rows."""

    def __init__(self, executed: list[tuple[str, tuple[Any, ...]]]) -> None:
        self._executed = executed

    def transaction(self) -> _FakeAsyncContext:
        return _FakeAsyncContext(self)

    async def execute(self, sql: str, *args: Any) -> None:
        self._executed.append((sql, args))

    async def executemany(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        self._executed.append((sql, (len(rows),)))

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        self._executed.append((sql, args))
        row_id = int(args[0]) if args else 1
        return {"id": row_id, "randomnumber": 42}

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self._executed.append((sql, args))
        if "FROM fortune" in sql:
            return [{"id": row_id, "message": message} for row_id, message in fortune_seed_rows(12)]
        min_price, max_price, limit = int(args[0]), int(args[1]), int(args[2])
        rows = [row for row in item_seed_rows(100) if min_price <= row[3] <= max_price][:limit]
        return [
            {
                "id": row[0],
                "name": row[1],
                "category": row[2],
                "price": row[3],
                "quantity": row[4],
                "active": row[5],
                "tags": row[6],
                "rating_score": row[7],
                "rating_count": row[8],
            }
            for row in rows
        ]


class _FakeAsyncpgPool:
    """Fake asyncpg connection pool recording DSN, pool sizing, SQL, and close calls."""

    def __init__(self, dsn: str, min_size: int, max_size: int) -> None:
        self.dsn = dsn
        self.min_size = min_size
        self.max_size = max_size
        self.closed = False
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self._conn = _FakeAsyncpgConnection(self.executed)

    def acquire(self) -> _FakeAsyncContext:
        return _FakeAsyncContext(self._conn)

    async def close(self) -> None:
        self.closed = True


class _FakePsycopgSyncCursor:
    """Fake sync psycopg cursor supporting executemany, fetchone, and fetchall."""

    def __init__(self, executed: list[tuple[str, Any]], sql: str = "", params: tuple[Any, ...] = ()) -> None:
        self._executed = executed
        self._sql = sql
        self._params = params

    def __enter__(self) -> "_FakePsycopgSyncCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def executemany(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        self._executed.append((sql, len(rows)))

    def fetchone(self) -> tuple[int, int]:
        row_id = int(self._params[0]) if self._params else 1
        return (row_id, 77)

    def fetchall(self) -> list[tuple[Any, ...]]:
        if "FROM fortune" in self._sql:
            return list(fortune_seed_rows(12))
        min_price, max_price, limit = int(self._params[0]), int(self._params[1]), int(self._params[2])
        return [row for row in item_seed_rows(100) if min_price <= row[3] <= max_price][:limit]


class _FakePsycopgSyncConnection:
    """Fake sync psycopg connection recording executed queries and commits."""

    def __init__(self, executed: list[tuple[str, Any]]) -> None:
        self._executed = executed
        self.commits = 0

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _FakePsycopgSyncCursor:
        self._executed.append((sql, params))
        return _FakePsycopgSyncCursor(self._executed, sql=sql, params=params)

    def cursor(self) -> _FakePsycopgSyncCursor:
        return _FakePsycopgSyncCursor(self._executed)

    def commit(self) -> None:
        self.commits += 1


class _FakePsycopgSyncPool:
    """Fake psycopg_pool.ConnectionPool recording conninfo and close calls."""

    def __init__(self, conninfo: str, *, min_size: int, max_size: int, open: bool) -> None:
        self.conninfo = conninfo
        self.min_size = min_size
        self.max_size = max_size
        self.opened = open
        self.closed = False
        self.executed: list[tuple[str, Any]] = []
        self._conn = _FakePsycopgSyncConnection(self.executed)

    def connection(self) -> _FakeSyncContext:
        return _FakeSyncContext(self._conn)

    def close(self) -> None:
        self.closed = True


class _FakePsycopgAsyncCursor:
    """Fake async psycopg cursor supporting executemany, fetchone, and fetchall."""

    def __init__(self, executed: list[tuple[str, Any]], sql: str = "", params: tuple[Any, ...] = ()) -> None:
        self._executed = executed
        self._sql = sql
        self._params = params

    async def __aenter__(self) -> "_FakePsycopgAsyncCursor":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def executemany(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        self._executed.append((sql, len(rows)))

    async def fetchone(self) -> tuple[int, int]:
        row_id = int(self._params[0]) if self._params else 1
        return (row_id, 88)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        if "FROM fortune" in self._sql:
            return list(fortune_seed_rows(12))
        min_price, max_price, limit = int(self._params[0]), int(self._params[1]), int(self._params[2])
        return [row for row in item_seed_rows(100) if min_price <= row[3] <= max_price][:limit]


class _FakePsycopgAsyncConnection:
    """Fake async psycopg connection recording queries and transactions."""

    def __init__(self, executed: list[tuple[str, Any]]) -> None:
        self._executed = executed

    def transaction(self) -> _FakeAsyncContext:
        return _FakeAsyncContext(self)

    def cursor(self) -> _FakePsycopgAsyncCursor:
        return _FakePsycopgAsyncCursor(self._executed)

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _FakePsycopgAsyncCursor:
        self._executed.append((sql, params))
        return _FakePsycopgAsyncCursor(self._executed, sql=sql, params=params)


class _FakePsycopgAsyncPool:
    """Fake psycopg_pool.AsyncConnectionPool recording open(), conninfo, and async close()."""

    def __init__(self, conninfo: str, *, min_size: int, max_size: int, open: bool) -> None:
        self.conninfo = conninfo
        self.min_size = min_size
        self.max_size = max_size
        self.init_open = open
        self.opened = False
        self.closed = False
        self.executed: list[tuple[str, Any]] = []
        self._conn = _FakePsycopgAsyncConnection(self.executed)

    async def open(self) -> None:
        self.opened = True

    def connection(self) -> _FakeAsyncContext:
        return _FakeAsyncContext(self._conn)

    async def close(self) -> None:
        self.closed = True


class _FakeAsyncLease:
    """Fake broker lease handle supporting coordinate extraction and async release."""

    def __init__(self, *, slot_index: int = 0, generation: int = 1) -> None:
        self.slot_index = slot_index
        self.generation = generation
        self.quarantined = False
        self.released = False

    async def release(self) -> None:
        self.released = True


class _FakeAsyncBrokerTransport:
    """Fake AsyncBrokerLeaseSource recording lease lifecycle and async close calls."""

    def __init__(self) -> None:
        self.closed = False
        self.leases: list[_FakeAsyncLease] = []

    async def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> _FakeAsyncLease:
        _ = bind_key, worker_id
        lease = _FakeAsyncLease()
        self.leases.append(lease)
        return lease

    async def quarantine(self, lease: Any, /) -> None:
        _ = lease

    async def close(self) -> None:
        self.closed = True


class _FakeUpstreamSqlspecConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Fake SQLSpec upstream adapter config tracking connection_config, SQL, and pool teardown."""

    def __init__(self, *, connection_config: dict[str, Any]) -> None:
        style = ParameterStyle.NUMERIC if "dsn" in connection_config else ParameterStyle.POSITIONAL_PYFORMAT
        stmt_cfg = StatementConfig(
            parameter_config=ParameterStyleConfig(
                default_parameter_style=style,
                supported_parameter_styles={style},
                default_execution_parameter_style=style,
                supported_execution_parameter_styles={style},
            )
        )
        super().__init__(connection_config=connection_config, statement_config=stmt_cfg)
        self.pool_closed = False
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    async def _create_pool(self) -> None:
        return None

    async def _close_pool(self) -> None:
        self.pool_closed = True

    @contextlib.asynccontextmanager
    async def provide_session(self, *_args: Any, **_kwargs: Any) -> AsyncIterator[Any]:
        yield SimpleNamespace(execute=self._execute, select_one=self._select_one)

    async def _select_one(self, sql: str, *params: Any) -> dict[str, Any]:
        self.executed.append((sql, params))
        row_id = int(params[0]) if params else 1
        return {"id": row_id, "randomnumber": 42}

    async def _execute(self, sql: str, *params: Any) -> SQLResult:
        self.executed.append((sql, params))
        if sql.startswith("UPDATE world"):
            return SQLResult(statement=SQL(sql), data=[], column_names=[], rows_affected=1)
        if "FROM world" in sql:
            row_id = int(params[0]) if params else 1
            return SQLResult(
                statement=SQL(sql),
                data=[(row_id, 42)],
                column_names=["id", "randomnumber"],
                rows_affected=1,
            )
        if "FROM fortune" in sql:
            rows = list(fortune_seed_rows(12))
            return SQLResult(
                statement=SQL(sql),
                data=rows,
                column_names=["id", "message"],
                rows_affected=len(rows),
            )
        min_price, max_price, limit = int(params[0]), int(params[1]), int(params[2])
        item_rows = [row for row in item_seed_rows(100) if min_price <= row[3] <= max_price][:limit]
        return SQLResult(
            statement=SQL(sql),
            data=item_rows,
            column_names=[
                "id",
                "name",
                "category",
                "price",
                "quantity",
                "active",
                "tags",
                "rating_score",
                "rating_count",
            ],
            rows_affected=len(item_rows),
        )


def test_encode_json_hello_and_render_fortunes_xss_escaping() -> None:
    """Verify dynamic hello JSON encoding, fortune seed counts/chars, ordinal sorting, and XSS escaping."""
    first_hello = encode_json_hello()
    second_hello = encode_json_hello()
    assert first_hello == b'{"message":"Hello, World!"}'
    assert second_hello == b'{"message":"Hello, World!"}'
    assert decode_json(first_hello) == {"message": "Hello, World!"}

    twelve = fortune_seed_rows(12)
    two_hundred = fortune_seed_rows(200)
    assert len(twelve) == 12
    assert len(two_hundred) == 200
    assert any("<script>" in msg for _, msg in twelve)
    assert any("フレームワーク" in msg for _, msg in twelve)
    assert any("&" in msg and "'" in msg and '"' in msg for _, msg in two_hundred[12:])

    seed_objs = [FortuneRow(id=row_id, message=msg) for row_id, msg in twelve]
    html_text = render_fortunes_html(seed_objs).decode("utf-8")

    assert "<tr><td>0</td><td>Additional fortune added at request time.</td></tr>" in html_text
    assert "<script>" not in html_text
    assert "</script>" not in html_text
    assert (
        "<tr><td>11</td><td>&lt;script&gt;alert(&quot;This should not be displayed&quot;);&lt;/script&gt;</td></tr>"
        in html_text
    )

    expected_order = sorted([*[msg for _, msg in twelve], "Additional fortune added at request time."])
    positions = [
        html_text.index(
            msg.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace('"', "&quot;")
            .replace("'", "&#x27;")
        )
        for msg in expected_order
    ]
    assert positions == sorted(positions)

    memory_backend = DataBackend(DataBackendConfig(db_backend="memory", storage_backend="memory"))
    try:
        assert len(memory_backend.get_fortunes_sync()) == 12
        assert len(asyncio.run(memory_backend.get_fortunes())) == 12
        sync_items = memory_backend.query_items_sync(min_price=10, max_price=60, limit=50)
        assert sync_items
        assert all(10 <= item.price <= 60 for item in sync_items)
        assert memory_backend.query_items_sync(min_price=80, max_price=10, limit=10) == []
    finally:
        memory_backend.close()


@pytest.mark.parametrize(
    ("raw_dsn", "expected_dsn"),
    [
        (
            "postgresql://postgres:bench@127.0.0.1:5432/bench?shm_broker=true",
            "postgresql://postgres:bench@127.0.0.1:5432/bench",
        ),
        (
            "postgresql://postgres:bench@127.0.0.1:5432/bench?SHM_BROKER=1",
            "postgresql://postgres:bench@127.0.0.1:5432/bench",
        ),
        (
            "postgresql://postgres:bench@127.0.0.1:5432/bench?sslmode=disable&shm_broker=true&application_name=vtb",
            "postgresql://postgres:bench@127.0.0.1:5432/bench?sslmode=disable&application_name=vtb",
        ),
        (
            "postgresql://postgres:bench@127.0.0.1:5432/bench?shm_broker=true&sslmode=require",
            "postgresql://postgres:bench@127.0.0.1:5432/bench?sslmode=require",
        ),
        (
            "postgresql://postgres:bench@127.0.0.1:5432/bench?sslmode=disable",
            "postgresql://postgres:bench@127.0.0.1:5432/bench?sslmode=disable",
        ),
        (
            "  postgresql://postgres:bench@127.0.0.1:5432/bench  ",
            "postgresql://postgres:bench@127.0.0.1:5432/bench",
        ),
        ("", ""),
    ],
)
def test_strip_shm_broker_dsn_cases(raw_dsn: str, expected_dsn: str) -> None:
    """Verify strip_shm_broker_dsn removes shm_broker across single, multi, and absent query params."""
    assert strip_shm_broker_dsn(raw_dsn) == expected_dsn


@pytest.mark.parametrize(
    ("adapter", "flavor", "expected_cls"),
    [
        ("native", "vertebra", SQLiteWorldDriver),
        ("stdlib", "upstream", Sqlite3WorldDriver),
        ("sqlspec", "vertebra", SQLSpecWorldDriver),
        ("sqlspec", "upstream", SQLSpecWorldDriver),
        ("advanced_alchemy", "vertebra", AdvancedAlchemyWorldDriver),
        ("advanced_alchemy", "upstream", AdvancedAlchemyWorldDriver),
    ],
)
def test_sqlite_native_stdlib_and_orm_fortunes_and_items(
    adapter: str,
    flavor: str,
    expected_cls: type[Any],
    tmp_path: Path,
) -> None:
    """Verify SQLite native, stdlib, SQLSpec, and Advanced Alchemy fortune and 9-column items parity."""
    db_file = tmp_path / f"{adapter}-{flavor}.sqlite3"
    cfg = DataBackendConfig(
        db_backend="sqlite",
        db_adapter=adapter,
        db_adapter_flavor=flavor,
        db_dsn=str(db_file),
        broker_mode="per_worker",
    )
    driver = build_world_driver(cfg, pool_size=2)
    assert type(driver) is expected_cls

    def _assert_items(items: list[AsyncDbItem]) -> None:
        assert items
        assert [item.id for item in items] == sorted(item.id for item in items)
        for item in items:
            assert isinstance(item, AsyncDbItem)
            assert 15 <= item.price <= 75
            assert isinstance(item.tags, list)
            assert len(item.tags) == 3
            assert all(isinstance(tag, str) for tag in item.tags)
            assert isinstance(item.rating, AsyncDbRating)
            assert 3.0 <= item.rating.score <= 5.0
            assert item.rating.count >= 10

    async def _run() -> None:
        try:
            sync_fortunes = driver.fetch_fortunes_sync()
            async_fortunes = await driver.fetch_fortunes_async()
            assert len(sync_fortunes) == 12
            assert len(async_fortunes) == 12
            assert any("<script>" in row.message for row in sync_fortunes)
            assert {row.id: row.message for row in async_fortunes} == dict(fortune_seed_rows(12))

            sync_items = driver.query_items_sync(15, 75, 50)
            async_items = await driver.query_items_async(15, 75, 50)
            _assert_items(sync_items)
            assert async_items == sync_items

            assert len(driver.query_items_sync(1, 200, 99)) == 50
            assert len(await driver.query_items_async(1, 200, 99)) == 50
            assert len(driver.query_items_sync(1, 200, 0)) == 1
            assert len(await driver.query_items_async(1, 200, 0)) == 1
            assert driver.query_items_sync(100, 10, 10) == []
            assert await driver.query_items_async(100, 10, 10) == []
        finally:
            await driver.aclose()

    asyncio.run(_run())


def test_build_world_driver_asyncpg_and_psycopg_with_fake_pools(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify build_world_driver routes asyncpg/psycopg, strips shm_broker, and runs queries on fake pools."""
    created_asyncpg_pools: list[_FakeAsyncpgPool] = []
    created_psycopg_sync_pools: list[_FakePsycopgSyncPool] = []
    created_psycopg_async_pools: list[_FakePsycopgAsyncPool] = []

    async def _fake_create_pool(dsn: str, *, min_size: int, max_size: int) -> _FakeAsyncpgPool:
        pool = _FakeAsyncpgPool(dsn, min_size=min_size, max_size=max_size)
        created_asyncpg_pools.append(pool)
        return pool

    def _fake_sync_pool(conninfo: str, *, min_size: int, max_size: int, open: bool) -> _FakePsycopgSyncPool:
        pool = _FakePsycopgSyncPool(conninfo, min_size=min_size, max_size=max_size, open=open)
        created_psycopg_sync_pools.append(pool)
        return pool

    def _fake_async_pool(conninfo: str, *, min_size: int, max_size: int, open: bool) -> _FakePsycopgAsyncPool:
        pool = _FakePsycopgAsyncPool(conninfo, min_size=min_size, max_size=max_size, open=open)
        created_psycopg_async_pools.append(pool)
        return pool

    fake_modules: dict[str, Any] = {
        "asyncpg": SimpleNamespace(create_pool=_fake_create_pool),
        "psycopg": SimpleNamespace(),
        "psycopg_pool": SimpleNamespace(ConnectionPool=_fake_sync_pool, AsyncConnectionPool=_fake_async_pool),
    }
    monkeypatch.setattr(
        db_postgres,
        "import_optional",
        lambda name: fake_modules.get(name, real_import_optional(name)),
    )

    raw_dsn = "postgresql://postgres:bench@127.0.0.1:5432/bench?shm_broker=true&sslmode=disable"
    expected_dsn = "postgresql://postgres:bench@127.0.0.1:5432/bench?sslmode=disable"

    asyncpg_driver = build_world_driver(
        DataBackendConfig(db_backend="postgres", db_adapter="asyncpg", db_dsn=raw_dsn, broker_mode="shm_broker"),
        pool_size=3,
    )
    psycopg_driver = build_world_driver(
        DataBackendConfig(db_backend="postgres", db_adapter="psycopg", db_dsn=raw_dsn, broker_mode="shm_broker"),
        pool_size=4,
    )
    assert isinstance(asyncpg_driver, AsyncpgWorldDriver)
    assert isinstance(psycopg_driver, PsycopgAsyncWorldDriver)
    assert asyncpg_driver.dsn == expected_dsn
    assert psycopg_driver.dsn == expected_dsn

    with pytest.raises(RuntimeError, match="async-only"):
        asyncpg_driver.fetch_world_sync(1)
    with pytest.raises(RuntimeError, match="async-only"):
        asyncpg_driver.fetch_fortunes_sync()
    with pytest.raises(RuntimeError, match="async-only"):
        asyncpg_driver.query_items_sync(1, 50, 10)

    async def _run() -> None:
        try:
            assert await asyncpg_driver.fetch_world_async(5) == WorldRow(id=5, randomNumber=42)
            assert await asyncpg_driver.fetch_worlds_async([2, 4]) == [
                WorldRow(id=2, randomNumber=42),
                WorldRow(id=4, randomNumber=42),
            ]
            assert await asyncpg_driver.update_worlds_async([(3, 99)]) == [WorldRow(id=3, randomNumber=99)]
            assert len(await asyncpg_driver.fetch_fortunes_async()) == 12
            items_asyncpg = await asyncpg_driver.query_items_async(10, 60, 99)
            assert len(items_asyncpg) <= 50
            assert all(10 <= item.price <= 60 for item in items_asyncpg)
            assert await asyncpg_driver.query_items_async(60, 10, 10) == []

            assert psycopg_driver.fetch_world_sync(7) == WorldRow(id=7, randomNumber=77)
            assert len(psycopg_driver.fetch_worlds_sync([1, 2])) == 2
            assert psycopg_driver.update_worlds_sync([(1, 15)]) == [WorldRow(id=1, randomNumber=15)]
            assert len(psycopg_driver.fetch_fortunes_sync()) == 12
            assert len(psycopg_driver.query_items_sync(1, 200, 99)) == 50
            assert psycopg_driver.query_items_sync(200, 1, 10) == []

            assert await psycopg_driver.fetch_world_async(8) == WorldRow(id=8, randomNumber=88)
            assert len(await psycopg_driver.fetch_worlds_async([1, 3])) == 2
            assert await psycopg_driver.update_worlds_async([(2, 55)]) == [WorldRow(id=2, randomNumber=55)]
            assert len(await psycopg_driver.fetch_fortunes_async()) == 12
            assert len(await psycopg_driver.query_items_async(1, 200, 99)) == 50
            assert await psycopg_driver.query_items_async(200, 1, 10) == []
        finally:
            await asyncpg_driver.aclose()
            await psycopg_driver.aclose()

    asyncio.run(_run())

    assert len(created_asyncpg_pools) == 1
    assert created_asyncpg_pools[0].dsn == expected_dsn
    assert created_asyncpg_pools[0].max_size == 3
    assert created_asyncpg_pools[0].closed is True

    assert len(created_psycopg_sync_pools) == 1
    assert created_psycopg_sync_pools[0].conninfo == expected_dsn
    assert created_psycopg_sync_pools[0].closed is True

    assert len(created_psycopg_async_pools) == 1
    assert created_psycopg_async_pools[0].conninfo == expected_dsn
    assert created_psycopg_async_pools[0].init_open is False
    assert created_psycopg_async_pools[0].opened is True
    assert created_psycopg_async_pools[0].closed is True


@pytest.mark.parametrize(
    ("flavor", "conn_key", "expected_placeholder"),
    [
        ("upstream_asyncpg", "dsn", "$1"),
        ("upstream_psycopg", "conninfo", "%s"),
    ],
)
def test_sqlspec_world_driver_shm_proxy_asyncpg_and_psycopg(
    flavor: str,
    conn_key: str,
    expected_placeholder: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SQLSpecWorldDriver wraps upstream_asyncpg/upstream_psycopg in ProxyAsyncConfig under shm_broker."""
    assert flavor in VALID_DB_ADAPTER_FLAVORS
    raw_dsn = "postgresql://postgres:bench@127.0.0.1:5432/bench?shm_broker=true&sslmode=disable"
    clean_dsn = "postgresql://postgres:bench@127.0.0.1:5432/bench?sslmode=disable"

    cfg = load_backend_config(
        {
            "VTB_BENCH_DB_BACKEND": "postgres",
            "VTB_BENCH_DB_ADAPTER": "sqlspec",
            "VTB_BENCH_DB_ADAPTER_FLAVOR": flavor,
            "VTB_BENCH_DB_DSN": raw_dsn,
            "VTB_BENCH_BROKER_MODE": "shm_broker",
        }
    )
    assert cfg.db_adapter_flavor == flavor

    created_upstream: list[_FakeUpstreamSqlspecConfig] = []
    created_brokers: list[_FakeAsyncBrokerTransport] = []

    def _make_upstream(*, connection_config: dict[str, Any]) -> _FakeUpstreamSqlspecConfig:
        inst = _FakeUpstreamSqlspecConfig(connection_config=connection_config)
        created_upstream.append(inst)
        return inst

    fake_modules: dict[str, Any] = {
        "asyncpg": SimpleNamespace(),
        "psycopg": SimpleNamespace(),
        "psycopg_pool": SimpleNamespace(),
        "sqlspec.adapters.asyncpg": SimpleNamespace(AsyncpgConfig=_make_upstream),
        "sqlspec.adapters.psycopg": SimpleNamespace(
            PsycopgAsyncConfig=_make_upstream, PsycopgSyncConfig=_make_upstream
        ),
    }
    monkeypatch.setattr(
        "tools.benchmarks.apps._db_orm_drivers.import_optional",
        lambda name: fake_modules.get(name, real_import_optional(name)),
    )

    def _fake_resolve_async_broker(broker_mode: str, *, pool_size: int = 40) -> _FakeAsyncBrokerTransport | None:
        _ = pool_size
        if broker_mode != "shm_broker":
            return None
        broker = _FakeAsyncBrokerTransport()
        created_brokers.append(broker)
        return broker

    async def _noop_seed_async(_dsn: str) -> None:
        return None

    monkeypatch.setattr(
        "tools.benchmarks.apps._db_orm_drivers.resolve_async_broker_transport", _fake_resolve_async_broker
    )
    monkeypatch.setattr("tools.benchmarks.apps._db_orm_drivers.seed_postgres_world_async", _noop_seed_async)

    real_proxy_cls = sqlspec_plugin.ProxyAsyncConfig
    created_proxies: list[ProxyAsyncConfig[Any]] = []
    provider_closed = False
    real_provider_close = SQLSpecAsyncProvider.close

    def _spy_proxy_async_config(*args: Any, **kwargs: Any) -> ProxyAsyncConfig[Any]:
        proxy = real_proxy_cls(*args, **kwargs)
        created_proxies.append(proxy)
        return proxy

    async def _spy_provider_close(self: SQLSpecAsyncProvider) -> None:
        nonlocal provider_closed
        await real_provider_close(self)
        provider_closed = True

    monkeypatch.setattr(sqlspec_plugin, "ProxyAsyncConfig", _spy_proxy_async_config)
    monkeypatch.setattr(SQLSpecAsyncProvider, "close", _spy_provider_close)

    backend = DataBackend(cfg)

    async def _run() -> None:
        try:
            world = await backend.get_world()
            fortunes = await backend.get_fortunes()
            items = await backend.query_items(min_price=10, max_price=50, limit=5)

            assert type(world) is WorldRow
            assert 1 <= world.id <= 10_000
            assert world.randomNumber == 42
            assert len(fortunes) == 12
            assert all(type(row) is FortuneRow for row in fortunes)
            assert 1 <= len(items) <= 5
            assert all(type(item) is AsyncDbItem for item in items)
            assert all(10 <= item.price <= 50 for item in items)

            assert len(created_proxies) == 1
            proxy_cfg = created_proxies[0]
            assert isinstance(proxy_cfg, real_proxy_cls)
            assert len(created_upstream) == 1
            assert created_upstream[0].connection_config[conn_key] == clean_dsn
            assert "shm_broker" not in created_upstream[0].connection_config[conn_key]
            assert len(created_brokers) == 1
            assert proxy_cfg.broker is created_brokers[0]
            assert isinstance(proxy_cfg.provider, SQLSpecAsyncProvider)
            assert any(expected_placeholder in sql for sql, _ in created_upstream[0].executed)
        finally:
            await backend.aclose()

    asyncio.run(_run())

    assert provider_closed is True
    assert created_upstream[0].pool_closed is True
    assert created_brokers[0].closed is True
    assert created_brokers[0].leases
    assert all(lease.released is True for lease in created_brokers[0].leases)


@pytest.mark.parametrize(
    ("adapter", "flavor", "missing_module"),
    [
        ("asyncpg", "upstream", "asyncpg"),
        ("psycopg", "upstream", "psycopg_pool"),
        ("sqlspec", "upstream_asyncpg", "asyncpg"),
        ("sqlspec", "upstream_psycopg", "psycopg_pool"),
        ("advanced_alchemy", "upstream_asyncpg", "asyncpg"),
        ("advanced_alchemy", "upstream_psycopg", "psycopg"),
    ],
)
def test_missing_optional_postgres_driver_error_hint(
    adapter: str,
    flavor: str,
    missing_module: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify missing optional PostgreSQL driver errors surface POSTGRES_BENCH_INSTALL_HINT."""
    stub_pg_modules = {"asyncpg", "psycopg", "psycopg_pool"}

    def _selective_import(name: str) -> Any:
        if name == missing_module:
            return None
        if name in stub_pg_modules:
            return SimpleNamespace()
        return real_import_optional(name)

    monkeypatch.setattr(db_postgres, "import_optional", _selective_import)
    monkeypatch.setattr("tools.benchmarks.apps._db_orm_drivers.import_optional", _selective_import)

    driver = build_world_driver(
        DataBackendConfig(
            db_backend="postgres",
            db_adapter=adapter,
            db_adapter_flavor=flavor,
            db_dsn="postgresql://postgres:bench@127.0.0.1:5432/bench",
            broker_mode="per_worker",
        ),
        pool_size=2,
    )

    async def _run() -> None:
        try:
            with pytest.raises(RuntimeError, match=POSTGRES_BENCH_INSTALL_HINT):
                await driver.fetch_world_async(1)
        finally:
            await driver.aclose()

    asyncio.run(_run())


@pytest.mark.parametrize(
    ("raw_tags", "expected"),
    [
        (["electronics", "new"], ["electronics", "new"]),
        (("books", "sale"), ["books", "sale"]),
        ('["home", "eco"]', ["home", "eco"]),
        (b'["sports", "pro"]', ["sports", "pro"]),
        (memoryview(b'["tools", "compact"]'), ["tools", "compact"]),
        (msgspec.Raw(b'["featured", "bundle"]'), ["featured", "bundle"]),
        ("", []),
        (None, []),
    ],
)
def test_parse_item_tags_normalizes_json_and_raw_variants(raw_tags: object, expected: list[str]) -> None:
    """Verify parse_item_tags handles lists, tuples, JSON strings, bytes, memoryview, msgspec.Raw, and blanks."""
    assert parse_item_tags(raw_tags) == expected


@pytest.mark.parametrize(
    ("dialect_factory", "expected_ddl"),
    [
        (sa_sqlite.dialect, "TEXT"),
        (sa_postgresql.asyncpg.dialect, "JSONB"),
        (sa_postgresql.psycopg.dialect, "JSONB"),
        (SyncPostgreSQLDialect, "JSONB"),
        (AsyncPostgreSQLDialect, "JSONB"),
    ],
)
def test_advanced_alchemy_item_tags_column_dialect_ddl_and_processors(
    dialect_factory: Any,
    expected_ddl: str,
) -> None:
    """Verify ItemModel.tags compiles to TEXT on SQLite and JSONB on PostgreSQL and handles list/str values."""
    aa_types = _get_aa_types()
    col_type = aa_types.item_model_cls.__table__.c.tags.type
    dialect = dialect_factory()
    assert col_type.compile(dialect=dialect) == expected_ddl
    result_proc = col_type.result_processor(dialect, None)
    bind_proc = col_type.bind_processor(dialect)
    assert result_proc is not None
    assert bind_proc is not None
    assert result_proc('["alpha", "beta"]') == ["alpha", "beta"]
    assert result_proc(["alpha", "beta"]) == ["alpha", "beta"]
    assert result_proc(msgspec.Raw(b'["alpha", "beta"]')) == ["alpha", "beta"]
    assert bind_proc(["alpha", "beta"]) == '["alpha","beta"]'
    assert bind_proc('["alpha","beta"]') == '["alpha","beta"]'
    assert isinstance(sa.JSON(), sa.types.TypeEngine)


def test_broker_host_hook_exports_max_overflow_and_shm_name(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify BrokerHostHook exports VERTEBRA_BROKER_SHM_NAME and VERTEBRA_BROKER_MAX_OVERFLOW with legacy keys."""

    class _FakeBrokerHost:
        def start(self) -> None:
            return None

        def stop(self) -> None:
            return None

    socket_file = tmp_path / "broker.sock"
    config = BrokerHookConfig(
        shm_name="vtb_unit_broker",
        pool_size=24,
        max_overflow=0,
        socket_path=str(socket_file),
        attach_secret="test-token-placeholder",
        shm_dir=str(tmp_path),
    )
    hook = BrokerHostHook(config, host_factory=lambda _cfg: _FakeBrokerHost())
    env = hook.pre_start()
    try:
        assert env == {
            "VERTEBRA_BROKER_SHM": "vtb_unit_broker",
            "VERTEBRA_BROKER_SHM_NAME": "/vtb_unit_broker",
            "VERTEBRA_BROKER_POOL_SIZE": "24",
            "VERTEBRA_BROKER_MAX_OVERFLOW": "0",
            "VERTEBRA_BROKER_SOCKET": str(socket_file),
            "VERTEBRA_BROKER_SECRET": "test-token-placeholder",
        }
    finally:
        hook.post_stop()

    monkeypatch.delenv("VERTEBRA_BROKER_SHM", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_NAME", "/vtb_name_only")
    monkeypatch.setenv("VERTEBRA_BROKER_MAX_OVERFLOW", "0")
    captured: list[Any] = []

    class _FakeTransport:
        def __init__(self, broker_cfg: Any = None, *, native: Any = None) -> None:
            captured.append((broker_cfg, native))

    monkeypatch.setattr(db_core, "SyncBrokerTransport", _FakeTransport)
    monkeypatch.setattr(db_core, "AsyncBrokerTransport", _FakeTransport)
    assert resolve_sync_broker_transport("shm_broker", pool_size=12) is not None
    assert resolve_async_broker_transport("shm_broker", pool_size=12) is not None
    assert len(captured) == 2
    assert captured[0][0].shm_name == "/vtb_name_only"
    assert captured[0][0].max_overflow == 0
    assert captured[1][0].shm_name == "/vtb_name_only"
    assert captured[1][0].max_overflow == 0

    captured.clear()
    monkeypatch.setattr(db_core, "LeaseBroker", SimpleNamespace(probe_owner_pid=lambda _name: os.getpid()))
    sentinel_broker = object()
    monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls, **_kw: sentinel_broker))
    assert resolve_sync_broker_transport("shm_broker", pool_size=40) is not None
    assert resolve_async_broker_transport("shm_broker", pool_size=40) is not None
    assert captured == [(None, sentinel_broker), (None, sentinel_broker)]


def test_world_drivers_close_owned_broker_transports(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PostgresWorldDriver.aclose() and SQLSpecWorldDriver.close() release broker transports they created."""
    closed_events: list[str] = []

    class _FakeSyncBroker:
        def close(self) -> None:
            closed_events.append("sync.close")

    class _FakeAsyncBroker:
        async def aclose(self) -> None:
            closed_events.append("async.aclose")

    pg_driver = PostgresWorldDriver(
        DataBackendConfig(
            db_backend="postgres",
            db_dsn="postgresql://postgres:bench@127.0.0.1:5432/bench",
            broker_mode="per_worker",
        ),
        pool_size=2,
    )
    pg_driver.broker = cast("Any", _FakeSyncBroker())
    pg_driver.async_broker = cast("Any", _FakeAsyncBroker())

    asyncio.run(pg_driver.aclose())
    assert closed_events == ["async.aclose", "sync.close"]
    assert pg_driver.broker is None
    assert pg_driver.async_broker is None

    closed_events.clear()

    class _FakePostgresSyncConfig:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        def close_pool(self) -> None:
            closed_events.append("cfg.close_pool")

    fake_modules: dict[str, Any] = {
        "vertebra.extensions.sqlspec.adapters.postgres": SimpleNamespace(PostgresSyncConfig=_FakePostgresSyncConfig),
    }
    monkeypatch.setattr(
        "tools.benchmarks.apps._db_orm_drivers.import_optional",
        lambda name: fake_modules.get(name, real_import_optional(name)),
    )
    monkeypatch.setattr(
        "tools.benchmarks.apps._db_orm_drivers.resolve_benchmark_broker",
        lambda _mode, pool_size=40: _FakeSyncBroker(),
    )
    monkeypatch.setattr("tools.benchmarks.apps._db_orm_drivers.seed_postgres_world_sync", lambda _dsn: None)

    sqlspec_driver = SQLSpecWorldDriver(
        DataBackendConfig(
            db_backend="postgres",
            db_adapter="sqlspec",
            db_adapter_flavor="vertebra",
            db_dsn="postgresql://postgres:bench@127.0.0.1:5432/bench",
            broker_mode="shm_broker",
        ),
        pool_size=2,
    )
    _ = sqlspec_driver._ensure_sync_cfg()
    sqlspec_driver.close()
    assert closed_events == ["cfg.close_pool", "sync.close"]


def test_sqlspec_world_driver_direct_passes_positional_bind_values(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify direct SQLSpecWorldDriver calls unpack bind values positionally instead of wrapping in a tuple."""
    created_upstream: list[_FakeUpstreamSqlspecConfig] = []

    def _make_upstream(*, connection_config: dict[str, Any]) -> _FakeUpstreamSqlspecConfig:
        inst = _FakeUpstreamSqlspecConfig(connection_config=connection_config)
        created_upstream.append(inst)
        return inst

    fake_modules: dict[str, Any] = {
        "asyncpg": SimpleNamespace(),
        "sqlspec.adapters.asyncpg": SimpleNamespace(AsyncpgConfig=_make_upstream),
    }
    monkeypatch.setattr(
        "tools.benchmarks.apps._db_orm_drivers.import_optional",
        lambda name: fake_modules.get(name, real_import_optional(name)),
    )

    async def _noop_seed_async(_dsn: str) -> None:
        return None

    monkeypatch.setattr("tools.benchmarks.apps._db_orm_drivers.seed_postgres_world_async", _noop_seed_async)

    driver = SQLSpecWorldDriver(
        DataBackendConfig(
            db_backend="postgres",
            db_adapter="sqlspec",
            db_adapter_flavor="upstream_asyncpg",
            db_dsn="postgresql://postgres:bench@127.0.0.1:5432/bench",
            broker_mode="per_worker",
        ),
        pool_size=2,
    )

    async def _run() -> None:
        try:
            assert await driver.fetch_world_async(7) == WorldRow(id=7, randomNumber=42)
            assert await driver.update_worlds_async([(3, 99)]) == [WorldRow(id=3, randomNumber=99)]
        finally:
            await driver.aclose()

    asyncio.run(_run())
    assert created_upstream[0].executed == [
        ("SELECT id, randomnumber FROM world WHERE id = $1", (7,)),
        ("SELECT id, randomnumber FROM world WHERE id = $1", (3,)),
        ("UPDATE world SET randomnumber = $1 WHERE id = $2", (99, 3)),
    ]


def test_data_apps_invoke_backend_aclose_on_shutdown() -> None:
    """Verify native, ASGI, and Vertebra ASGI data apps call backend.aclose() on shutdown."""
    closed: list[str] = []

    class _TrackingBackend(DataBackend):
        def __init__(self, label: str) -> None:
            super().__init__(DataBackendConfig(db_backend="memory", storage_backend="memory"))
            self._label = label

        async def aclose(self) -> None:
            closed.append(self._label)
            await super().aclose()

    async def _run() -> None:
        native_app = create_native_data_app(_TrackingBackend("native"))
        await native_app.startup()
        await native_app.shutdown()

        vtb_asgi_app = create_vertebra_asgi_app(_TrackingBackend("vertebra_asgi"))
        await vtb_asgi_app.startup()
        await vtb_asgi_app.shutdown()

        asgi_app = create_asgi_data_app(_TrackingBackend("raw_asgi"))
        events = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])
        sent: list[dict[str, Any]] = []

        async def _receive() -> dict[str, Any]:
            return next(events)

        async def _send(message: dict[str, Any]) -> None:
            sent.append(message)

        await asgi_app({"type": "lifespan"}, _receive, _send)
        assert sent == [
            {"type": "lifespan.startup.complete"},
            {"type": "lifespan.shutdown.complete"},
        ]

    asyncio.run(_run())
    assert closed == ["native", "vertebra_asgi", "raw_asgi"]


def test_orm_drivers_aclose_isolates_handle_failures() -> None:
    """Verify SQLSpecWorldDriver and AdvancedAlchemyWorldDriver close remaining handles when one raises."""

    class _LoopKey:
        pass

    sqlspec_events: list[str] = []

    class _FailingProvider:
        async def close(self) -> None:
            sqlspec_events.append("cfg1.provider")
            msg = "provider close failed"
            raise RuntimeError(msg)

    class _OkProvider:
        async def close(self) -> None:
            sqlspec_events.append("cfg2.provider")

    class _TrackingCfg:
        def __init__(self, label: str, provider: Any) -> None:
            self._label = label
            self.provider = provider

        async def close_pool(self) -> None:
            sqlspec_events.append(f"{self._label}.close_pool")

    class _TrackingBroker:
        def __init__(self, events: list[str], label: str, *, fail: bool = False) -> None:
            self._events = events
            self._label = label
            self._fail = fail

        async def aclose(self) -> None:
            self._events.append(self._label)
            if self._fail:
                msg = f"{self._label} failed"
                raise RuntimeError(msg)

    sqlspec_driver = SQLSpecWorldDriver(
        DataBackendConfig(
            db_backend="sqlite",
            db_adapter="sqlspec",
            db_adapter_flavor="vertebra",
            db_dsn=":memory:",
            broker_mode="per_worker",
        ),
        pool_size=1,
    )
    loop_a = _LoopKey()
    loop_b = _LoopKey()
    sqlspec_driver._async_cfgs[cast("Any", loop_a)] = _TrackingCfg("cfg1", _FailingProvider())
    sqlspec_driver._async_cfgs[cast("Any", loop_b)] = _TrackingCfg("cfg2", _OkProvider())
    sqlspec_driver._async_brokers.extend(
        [
            _TrackingBroker(sqlspec_events, "broker1", fail=True),
            _TrackingBroker(sqlspec_events, "broker2"),
        ]
    )

    with pytest.raises(RuntimeError, match="provider close failed"):
        asyncio.run(sqlspec_driver.aclose())
    assert sqlspec_events == [
        "cfg1.provider",
        "cfg1.close_pool",
        "cfg2.provider",
        "cfg2.close_pool",
        "broker1",
        "broker2",
    ]

    aa_events: list[str] = []

    class _TrackingEngine:
        def __init__(self, label: str, *, fail: bool = False) -> None:
            self._label = label
            self._fail = fail

        async def dispose(self) -> None:
            aa_events.append(self._label)
            if self._fail:
                msg = f"{self._label} failed"
                raise RuntimeError(msg)

    aa_driver = AdvancedAlchemyWorldDriver(
        DataBackendConfig(
            db_backend="sqlite",
            db_adapter="advanced_alchemy",
            db_adapter_flavor="vertebra",
            db_dsn=":memory:",
            broker_mode="per_worker",
        ),
        pool_size=1,
    )
    aa_loop_a = _LoopKey()
    aa_loop_b = _LoopKey()
    aa_driver._async_engines[cast("Any", aa_loop_a)] = (_TrackingEngine("engine1", fail=True), None)
    aa_driver._async_engines[cast("Any", aa_loop_b)] = (_TrackingEngine("engine2"), None)
    aa_driver._async_brokers.extend(
        [
            _TrackingBroker(aa_events, "broker1", fail=True),
            _TrackingBroker(aa_events, "broker2"),
        ]
    )

    with pytest.raises(RuntimeError, match="engine1 failed"):
        asyncio.run(aa_driver.aclose())
    assert aa_events == ["engine1", "engine2", "broker1", "broker2"]
