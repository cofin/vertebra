"""Live comparative PostgreSQL driver benchmark suite gated behind `postgres_benchmark`."""

import math
import os

import pytest
from tools.benchmarks.apps._data_backend import (
    WORLD_ROW_COUNT,
    AsyncDbItem,
    AsyncDbRating,
    DataBackend,
    DataBackendConfig,
    FortuneRow,
    WorldRow,
)
from tools.benchmarks.postgres import SCHEMA_VERSION, capture_live_report, format_report_bytes, parse_report_bytes

from vertebra.db.adapters.postgres import PostgreSQLConfig
from vertebra.db.registry import DatabaseRegistry
from vertebra.utils.module_loader import import_optional

_BENCH_ENV = "VERTEBRA_BENCHMARK_POSTGRES"
_DSN_ENV = "VERTEBRA_CONFORMANCE_POSTGRES_DSN"
_DOCKER_ENV = "VERTEBRA_CONFORMANCE_DOCKER"


def _resolve_benchmark_dsn() -> str:
    if os.environ.get(_BENCH_ENV) != "1":
        pytest.skip(f"PostgreSQL comparative benchmarks require {_BENCH_ENV}=1")
    dsn = os.environ.get(_DSN_ENV, "").strip()
    if not dsn:
        pytest.skip(f"PostgreSQL comparative benchmarks require {_DSN_ENV}")
    return dsn


def _require_modules(modules: tuple[str, ...]) -> None:
    missing = [name for name in modules if import_optional(name) is None]
    if missing:
        pytest.skip(f"Missing optional PostgreSQL benchmark dependencies: {', '.join(missing)}")


async def _assert_live_backend_roundtrip(backend: DataBackend) -> None:
    world = await backend.get_world()
    assert type(world) is WorldRow
    assert 1 <= world.id <= WORLD_ROW_COUNT
    assert 1 <= world.randomNumber <= WORLD_ROW_COUNT

    worlds = await backend.get_worlds(3)
    assert len(worlds) == 3
    assert all(
        type(row) is WorldRow and 1 <= row.id <= WORLD_ROW_COUNT and 1 <= row.randomNumber <= WORLD_ROW_COUNT
        for row in worlds
    )

    fortunes = await backend.get_fortunes()
    assert len(fortunes) == 12
    assert all(type(row) is FortuneRow for row in fortunes)
    assert any("<script>" in row.message for row in fortunes)

    updated = await backend.update_worlds(2)
    assert len(updated) == 2
    assert all(
        type(row) is WorldRow and 1 <= row.id <= WORLD_ROW_COUNT and 1 <= row.randomNumber <= WORLD_ROW_COUNT
        for row in updated
    )
    assert backend._driver is not None
    persisted = await backend._driver.fetch_world_async(updated[-1].id)
    assert persisted == updated[-1]

    items = await backend.query_items(min_price=15, max_price=75, limit=10)
    assert items
    assert len(items) <= 10
    assert [item.id for item in items] == sorted(item.id for item in items)
    assert all(
        type(item) is AsyncDbItem
        and 15 <= item.price <= 75
        and len(item.tags) == 3
        and all(isinstance(tag, str) for tag in item.tags)
        and type(item.rating) is AsyncDbRating
        and 3.0 <= item.rating.score <= 5.0
        and item.rating.count >= 10
        for item in items
    )


@pytest.fixture
def pg_ablation_dsn(request: pytest.FixtureRequest) -> str:
    """Resolve a live PostgreSQL DSN from env or the pytest-databases container fixture."""
    dsn = os.environ.get(_DSN_ENV, "").strip()
    if dsn:
        return dsn
    if os.environ.get(_DOCKER_ENV) == "1":
        config: PostgreSQLConfig = request.getfixturevalue("vtb_postgres_config")
        return config.dsn
    pytest.skip(f"Set {_DSN_ENV} or {_DOCKER_ENV}=1")


@pytest.mark.anyio
@pytest.mark.postgres_benchmark
async def test_postgres_benchmark_live_suite() -> None:
    """Run live `tools.benchmarks.postgres` capture against PostgreSQL when explicitly enabled."""
    dsn = _resolve_benchmark_dsn()
    report = await capture_live_report(dsn, iterations=25, warmup=5, include_external=True)
    assert report.schema_version == SCHEMA_VERSION
    assert parse_report_bytes(format_report_bytes(report)) == report

    recorded_pairs = {(item.case, item.driver) for item in report.cases}
    assert ("point_select_1", "vertebra-sync") in recorded_pairs
    assert ("point_select_1", "vertebra-async") in recorded_pairs
    assert ("pipeline_select_16", "vertebra-async") in recorded_pairs
    assert all(
        item.iterations >= 1
        and math.isfinite(item.median_ms)
        and item.median_ms > 0.0
        and math.isfinite(item.p99_ms)
        and item.p99_ms > 0.0
        and math.isfinite(item.ops_per_sec)
        and item.ops_per_sec > 0.0
        for item in report.cases
    )

    if import_optional("psycopg") is not None:
        assert ("point_select_1", "psycopg-sync") in recorded_pairs
        assert ("point_select_1", "psycopg-async") in recorded_pairs
    if import_optional("asyncpg") is not None:
        assert ("point_select_1", "asyncpg") in recorded_pairs


@pytest.mark.anyio
@pytest.mark.driver_engine("postgres")
@pytest.mark.parametrize(
    ("adapter", "flavor", "broker_mode", "required_modules"),
    [
        pytest.param("native", "vertebra", "per_worker", (), id="native-direct"),
        pytest.param("asyncpg", "upstream", "per_worker", ("asyncpg",), id="asyncpg-direct"),
        pytest.param("psycopg", "upstream", "per_worker", ("psycopg", "psycopg_pool"), id="psycopg-direct"),
        pytest.param(
            "sqlspec",
            "upstream_asyncpg",
            "per_worker",
            ("sqlspec", "asyncpg"),
            id="sqlspec-asyncpg-direct",
        ),
        pytest.param(
            "sqlspec",
            "upstream_asyncpg",
            "shm_broker",
            ("sqlspec", "asyncpg"),
            id="sqlspec-asyncpg-proxy",
        ),
        pytest.param(
            "sqlspec",
            "upstream_psycopg",
            "per_worker",
            ("sqlspec", "psycopg", "psycopg_pool"),
            id="sqlspec-psycopg-direct",
        ),
        pytest.param(
            "sqlspec",
            "upstream_psycopg",
            "shm_broker",
            ("sqlspec", "psycopg", "psycopg_pool"),
            id="sqlspec-psycopg-proxy",
        ),
        pytest.param(
            "advanced_alchemy",
            "vertebra",
            "per_worker",
            ("sqlalchemy", "advanced_alchemy"),
            id="aa-vertebra-direct",
        ),
        pytest.param(
            "advanced_alchemy",
            "upstream_asyncpg",
            "per_worker",
            ("sqlalchemy", "advanced_alchemy", "asyncpg"),
            id="aa-asyncpg-direct",
        ),
        pytest.param(
            "advanced_alchemy",
            "upstream_psycopg",
            "per_worker",
            ("sqlalchemy", "advanced_alchemy", "psycopg"),
            id="aa-psycopg-direct",
        ),
    ],
)
async def test_live_pg_ablation_world_drivers(
    pg_ablation_dsn: str,
    adapter: str,
    flavor: str,
    broker_mode: str,
    required_modules: tuple[str, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise native, asyncpg, psycopg, SQLSpec (direct and proxy), and Advanced Alchemy against live PostgreSQL."""
    _require_modules(required_modules)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_NAME", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    monkeypatch.setattr(DatabaseRegistry, "_DEFAULT_BROKER", None)
    monkeypatch.setattr(DatabaseRegistry, "_DEFAULT_REGISTRY", None)
    backend = DataBackend(
        DataBackendConfig(
            db_backend="postgres",
            db_adapter=adapter,
            db_adapter_flavor=flavor,
            db_dsn=pg_ablation_dsn,
            broker_mode=broker_mode,
            total_pool_budget=2,
        )
    )
    try:
        await _assert_live_backend_roundtrip(backend)
    finally:
        await backend.aclose()
