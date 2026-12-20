"""Unit and SQLite integration tests for SQL backends in ``vertebra.cache``."""

import inspect
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import pytest

from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache._sql import get_sql_dialect
from vertebra.cache.keys import _escape_sql_like, _parse_sql_url, _validate_sql_table
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver

if TYPE_CHECKING:
    from pathlib import Path


def _sqlite_url(mode: str, tmp_path: "Path", *, table: str | None = None) -> str:
    base = "sqlite:///:memory:" if mode == "memory" else f"sqlite:///{tmp_path / 'cache.db'}"
    return f"{base}?table={table}" if table is not None else base


def test_sql_url_parsing_and_table_validation() -> None:
    """SQL URL parsing extracts optional ``table`` parameter and strips it from driver URL."""
    assert _parse_sql_url("sqlite:///:memory:") == ("sqlite:///:memory:", "vtb_cache_entries")
    assert _parse_sql_url("sqlite:///:memory:?table=custom_cache") == ("sqlite:///:memory:", "custom_cache")
    assert _parse_sql_url("postgres://user:pass@localhost:5432/db?sslmode=require&table=app_cache") == (
        "postgres://user:pass@localhost:5432/db?sslmode=require",
        "app_cache",
    )
    assert _parse_sql_url("sqlite:///tmp/cache.db?mode=rwc") == ("sqlite:///tmp/cache.db?mode=rwc", "vtb_cache_entries")
    assert _validate_sql_table("_cache_01") == "_cache_01"


@pytest.mark.parametrize(
    "bad_url",
    [
        "sqlite:///:memory:?table=",
        "sqlite:///:memory:?table=1bad",
        "sqlite:///:memory:?table=bad-name",
        "sqlite:///:memory:?table=foo;drop",
        "sqlite:///:memory:?table=schema.table",
        "sqlite:///:memory:?table=a&table=b",
    ],
)
def test_invalid_sql_table_parameter_raises_value_error(bad_url: str) -> None:
    """Invalid or duplicate ``table`` query parameters raise ``ValueError`` on store construction."""
    with pytest.raises(ValueError):
        SyncCacheStore(bad_url)
    with pytest.raises(ValueError):
        AsyncCacheStore(bad_url)


@pytest.mark.parametrize(
    ("dialect_input", "expected_name", "expected_placeholder", "expected_val_type", "expected_upsert", "expected_esc"),
    [
        ("sqlite", "sqlite", "?", "BLOB", "ON CONFLICT (cache_key)", "ESCAPE '\\'"),
        ("sqlite3", "sqlite", "?", "BLOB", "ON CONFLICT (cache_key)", "ESCAPE '\\'"),
        ("postgres", "postgres", "$1", "BYTEA", "ON CONFLICT (cache_key)", "ESCAPE '\\'"),
        ("postgresql", "postgres", "$1", "BYTEA", "ON CONFLICT (cache_key)", "ESCAPE '\\'"),
        ("duckdb", "duckdb", "?", "BLOB", "ON CONFLICT (cache_key)", "ESCAPE '\\'"),
        ("mysql", "mysql", "?", "LONGBLOB", "ON DUPLICATE KEY UPDATE", "ESCAPE '\\\\'"),
        ("mariadb", "mysql", "?", "LONGBLOB", "ON DUPLICATE KEY UPDATE", "ESCAPE '\\\\'"),
        ("mssql", "mssql", "@P1", "VARBINARY(MAX)", "MERGE INTO", "ESCAPE N'\\'"),
        ("oracle", "oracle", ":1", "BLOB", "MERGE INTO", "ESCAPE '\\'"),
    ],
)
def test_dialect_sql_generation_across_supported_engines(
    dialect_input: str,
    expected_name: str,
    expected_placeholder: str,
    expected_val_type: str,
    expected_upsert: str,
    expected_esc: str,
) -> None:
    """Dialect SQL builders emit proper placeholders, DDL column types, upserts, and LIKE escapes."""
    dialect = get_sql_dialect(dialect_input)
    assert dialect.name == expected_name
    assert dialect.p(1) == expected_placeholder

    ddl = dialect.ddl_statements("vtb_cache", "vtb_cache_capped_meta", "vtb_cache_capped_items")
    assert expected_val_type in ddl[0]
    assert "vtb_cache" in ddl[0]
    assert "vtb_cache_capped_meta" in "\n".join(ddl)
    assert "vtb_cache_capped_items" in "\n".join(ddl)

    upsert_sql = dialect.upsert_entry_sql("vtb_cache")
    assert expected_upsert in upsert_sql
    assert expected_placeholder in upsert_sql

    prefix_sql = dialect.delete_prefix_sql("vtb_cache")
    assert expected_esc in prefix_sql
    assert expected_placeholder in prefix_sql

    select_lock_sql = dialect.select_entry_sql("vtb_cache", for_update=True)
    if expected_name in {"postgres", "mysql", "oracle"}:
        assert "FOR UPDATE" in select_lock_sql
    elif expected_name == "mssql":
        assert "WITH (UPDLOCK, ROWLOCK)" in select_lock_sql
    else:
        assert "FOR UPDATE" not in select_lock_sql


def test_unsupported_sql_dialect_raises_value_error() -> None:
    """Unknown SQL dialect names fail loudly with ``ValueError``."""
    with pytest.raises(ValueError, match="Unsupported SQL cache dialect"):
        get_sql_dialect("cockroach_unknown")


def test_sql_clock_defaults_to_wall_time_and_honors_override() -> None:
    """SQL stores default to ``time.time`` and honor an injected ``_clock`` callable."""
    default_store = SyncCacheStore("sqlite:///:memory:")
    custom_store = SyncCacheStore("sqlite:///:memory:", _clock=lambda: 42.0)
    try:
        assert default_store._clock is time.time
        assert custom_store._clock() == 42.0
    finally:
        default_store.close()
        custom_store.close()


def test_from_sql_driver_signatures_and_invalid_driver_rejection() -> None:
    """``from_sql_driver`` exposes matching sync/async signatures and validates driver dialect."""
    sync_params = list(inspect.signature(SyncCacheStore.from_sql_driver).parameters.values())[1:]
    async_params = list(inspect.signature(AsyncCacheStore.from_sql_driver).parameters.values())[1:]
    assert [(p.name, p.kind, p.default) for p in sync_params] == [(p.name, p.kind, p.default) for p in async_params]

    with pytest.raises(ValueError, match="dialect"):
        SyncCacheStore.from_sql_driver(object())
    with pytest.raises(ValueError, match="dialect"):
        AsyncCacheStore.from_sql_driver(object())


@pytest.mark.parametrize("mode", ["memory", "file"])
def test_sync_sql_crud_batch_and_stats(mode: str, tmp_path: "Path") -> None:
    """Sync SQL cache store supports CRUD, conditional add, batched ops, and live stats."""
    url = _sqlite_url(mode, tmp_path, table="custom_kv")
    store = SyncCacheStore(url, capacity=32)
    try:
        assert store.scheme == "sqlite"
        assert store.get("missing") is None
        assert store.has("missing") is False
        assert store.delete("missing") is False

        store.set("alpha", b"\x00\x01one")
        assert store.has("alpha") is True
        assert store.get("alpha") == b"\x00\x01one"

        assert store.add("alpha", b"two") is False
        assert store.get("alpha") == b"\x00\x01one"
        assert store.add("beta", b"two") is True
        assert store.get("beta") == b"two"

        store.set("alpha", b"updated")
        assert store.get("alpha") == b"updated"

        store.set_many({"gamma": b"three", "delta": b"four"})
        assert store.get_many(["alpha", "gamma", "missing", "alpha"]) == {"alpha": b"updated", "gamma": b"three"}
        assert store.get_many([]) == {}

        assert store.delete("alpha") is True
        assert store.get("alpha") is None
        assert store.delete_many(["beta", "gamma", "beta", "missing"]) == 2
        assert store.delete_many([]) == 0
        assert store.has("delta") is True

        snapshot = store.stats()
        assert snapshot.capacity == 32
        assert snapshot.size == 1
        assert snapshot.hits >= 3
        assert snapshot.misses >= 2
    finally:
        store.close()


@pytest.mark.parametrize("mode", ["memory", "file"])
async def test_async_sql_crud_batch_and_stats(mode: str, tmp_path: "Path") -> None:
    """Async SQL cache store supports CRUD, conditional add, batched ops, and live stats."""
    url = _sqlite_url(mode, tmp_path, table="async_kv")
    store = AsyncCacheStore(url, capacity=32)
    try:
        assert store.scheme == "sqlite"
        assert await store.get("missing") is None
        assert await store.has("missing") is False
        assert await store.delete("missing") is False

        await store.set("alpha", b"one")
        assert await store.has("alpha") is True
        assert await store.get("alpha") == b"one"

        assert await store.add("alpha", b"two") is False
        assert await store.set_if_absent("beta", b"two") is True
        assert await store.get("beta") == b"two"

        await store.set_many({"gamma": b"three", "delta": b"four"})
        assert await store.get_many(["alpha", "gamma", "missing", "alpha"]) == {"alpha": b"one", "gamma": b"three"}
        assert await store.get_many([]) == {}

        assert await store.delete("alpha") is True
        assert await store.delete_many(["beta", "gamma", "missing"]) == 2
        assert await store.delete_many([]) == 0
        assert await store.has("delta") is True

        snapshot = await store.stats()
        assert snapshot.capacity == 32
        assert snapshot.size == 1
        assert snapshot.hits >= 2
        assert snapshot.misses >= 1
    finally:
        await store.aclose()


async def test_from_sql_driver_and_sqlite3_scheme(tmp_path: "Path") -> None:
    """``from_sql_driver`` and ``sqlite3://`` construct working sync and async SQL cache stores."""
    db_file = tmp_path / "shared.db"
    sync_drv = SyncSQLiteDriver(SQLiteConfig.from_url(f"sqlite:///{db_file}"))
    sync_store = SyncCacheStore.from_sql_driver(sync_drv, table="drv_cache", key_prefix="drv:")
    assert sync_store.sql_driver is sync_drv
    assert sync_store.scheme == "sqlite"
    sync_store.set("k", b"v")
    assert sync_store.get("k") == b"v"

    async_drv = AsyncSQLiteDriver(SQLiteConfig.from_url(f"sqlite:///{db_file}"))
    async_store = AsyncCacheStore.from_sql_driver(async_drv, table="drv_cache", key_prefix="drv:")
    assert async_store.sql_driver is async_drv
    assert await async_store.get("k") == b"v"

    sqlite3_store = SyncCacheStore("sqlite3:///:memory:")
    assert sqlite3_store.scheme == "sqlite3"
    sqlite3_store.set("x", b"1")
    assert sqlite3_store.get("x") == b"1"

    sqlite3_store.close()
    await async_store.aclose()
    sync_store.close()


@pytest.mark.parametrize("mode", ["memory", "file"])
async def test_async_from_sync_sql_shares_data_and_survives_aclose(mode: str, tmp_path: "Path") -> None:
    """``AsyncCacheStore.from_sync`` works for both ``:memory:`` and file-backed SQLite stores."""
    url = _sqlite_url(mode, tmp_path, table="sync_async_kv")
    sync_store = SyncCacheStore(url, key_prefix="shared:", capacity=16)
    async_store = AsyncCacheStore.from_sync(sync_store)
    try:
        sync_store.set("from-sync", b"val-1")
        assert await async_store.get("from-sync") == b"val-1"

        await async_store.set("from-async", b"val-2")
        assert sync_store.get("from-async") == b"val-2"

        await async_store.aclose()
        assert sync_store.get("from-sync") == b"val-1"
        assert sync_store.get("from-async") == b"val-2"
    finally:
        sync_store.close()


async def test_sql_ttl_expiration_touch_add_remaining_and_renew(tmp_path: "Path") -> None:
    """TTL expiration, ``add`` on expired keys, ``touch``, ``remaining_ttl``, and ``get_and_renew`` honor fake clock."""
    now = [1000.0]

    def clock() -> float:
        return now[0]

    url = f"sqlite:///{tmp_path / 'ttl.db'}"
    sync_store = SyncCacheStore(url, default_ttl=10.0, _clock=clock, key_prefix="sync:")
    async_store = AsyncCacheStore(url, default_ttl=10.0, _clock=clock, key_prefix="async:")
    try:
        sync_store.set("a", b"val-a")
        sync_store.set("zero", b"z", ttl=0.0)
        sync_store.set("neg", b"n", ttl=-1.0)
        assert sync_store.get("zero") is None
        assert sync_store.get("neg") is None
        assert sync_store.add("nonpos", b"x", ttl=0.0) is True
        assert sync_store.has("nonpos") is False

        now[0] += 6.0
        assert sync_store.has("a") is True
        assert sync_store.get("a") == b"val-a"
        assert sync_store.touch("a", ttl=10.0) is True
        assert sync_store.touch("missing", ttl=5.0) is False

        now[0] += 10.0
        assert sync_store.has("a") is False
        assert sync_store.delete("a") is False
        assert sync_store.touch("a", ttl=5.0) is False
        assert sync_store.get("a") is None
        assert sync_store.stats().expirations >= 1

        assert sync_store.add("reclaim", b"first", ttl=5.0) is True
        assert sync_store.add("reclaim", b"blocked", ttl=5.0) is False
        now[0] += 6.0
        assert sync_store.add("reclaim", b"winner", ttl=5.0) is True
        assert sync_store.get("reclaim") == b"winner"

        await async_store.set("b", b"val-b", ttl=4.0)
        now[0] += 1.5
        assert await async_store.remaining_ttl("b") == pytest.approx(2.5)
        assert await async_store.get_and_renew("b", renew_for=8.0, renew_only_expiring=True) == b"val-b"
        assert await async_store.remaining_ttl("b") == pytest.approx(8.0)

        await async_store.touch("b", ttl=None)
        assert await async_store.remaining_ttl("b") == pytest.approx(10.0)
        assert await async_store.touch("b", ttl=0.0) is True
        assert await async_store.get("b") is None

        perm_store = AsyncCacheStore(url, default_ttl=None, _clock=clock, key_prefix="perm:")
        try:
            await perm_store.set("p", b"forever")
            assert await perm_store.remaining_ttl("p") is None
            assert await perm_store.get_and_renew("p", renew_for=3.0, renew_only_expiring=True) == b"forever"
            assert await perm_store.remaining_ttl("p") is None
        finally:
            await perm_store.aclose()
    finally:
        sync_store.close()
        await async_store.aclose()


async def test_sql_incr_decr_preserves_ttl_and_rejects_non_integer_bytes(tmp_path: "Path") -> None:
    """``incr`` supports positive/negative deltas, preserves TTL, handles expiry, and rejects bad integer bytes."""
    now = [500.0]

    def clock() -> float:
        return now[0]

    sync_store = SyncCacheStore(f"sqlite:///{tmp_path / 'incr.db'}", default_ttl=10.0, _clock=clock, key_prefix="s:")
    async_store = AsyncCacheStore("sqlite:///:memory:", default_ttl=10.0, _clock=clock, key_prefix="a:")
    try:
        assert sync_store.incr("cnt", 3) == 3
        now[0] += 4.0
        assert sync_store.incr("cnt", 2) == 5
        assert sync_store.incr("cnt", -8) == -3
        assert sync_store.get("cnt") == b"-3"

        now[0] += 6.0
        assert sync_store.get("cnt") is None
        assert sync_store.incr("cnt", 7) == 7

        sync_store.set("bad", b"not-int")
        with pytest.raises(ValueError):
            sync_store.incr("bad")

        sync_store.set("bad-under", b"1_000")
        with pytest.raises(ValueError):
            sync_store.incr("bad-under")

        assert await async_store.incr("acnt", 5) == 5
        now[0] += 3.0
        assert await async_store.incr("acnt", -2) == 3
        assert await async_store.remaining_ttl("acnt") == pytest.approx(7.0)
        now[0] += 8.0
        assert await async_store.incr("acnt", 4) == 4
        assert await async_store.remaining_ttl("acnt") == pytest.approx(10.0)

        await async_store.set("abad", b"xyz")
        with pytest.raises(ValueError):
            await async_store.incr("abad")
    finally:
        sync_store.close()
        await async_store.aclose()


def test_sql_incr_is_atomic_across_concurrent_threads(tmp_path: "Path") -> None:
    """Concurrent threads incrementing the same SQL counter never lose updates."""
    url = f"sqlite:///{tmp_path / 'concurrent.db'}"
    stores = [SyncCacheStore(url, key_prefix="race:") for _ in range(4)]
    barrier = threading.Barrier(4, timeout=5.0)
    iterations = 25

    def worker(store: SyncCacheStore) -> None:
        barrier.wait()
        for _ in range(iterations):
            store.incr("counter", 1)

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(worker, store) for store in stores]
            for future in futures:
                future.result(timeout=15.0)
        assert stores[0].get("counter") == str(4 * iterations).encode("utf-8")
    finally:
        for store in stores:
            store.close()


async def test_sql_like_escaping_prefix_deletion_and_namespace_isolation(tmp_path: "Path") -> None:
    r"""``delete_prefix`` escapes ``%``, ``_``, and ``\\`` and ``clear`` isolates ``key_prefix`` namespaces."""
    assert _escape_sql_like(r"a\b%c_d") == r"a\\b\%c\_d"

    url = f"sqlite:///{tmp_path / 'ns.db'}"
    store_a = SyncCacheStore(url, key_prefix="ns_a:")
    store_b = SyncCacheStore(url, key_prefix="ns_b:")
    async_b = AsyncCacheStore(url, key_prefix="ns_b:")
    try:
        store_a.set("100%_raw\\x", b"match-1")
        store_a.set("100%_raw\\y", b"match-2")
        store_a.set("100X_raw\\z", b"no-match-pct")
        store_a.set("100%Araw\\z", b"no-match-underscore")
        store_a.set("keep:1", b"keep-a")
        store_b.set("100%_raw\\x", b"other-ns")
        store_b.set("keep:1", b"keep-b")

        removed = store_a.delete_prefix("100%_raw\\")
        assert removed == 2
        assert store_a.get("100%_raw\\x") is None
        assert store_a.get("100%_raw\\y") is None
        assert store_a.get("100X_raw\\z") == b"no-match-pct"
        assert store_a.get("100%Araw\\z") == b"no-match-underscore"
        assert store_a.get("keep:1") == b"keep-a"
        assert store_b.get("100%_raw\\x") == b"other-ns"

        store_a.append_capped("log", b"a-log", maxlen=4)
        store_b.append_capped("log", b"b-log", maxlen=4)

        store_a.clear()
        assert store_a.get("keep:1") is None
        assert store_a.read_capped("log") == (0, [])
        assert await async_b.get("keep:1") == b"keep-b"
        assert await async_b.read_capped("log") == (1, [b"b-log"])
    finally:
        store_a.close()
        store_b.close()
        await async_b.aclose()


async def test_sql_capped_logs_sync_and_async_with_ttl_and_trimming(tmp_path: "Path") -> None:
    """SQL capped logs support atomic sequence numbering, trimming, TTL refresh, and deletion."""
    now = [1000.0]

    def clock() -> float:
        return now[0]

    url = f"sqlite:///{tmp_path / 'capped.db'}"
    sync_store = SyncCacheStore(url, key_prefix="cap:", _clock=clock)
    async_store = AsyncCacheStore(url, key_prefix="cap:", _clock=clock)
    try:
        assert sync_store.read_capped("absent") == (0, [])
        assert await async_store.read_capped("absent") == (0, [])
        assert sync_store.delete_capped("absent") is False
        assert sync_store.append_capped("zero", b"x", maxlen=2, ttl=0.0) == 0

        assert [sync_store.append_capped("log", b"e%d" % i, maxlen=3, ttl=10.0) for i in range(1, 4)] == [1, 2, 3]
        now[0] += 6.0
        assert await async_store.append_capped("log", b"e4", maxlen=3, ttl=10.0) == 4
        now[0] += 6.0
        assert await async_store.append_capped("log", b"line\n\x00", maxlen=3, ttl=10.0) == 5
        assert sync_store.read_capped("log") == (5, [b"e3", b"e4", b"line\n\x00"])
        assert await async_store.read_capped("log") == (5, [b"e3", b"e4", b"line\n\x00"])

        now[0] += 15.0
        assert sync_store.read_capped("log") == (0, [])
        assert sync_store.delete_capped("log") is False
        assert sync_store.append_capped("log", b"restarted", maxlen=2, ttl=10.0) == 1
        assert await async_store.delete_capped("log") is True
        assert await async_store.read_capped("log") == (0, [])
    finally:
        sync_store.close()
        await async_store.aclose()


async def test_sql_l1_memory_plus_l2_sqlite_tiered_caching(tmp_path: "Path") -> None:
    """Tiered ``memory://`` L1 + ``sqlite://`` L2 stores synchronize reads, writes, TTLs, and invalidations."""
    now = [200.0]

    def clock() -> float:
        return now[0]

    url = f"sqlite:///{tmp_path / 'tiered.db'}"
    writer = SyncCacheStore(url, key_prefix="tier:", _clock=clock)
    sync_tiered = SyncCacheStore(url, l1_url="memory://", key_prefix="tier:", _clock=clock)
    async_tiered = AsyncCacheStore(url, l1_url="memory://", key_prefix="tier:", _clock=clock)
    try:
        assert sync_tiered.scheme == "sqlite"
        assert async_tiered.scheme == "sqlite"

        writer.set("warm", b"from-l2", ttl=12.0)
        now[0] += 2.0
        assert sync_tiered.get("warm") == b"from-l2"
        assert sync_tiered.get("warm") == b"from-l2"
        assert sync_tiered.stats().hits == 2

        assert await async_tiered.get("warm") == b"from-l2"
        assert await async_tiered.remaining_ttl("warm") == pytest.approx(10.0)

        sync_tiered.set("local-write", b"v1", ttl=8.0)
        assert writer.get("local-write") == b"v1"
        assert sync_tiered.incr("cnt", 4) == 4
        assert writer.get("cnt") == b"4"

        assert sync_tiered.delete("warm") is True
        assert writer.get("warm") is None

        await async_tiered.set("to-clear", b"gone")
        await async_tiered.clear()
        assert writer.get("to-clear") is None
    finally:
        writer.close()
        sync_tiered.close()
        await async_tiered.aclose()


def test_sql_large_batch_get_many_and_delete_many_chunks_over_parameter_limit() -> None:
    """``get_many`` and ``delete_many`` chunk cleanly beyond SQLite's 999 bind parameter limit."""
    store = SyncCacheStore("sqlite:///:memory:")
    try:
        entries = {f"k:{idx}": f"v:{idx}".encode("ascii") for idx in range(1200)}
        store.set_many(entries)
        keys = list(entries)
        fetched = store.get_many(keys)
        assert fetched == entries
        assert store.stats().size == 1200
        assert store.delete_many(keys) == 1200
        assert store.stats().size == 0
    finally:
        store.close()


def test_sql_sync_incr_existing_semantics_and_ttl() -> None:
    """Sync SQL incr_existing leaves missing/expired keys absent, validates ints, and preserves TTL."""
    now = [1000.0]
    store = SyncCacheStore("sqlite:///:memory:", _clock=lambda: now[0])
    try:
        assert store.incr_existing("missing", 1) is None
        assert store.incr_existing("missing", 0) is None
        assert store.get("missing") is None

        store.set("n", b"10", ttl=20.0)
        now[0] = 1005.0
        assert store.incr_existing("n", 0) == 10
        assert store.incr_existing("n", 5) == 15
        assert store.incr_existing("n", -20) == -5
        assert store.get("n") == b"-5"

        now[0] = 1020.0
        assert store.incr_existing("n", 1) is None
        assert store.get("n") is None

        store.set("bad", b"not-an-int")
        with pytest.raises(ValueError, match="not a valid|invalid literal|integer"):
            store.incr_existing("bad", 0)
        with pytest.raises(ValueError, match="not a valid|invalid literal|integer"):
            store.incr_existing("bad", 1)
    finally:
        store.close()


async def test_sql_async_incr_existing_semantics_and_ttl(tmp_path: "Path") -> None:
    """Async SQL incr_existing leaves missing/expired keys absent, validates ints, and preserves TTL."""
    now = [1000.0]
    store = AsyncCacheStore(_sqlite_url("file", tmp_path), _clock=lambda: now[0])
    try:
        assert await store.incr_existing("missing", 1) is None
        assert await store.incr_existing("missing", 0) is None
        assert await store.get("missing") is None

        await store.set("n", b"10", ttl=20.0)
        now[0] = 1005.0
        assert await store.incr_existing("n", 0) == 10
        assert await store.incr_existing("n", 5) == 15
        assert await store.incr_existing("n", -20) == -5
        assert await store.get("n") == b"-5"

        now[0] = 1020.0
        assert await store.incr_existing("n", 1) is None
        assert await store.get("n") is None

        await store.set("bad", b"abc")
        with pytest.raises(ValueError, match="not a valid|invalid literal|integer"):
            await store.incr_existing("bad", 1)
    finally:
        await store.aclose()
