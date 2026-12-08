"""Unit tests for SQLite adapter configuration coercion and module import parity."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest

from vertebra.db.adapters import sqlite as sqlite_pkg
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.adapters.sqlite import _async as sqlite_async_mod
from vertebra.db.adapters.sqlite import _sync as sqlite_sync_mod
from vertebra.db.adapters.sqlite import driver as sqlite_driver_mod
from vertebra.db.adapters.sqlite._base import _SQLiteDriverBase


def test_sqlite_driver_module_split_import_parity() -> None:
    """SQLite package, driver barrel, _sync, and _async expose identical driver classes."""
    assert sqlite_pkg.SyncSQLiteDriver is sqlite_driver_mod.SyncSQLiteDriver
    assert sqlite_driver_mod.SyncSQLiteDriver is sqlite_sync_mod.SyncSQLiteDriver
    assert sqlite_pkg.AsyncSQLiteDriver is sqlite_driver_mod.AsyncSQLiteDriver
    assert sqlite_driver_mod.AsyncSQLiteDriver is sqlite_async_mod.AsyncSQLiteDriver


@pytest.mark.parametrize(
    ("driver_cls", "client_attr"),
    [
        pytest.param(SyncSQLiteDriver, "SyncSQLiteClient", id="sync"),
        pytest.param(AsyncSQLiteDriver, "AsyncSQLiteClient", id="async"),
    ],
)
def test_sqlite_driver_open_in_memory_and_loose_config_coercion(
    monkeypatch: pytest.MonkeyPatch,
    driver_cls: type[SyncSQLiteDriver] | type[AsyncSQLiteDriver],
    client_attr: str,
) -> None:
    """Verify default in-memory open and loose config field types coerce identically before native construction."""
    captured: list[dict[str, Any]] = []

    class _FakeClient:
        in_transaction = False
        last_statement_rowid: int | None = None

        def fetch_dicts(self, sql: str, params: Any = None) -> Any:
            return []

        def fetch_rows(self, sql: str, params: Any = None) -> Any:
            return ([], ())

        def fetch_value(self, sql: str, params: Any = None) -> Any:
            return None

        def execute_dml(self, sql: str, params: Any = None) -> Any:
            return (0, None)

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            return None

        def close(self) -> None:
            return None

    def _capture_client(**kwargs: Any) -> _FakeClient:
        captured.append(kwargs)
        return _FakeClient()

    fake_mod = SimpleNamespace(**{client_attr: _capture_client})
    monkeypatch.setattr(_SQLiteDriverBase, "_load_native_module", staticmethod(lambda: fake_mod))

    driver_cls(SQLiteConfig())
    assert captured[-1] == {
        "path": ":memory:",
        "wal_mode": True,
        "synchronous": "NORMAL",
        "mmap_size": 268_435_456,
        "busy_timeout_ms": 5000,
        "max_readers": 8,
        "foreign_keys": True,
        "enable_jsonb": True,
    }

    loose = SQLiteConfig(
        mmap_size=cast("Any", "4096"),
        max_readers=cast("Any", 4.0),
        busy_timeout_ms=cast("Any", 2500.0),
        wal_mode=cast("Any", 0),
        foreign_keys=cast("Any", 1),
        enable_jsonb=cast("Any", 0),
    )
    driver_cls(loose)
    assert captured[-1] == {
        "path": ":memory:",
        "wal_mode": False,
        "synchronous": "NORMAL",
        "mmap_size": 4096,
        "busy_timeout_ms": 2500,
        "max_readers": 4,
        "foreign_keys": True,
        "enable_jsonb": False,
    }
    assert type(captured[-1]["mmap_size"]) is int
    assert type(captured[-1]["max_readers"]) is int
    assert type(captured[-1]["busy_timeout_ms"]) is int
    assert captured[-1]["wal_mode"] is False
    assert captured[-1]["foreign_keys"] is True
    assert captured[-1]["enable_jsonb"] is False

    bad = SQLiteConfig(mmap_size=cast("Any", "not-an-int"))
    with pytest.raises(ValueError, match="invalid literal for int"):
        driver_cls(bad)
