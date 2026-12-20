"""Unit tests for SQLSpec leases, statement config cache, CLI sys.path, and grouped lazy exports."""

import importlib
import inspect
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Literal, cast

import pytest
from sqlspec.core import DriverParameterProfile, ParameterStyle

from vertebra.cli import sqlspec as cli_sqlspec
from vertebra.extensions.broker import SyncBrokerTransport
from vertebra.extensions.sqlspec import leases as leases_mod
from vertebra.extensions.sqlspec import statement as statement_mod

_LAZY_EXPORT_PACKAGES: tuple[str, ...] = (
    "vertebra.extensions.sqlspec",
    "vertebra.extensions.sqlspec.adapters",
    "vertebra.extensions.sqlspec.adapters.bigquery",
    "vertebra.extensions.sqlspec.adapters.databricks",
    "vertebra.extensions.sqlspec.adapters.datafusion",
    "vertebra.extensions.sqlspec.adapters.db2",
    "vertebra.extensions.sqlspec.adapters.duckdb",
    "vertebra.extensions.sqlspec.adapters.mssql",
    "vertebra.extensions.sqlspec.adapters.mysql",
    "vertebra.extensions.sqlspec.adapters.oracle",
    "vertebra.extensions.sqlspec.adapters.postgres",
    "vertebra.extensions.sqlspec.adapters.spanner",
    "vertebra.extensions.sqlspec.adapters.sqlite",
    "vertebra.extensions.sqlspec.adapters.sybase",
)


class _StubSyncBroker(SyncBrokerTransport):
    """SyncBrokerTransport subclass recording acquire and quarantine calls without SHM."""

    def __init__(self) -> None:
        self.acquired: list[tuple[str, int]] = []
        self.quarantined: list[Any] = []

    def acquire(
        self,
        worker_id: int | None = None,
        timeout_ms: int | None = None,
        bind_key: str | None = None,
        timeout: float | None = None,
        partition: int | None = None,
        role: Literal["primary", "read"] | None = None,
        replica_name: str | None = None,
    ) -> Any:
        _ = (timeout_ms, timeout, partition, role, replica_name)
        self.acquired.append((bind_key or "default", 0 if worker_id is None else worker_id))
        return (3, 7)

    def quarantine(self, lease: Any) -> None:
        self.quarantined.append(lease)


class _SyncTeardownLease:
    """Custom lease exposing release_sync() and slot coordinates."""

    def __init__(self, *, quarantined: bool = False) -> None:
        self.slot_index = 4
        self.generation = 9
        self.quarantined = quarantined
        self.released_sync = 0
        self.released = 0

    def release_sync(self) -> None:
        self.released_sync += 1

    def release(self) -> None:
        self.released += 1


class _AsyncReleaseOnlyLease:
    """Custom lease exposing only an async release() coroutine."""

    def __init__(self) -> None:
        self.released = 0

    async def release(self) -> None:
        self.released += 1


async def test_sync_broker_transport_skips_iscoroutinefunction(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify SyncBrokerTransport dispatch in acquire/quarantine avoids inspect.iscoroutinefunction."""
    broker = _StubSyncBroker()

    def _forbid_iscoroutinefunction(_obj: Any) -> bool:
        raise AssertionError("inspect.iscoroutinefunction should not be called for SyncBrokerTransport")

    monkeypatch.setattr(inspect, "iscoroutinefunction", _forbid_iscoroutinefunction)
    lease = await leases_mod.acquire_lease_async(broker, "primary", 42)
    assert lease == (3, 7)
    assert broker.acquired == [("primary", 42)]

    await leases_mod.quarantine_lease_async(broker, lease)
    assert broker.quarantined == [(3, 7)]


def test_is_lease_quarantined_short_circuits_none_and_uses_getattr() -> None:
    """Verify _is_lease_quarantined handles None directly and reads custom quarantined flags."""
    assert leases_mod._is_lease_quarantined(None) is False
    assert leases_mod._is_lease_quarantined(_SyncTeardownLease(quarantined=False)) is False
    assert leases_mod._is_lease_quarantined(_SyncTeardownLease(quarantined=True)) is True
    assert not hasattr(leases_mod, "_HasSlotGeneration")
    assert not hasattr(leases_mod, "_QuarantinableLease")
    assert not hasattr(leases_mod, "_SyncTeardownLease")
    assert not hasattr(leases_mod, "_ReleasableLease")


def test_extract_lease_coords_reads_custom_lease_attributes() -> None:
    """Verify extract_lease_coords extracts slot_index and generation without runtime_checkable."""
    lease = _SyncTeardownLease()
    assert leases_mod.extract_lease_coords(lease) == (4, 9)
    assert leases_mod.extract_lease_coords(None) == (0, 0)
    assert leases_mod.extract_lease_coords(object()) == (0, 1)


async def test_release_lease_async_handles_release_sync_and_async_release() -> None:
    """Verify release_lease_async dispatches release_sync() via SyncPool and falls back to release()."""
    sync_lease = _SyncTeardownLease()
    await leases_mod.release_lease_async(None, sync_lease, slot_idx=0, generation=1)
    assert sync_lease.released_sync == 1
    assert sync_lease.released == 0

    quarantined_lease = _SyncTeardownLease(quarantined=True)
    await leases_mod.release_lease_async(None, quarantined_lease, slot_idx=0, generation=1)
    assert quarantined_lease.released_sync == 0

    async_lease = _AsyncReleaseOnlyLease()
    await leases_mod.release_lease_async(None, async_lease, slot_idx=0, generation=1)
    assert async_lease.released == 1


def test_statement_config_cache_concurrent_lock_free() -> None:
    """Verify build_cached_statement_config and native_statement_config are lock-free and return isolated configs."""
    assert not hasattr(statement_mod, "_STATEMENT_CONFIG_LOCK")
    profile = DriverParameterProfile(
        name="test_concurrent_sqlite",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
    )
    workers = 8
    barrier = threading.Barrier(workers)

    def _build_pair(_idx: int) -> tuple[Any, Any]:
        barrier.wait(timeout=5.0)
        from_profile = statement_mod.build_cached_statement_config("sqlite", profile)
        from_native = statement_mod.native_statement_config("sqlite", ParameterStyle.QMARK)
        return from_profile, from_native

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(_build_pair, range(workers)))

    profile_cfgs = [pair[0] for pair in results]
    native_cfgs = [pair[1] for pair in results]
    assert len({id(cfg) for cfg in profile_cfgs}) == workers
    assert len({id(cfg) for cfg in native_cfgs}) == workers
    assert all(cfg.dialect == "sqlite" for cfg in profile_cfgs)
    assert all(cfg.dialect == "sqlite" for cfg in native_cfgs)


def test_cli_resolve_config_paths_restores_sys_path_when_user_config_prepends(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _resolve_config_paths removes inserted cwd even when user config prepends to sys.path."""
    monkeypatch.chdir(tmp_path)
    cwd = str(Path.cwd())
    prepended = str(tmp_path / "custom_plugins")
    monkeypatch.setattr(sys, "path", [entry for entry in sys.path if entry != cwd])

    def _fake_resolve(path: str) -> dict[str, str]:
        sys.path.insert(0, prepended)
        return {"resolved": path}

    monkeypatch.setattr(cli_sqlspec, "resolve_config_sync", _fake_resolve)
    try:
        resolved = cli_sqlspec._resolve_config_paths("app.config:db")
        assert resolved == [{"resolved": "app.config:db"}]
        assert cwd not in sys.path
        assert sys.path[0] == prepended
    finally:
        if prepended in sys.path:
            sys.path.remove(prepended)


@pytest.mark.parametrize("package_name", _LAZY_EXPORT_PACKAGES)
def test_grouped_lazy_exports_resolve_every_all_symbol(package_name: str) -> None:
    """Verify every __all__ symbol across all 14 SQLSpec packages resolves cleanly."""
    module = importlib.import_module(package_name)
    exports = cast("tuple[str, ...]", module.__all__)
    assert len(exports) > 0
    for name in exports:
        value = getattr(module, name)
        assert value is not None, f"{package_name}.{name} resolved to None"
    dir_entries = set(dir(module))
    assert set(exports).issubset(dir_entries)
