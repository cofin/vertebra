"""Unit tests for pytest plugin isolation and shared ``tests._support`` primitives."""

import importlib.util
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any, Protocol, cast, runtime_checkable

import pytest

from tests import conftest as tests_conftest
from tests._support import assert_conforms_protocol, enter_context, settle
from tests.integration import conftest as integration_conftest


class _StubPluginManager:
    """Minimal PluginManager double recording plugin import calls and registrations."""

    def __init__(self, *, initially_registered: set[str] | None = None) -> None:
        self._registered: set[str] = set(initially_registered or ())
        self.imported: list[str] = []

    def has_plugin(self, name: str) -> bool:
        """Return whether ``name`` is already registered."""
        return name in self._registered

    def import_plugin(self, modname: str) -> None:
        """Record ``modname`` as imported and registered."""
        self.imported.append(modname)
        self._registered.add(modname)


class _StubConfig:
    """Minimal pytest.Config stand-in exposing a stub PluginManager."""

    def __init__(self, pluginmanager: _StubPluginManager) -> None:
        self.pluginmanager = pluginmanager


def test_root_conftest_registers_zero_database_plugins(pytestconfig: pytest.Config) -> None:
    """Unit runs load zero pytest_databases docker/embedded plugins and omit root pytest_plugins."""
    assert not hasattr(tests_conftest, "pytest_plugins")
    assert not hasattr(tests_conftest, "_CANDIDATE_DB_PLUGINS")

    active_db_plugins = [
        name
        for name, _plugin in pytestconfig.pluginmanager.list_name_plugin()
        if name.startswith(("pytest_databases.docker.", "pytest_databases.embedded."))
    ]
    integration_loaded = any(
        str(getattr(plugin, "__file__", "")).replace("\\", "/").endswith("tests/integration/conftest.py")
        for _name, plugin in pytestconfig.pluginmanager.list_name_plugin()
    )
    if not integration_loaded:
        assert active_db_plugins == []


def test_integration_conftest_registers_plugins_in_configure_without_module_pytest_plugins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Integration conftest omits module pytest_plugins and registers installed plugins idempotently."""
    assert not hasattr(integration_conftest, "pytest_plugins")
    assert len(integration_conftest._CANDIDATE_DB_PLUGINS) == 22

    installed = {
        "pytest_databases",
        "pytest_databases.docker.postgres",
        "pytest_databases.docker.redis",
        "pytest_databases.docker.valkey",
    }

    def _fake_find_spec(name: str) -> object | None:
        return object() if name in installed else None

    monkeypatch.setattr(importlib.util, "find_spec", _fake_find_spec)

    pm = _StubPluginManager(initially_registered={"pytest_databases.docker.redis"})
    stub_config = _StubConfig(pm)

    integration_conftest._register_database_plugins(cast("pytest.Config", stub_config))

    assert pm.imported == [
        "pytest_databases.docker.postgres",
        "pytest_databases.docker.valkey",
    ]

    integration_conftest._register_database_plugins(cast("pytest.Config", stub_config))

    assert pm.imported == [
        "pytest_databases.docker.postgres",
        "pytest_databases.docker.valkey",
    ]


def test_integration_register_database_plugins_noop_when_package_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Plugin registration is a no-op when pytest_databases is not installed."""
    monkeypatch.setattr(importlib.util, "find_spec", lambda _name: None)
    pm = _StubPluginManager()
    stub_config = _StubConfig(pm)

    integration_conftest._register_database_plugins(cast("pytest.Config", stub_config))

    assert pm.imported == []


async def test_settle_dispatches_sync_and_async_with_strict_mode_checks() -> None:
    """Verify settle resolves matching sync/async values and rejects mismatched awaitability."""

    async def _coro() -> int:
        return 99

    assert await settle("sync", 42) == 42
    assert await settle("async", cast("Any", _coro())) == 99

    with pytest.raises(AssertionError, match="Expected awaitable for mode='async'"):
        await settle("async", 42)

    with pytest.raises(AssertionError, match="Expected non-awaitable for mode='sync'"):
        await settle("sync", cast("Any", _coro()))


async def test_enter_context_handles_sync_async_mismatches_and_preserves_notes() -> None:
    """enter_context enters matching managers, rejects mismatches, and preserves exception notes."""
    events: list[str] = []

    @contextmanager
    def _sync_cm() -> Iterator[str]:
        events.append("sync-enter")
        try:
            yield "sync-value"
        finally:
            events.append("sync-exit")

    @asynccontextmanager
    async def _async_cm() -> AsyncIterator[str]:
        events.append("async-enter")
        try:
            yield "async-value"
        finally:
            events.append("async-exit")

    async with enter_context("sync", _sync_cm()) as sync_val:
        assert sync_val == "sync-value"

    async with enter_context("async", _async_cm()) as async_val:
        assert async_val == "async-value"

    assert events == ["sync-enter", "sync-exit", "async-enter", "async-exit"]

    with pytest.raises(AssertionError, match="Expected async context manager for mode='async'"):
        async with enter_context("async", _sync_cm()):
            pass

    with pytest.raises(AssertionError, match="Expected sync context manager for mode='sync'"):
        async with enter_context("sync", _async_cm()):
            pass

    with pytest.raises(RuntimeError, match="sync boom") as sync_exc_info:
        async with enter_context("sync", _sync_cm()):
            err = RuntimeError("sync boom")
            err.add_note("sync-context-note")
            raise err
    assert sync_exc_info.value.__notes__ == ["sync-context-note"]

    with pytest.raises(RuntimeError, match="async boom") as async_exc_info:
        async with enter_context("async", _async_cm()):
            err = RuntimeError("async boom")
            err.add_note("async-context-note")
            raise err
    assert async_exc_info.value.__notes__ == ["async-context-note"]


def test_assert_conforms_protocol_positive_and_negative_paths() -> None:
    """assert_conforms_protocol validates attributes, properties, and sync/async method parity."""

    @runtime_checkable
    class _SyncProto(Protocol):
        name: str

        @property
        def active(self) -> bool: ...

        def fetch(self, key: str) -> str: ...

    class _AsyncProto(Protocol):
        async def fetch(self, key: str) -> str: ...

    class _ValidSyncDouble:
        def __init__(self) -> None:
            self.name = "ok"
            self.extra = 1

        @property
        def active(self) -> bool:
            return True

        def fetch(self, key: str) -> str:
            return key

    class _ValidAsyncDouble:
        async def fetch(self, key: str) -> str:
            return key

    class _MissingAttrDouble:
        @property
        def active(self) -> bool:
            return True

        def fetch(self, key: str) -> str:
            return key

    class _WrongKindSyncDouble:
        name = "bad"
        active = True

        async def fetch(self, key: str) -> str:
            return key

    class _WrongKindAsyncDouble:
        def fetch(self, key: str) -> str:
            return key

    assert_conforms_protocol(_ValidSyncDouble(), _SyncProto, required_attrs=("extra",))
    assert_conforms_protocol(_ValidAsyncDouble(), _AsyncProto)

    with pytest.raises(AssertionError, match="name|runtime-checkable"):
        assert_conforms_protocol(_MissingAttrDouble(), _SyncProto)

    with pytest.raises(AssertionError, match="missing_required"):
        assert_conforms_protocol(_ValidSyncDouble(), _SyncProto, required_attrs=("missing_required",))

    with pytest.raises(AssertionError, match="must be sync"):
        assert_conforms_protocol(_WrongKindSyncDouble(), _SyncProto)

    with pytest.raises(AssertionError, match="fetch"):
        assert_conforms_protocol(object(), _AsyncProto)

    with pytest.raises(AssertionError, match="must be async"):
        assert_conforms_protocol(_WrongKindAsyncDouble(), _AsyncProto)
