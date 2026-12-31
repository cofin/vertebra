"""Unit tests for DuckDB GCS bearer secret providers and token generation rotation."""

import json
from pathlib import Path
from typing import Any, cast

import pytest

from tests._support.storage import MockTokenServer
from tests._support.storage import token_server as token_server
from vertebra._vertebra import GoogleCloudAuthError
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    DuckDBConfig,
    DuckDBSecretConfig,
    SyncDuckDBDriver,
)
from vertebra.storage import (
    AsyncGcsBearerSecretProvider,
    GCSConfig,
    SyncGcsBearerSecretProvider,
)
from vertebra.typing import ImproperConfigurationError

_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


def test_duckdb_multi_session_token_generation_secret_rotation(
    token_server: MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify DuckDB sessions keep an applied secret while it is current and rotate it on the next query after the provider asks for a refresh."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    adc_path = tmp_path / "adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    gcs_cfg = GCSConfig(bucket="test-bucket", application_credentials=str(adc_path))
    cache = gcs_cfg.sync_token_cache()

    provider_a = SyncGcsBearerSecretProvider(cache)
    provider_b = SyncGcsBearerSecretProvider(cache)
    assert provider_a.token_cache is cache
    assert provider_b.token_cache is cache

    driver_a = SyncDuckDBDriver(
        DuckDBConfig(
            threads=1,
            pool_max_size=1,
            secrets=(DuckDBSecretConfig(name="lake_bearer", secret_type="http", value_provider=provider_a),),
        )
    )
    driver_b = SyncDuckDBDriver(
        DuckDBConfig(
            threads=1,
            pool_max_size=1,
            secrets=(DuckDBSecretConfig(name="lake_bearer", secret_type="http", value_provider=provider_b),),
        )
    )
    try:
        rows_a1 = driver_a.select("SELECT 1 AS v")
        rows_b1 = driver_b.select("SELECT 1 AS v")
        assert rows_a1 == [{"v": 1}]
        assert rows_b1 == [{"v": 1}]
        assert provider_a.generation == 1
        assert provider_b.generation == 1
        assert token_server.oauth_calls == 1
        visible_a = driver_a.select_one_or_none("SELECT name, type FROM duckdb_secrets() WHERE name = 'lake_bearer'")
        assert visible_a == {"name": "lake_bearer", "type": "http"}

        provider_a.invalidate(1)
        assert provider_a.needs_refresh() is True
        assert provider_b.needs_refresh() is True

        assert driver_a.select("SELECT 2 AS v") == [{"v": 2}]
        assert provider_a.generation == 2
        assert provider_a.needs_refresh() is False
        assert token_server.oauth_calls == 2

        driver_a.refresh_secrets(force=False)
        assert provider_a.generation == 2
        assert token_server.oauth_calls == 2

        assert driver_b.select("SELECT 3 AS v") == [{"v": 3}]
        assert provider_b.generation == 2
        assert token_server.oauth_calls == 2
        assert provider_b()["bearer_token"] == "mock-oauth-token-user-2"
    finally:
        driver_a.close()
        driver_b.close()


async def test_async_duckdb_driver_token_generation_rotation(
    token_server: MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify AsyncDuckDBDriver keeps a current secret across queries and rotates it on the next query or refresh_secrets for sync and async providers."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    adc_path = tmp_path / "adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    gcs_cfg = GCSConfig(bucket="b", application_credentials=str(adc_path))
    sync_provider = SyncGcsBearerSecretProvider.from_config(gcs_cfg)
    async_provider = AsyncGcsBearerSecretProvider.from_config(gcs_cfg)

    drv = AsyncDuckDBDriver(
        DuckDBConfig(
            threads=1,
            pool_max_size=1,
            secrets=(DuckDBSecretConfig(name="lake_sync_bearer", secret_type="http", value_provider=sync_provider),),
        )
    )
    try:
        res = await drv.select("SELECT 1 AS ok")
        assert res == [{"ok": 1}]
        assert sync_provider.generation == 1
        assert sync_provider.needs_refresh() is False
        visible_sync = await drv.select_one_or_none(
            "SELECT name, type FROM duckdb_secrets() WHERE name = 'lake_sync_bearer'"
        )
        assert visible_sync == {"name": "lake_sync_bearer", "type": "http"}

        sync_provider.token_cache.get_token(force_refresh=True)
        await drv.refresh_secrets(force=False)
        assert sync_provider.generation == 2
        assert sync_provider()["bearer_token"] == "mock-oauth-token-user-2"
    finally:
        await drv.close()

    async_drv = AsyncDuckDBDriver(
        DuckDBConfig(
            threads=1,
            pool_max_size=1,
            secrets=(DuckDBSecretConfig(name="lake_async_bearer", secret_type="http", value_provider=async_provider),),
        )
    )
    try:
        res_async = await async_drv.select("SELECT 1 AS ok")
        assert res_async == [{"ok": 1}]
        assert async_provider.generation == 1
        visible_async = await async_drv.select_one_or_none(
            "SELECT name, type FROM duckdb_secrets() WHERE name = 'lake_async_bearer'"
        )
        assert visible_async == {"name": "lake_async_bearer", "type": "http"}

        async_provider.invalidate(1)
        assert async_provider.needs_refresh() is True
        assert await async_drv.select("SELECT 1 AS ok") == [{"ok": 1}]
        assert async_provider.generation == 2
        assert async_provider.needs_refresh() is False
        await async_drv.refresh_secrets(force=False)
        assert async_provider.generation == 2
        assert (await async_provider())["bearer_token"] == "mock-oauth-token-user-4"
    finally:
        await async_drv.close()


@pytest.mark.parametrize("use_async", [False, True])
async def test_gcs_bearer_secret_provider_from_config_error_and_sync_driver_rejection(
    token_server: MockTokenServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    use_async: bool,
) -> None:
    """Verify from_config options, GoogleCloudAuthError propagation, and SyncDuckDBDriver async-provider guard."""
    adc_path = tmp_path / "adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(adc_path))
    custom_scopes = ("https://www.googleapis.com/auth/devstorage.read_only",)
    cfg = GCSConfig(bucket="b")

    if use_async:
        provider = AsyncGcsBearerSecretProvider.from_config(cfg, allow_ambient_adc=True, scopes=custom_scopes)
        assert provider.generation == 0
        assert provider.needs_refresh() is True
        first = await provider()
        assert first == {"bearer_token": "mock-oauth-token-user-1"}
        assert provider.generation == 1
        assert provider.needs_refresh() is False

        token_server.token_status = 403
        provider.invalidate(1)
        with pytest.raises(GoogleCloudAuthError):
            await provider()

        if pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON):
            with pytest.raises(ImproperConfigurationError, match="requires a synchronous"):
                SyncDuckDBDriver(
                    DuckDBConfig(
                        threads=1,
                        pool_max_size=1,
                        secrets=(
                            DuckDBSecretConfig(name="bad_async_secret", secret_type="http", value_provider=provider),
                        ),
                    )
                )
    else:
        sync_provider = SyncGcsBearerSecretProvider.from_config(cfg, allow_ambient_adc=True, scopes=custom_scopes)
        assert sync_provider.generation == 0
        assert sync_provider.needs_refresh() is True
        first_sync = sync_provider()
        assert first_sync == {"bearer_token": "mock-oauth-token-user-1"}
        assert sync_provider.generation == 1
        assert sync_provider.needs_refresh() is False

        token_server.token_status = 403
        sync_provider.invalidate(1)
        with pytest.raises(GoogleCloudAuthError):
            sync_provider()


@pytest.mark.parametrize("http_code", [401, 403])
@pytest.mark.parametrize("failures_before_success", [1, 2])
async def test_duckdb_driver_401_and_403_invalidates_gcs_bearer_secret_providers(
    token_server: MockTokenServer,
    tmp_path: Path,
    http_code: int,
    failures_before_success: int,
) -> None:
    """Verify 401/403 invalidates the secret, recovers on a single transient retry, and raises on persistent failure."""
    native_duckdb = pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    adc_path = tmp_path / "adc_401.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    gcs_cfg = GCSConfig(bucket="b", application_credentials=str(adc_path))

    class _SyncClientFaultProxy:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.remaining_faults = failures_before_success
            self.attempts = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        def _maybe_raise_fault(self) -> None:
            self.attempts += 1
            if self.remaining_faults > 0:
                self.remaining_faults -= 1
                msg = f"HTTP Error: GCS request rejected (HTTP {http_code})"
                raise RuntimeError(msg)

        @property
        def in_transaction(self) -> bool:
            return bool(self._inner.in_transaction)

        def execute(self, sql: str, params: Any = None) -> int:
            return int(self._inner.execute(sql, params))

        def fetch_rows(
            self, sql: str, params: Any = None, *, list_names: bool = False
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
            self._maybe_raise_fault()
            result: tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]] = (
                self._inner.fetch_rows(sql, params, list_names=True)
                if list_names
                else self._inner.fetch_rows(sql, params)
            )
            return result

        def fetch_dicts(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            self._maybe_raise_fault()
            result: list[dict[str, Any]] = self._inner.fetch_dicts(sql, params)
            return result

        def fetch_value(self, sql: str, params: Any = None) -> Any:
            self._maybe_raise_fault()
            return self._inner.fetch_value(sql, params)

        def execute_dml(self, sql: str, params: Any = None) -> tuple[int, int | None]:
            self._maybe_raise_fault()
            result: tuple[int, int | None] = self._inner.execute_dml(sql, params)
            return result

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            proxy = self
            inner_cur = self._inner.cursor(lazy_begin=lazy_begin)

            class _FaultSyncCursor:
                def __getattr__(self, name: str) -> Any:
                    return getattr(inner_cur, name)

                def execute(self, sql: str, params: Any = None) -> Any:
                    proxy._maybe_raise_fault()
                    inner_cur.execute(sql, params)
                    return self

            return _FaultSyncCursor()

        def close(self) -> None:
            self._inner.close()

    class _AsyncClientFaultProxy:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.remaining_faults = failures_before_success
            self.attempts = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        def _maybe_raise_fault(self) -> None:
            self.attempts += 1
            if self.remaining_faults > 0:
                self.remaining_faults -= 1
                msg = f"HTTP Error: GCS request rejected (HTTP {http_code})"
                raise RuntimeError(msg)

        @property
        def in_transaction(self) -> bool:
            return bool(self._inner.in_transaction)

        async def execute(self, sql: str, params: Any = None) -> int:
            return int(await self._inner.execute(sql, params))

        async def fetch_rows(
            self, sql: str, params: Any = None, *, list_names: bool = False
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
            self._maybe_raise_fault()
            result: tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]] = (
                await self._inner.fetch_rows(sql, params, list_names=True)
                if list_names
                else await self._inner.fetch_rows(sql, params)
            )
            return result

        async def fetch_dicts(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            self._maybe_raise_fault()
            result: list[dict[str, Any]] = await self._inner.fetch_dicts(sql, params)
            return result

        async def fetch_value(self, sql: str, params: Any = None) -> Any:
            self._maybe_raise_fault()
            return await self._inner.fetch_value(sql, params)

        async def execute_dml(self, sql: str, params: Any = None) -> tuple[int, int | None]:
            self._maybe_raise_fault()
            result: tuple[int, int | None] = await self._inner.execute_dml(sql, params)
            return result

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            proxy = self
            inner_cur = self._inner.cursor(lazy_begin=lazy_begin)

            class _FaultAsyncCursor:
                def __getattr__(self, name: str) -> Any:
                    return getattr(inner_cur, name)

                async def execute(self, sql: str, params: Any = None) -> Any:
                    proxy._maybe_raise_fault()
                    await inner_cur.execute(sql, params)
                    return self

            return _FaultAsyncCursor()

        async def close(self) -> None:
            await self._inner.close()

    sync_provider = SyncGcsBearerSecretProvider.from_config(gcs_cfg)
    sync_proxy = _SyncClientFaultProxy(native_duckdb.SyncDuckDBClient(":memory:", max_connections=1))
    sync_driver = SyncDuckDBDriver(
        DuckDBConfig(
            threads=1,
            pool_max_size=1,
            secrets=(DuckDBSecretConfig(name="gcs_sec", secret_type="http", value_provider=sync_provider),),
        ),
        _client=cast("Any", sync_proxy),
    )
    try:
        assert sync_provider.generation == 1
        assert sync_provider.needs_refresh() is False
        if failures_before_success == 1:
            assert sync_driver.select("SELECT 1 AS v") == [{"v": 1}]
        else:
            with pytest.raises(RuntimeError, match=f"HTTP {http_code}"):
                sync_driver.select("SELECT 1 AS v")
        assert sync_proxy.attempts == 2
        assert sync_provider.needs_refresh() is False
        assert sync_provider.generation == 2
        assert sync_driver.select("SELECT 1 AS v") == [{"v": 1}]
        assert sync_provider.generation == 2
        assert sync_provider.needs_refresh() is False
    finally:
        sync_driver.close()

    async_provider = AsyncGcsBearerSecretProvider.from_config(gcs_cfg)
    async_proxy = _AsyncClientFaultProxy(native_duckdb.AsyncDuckDBClient(":memory:", max_connections=1))
    async_driver = AsyncDuckDBDriver(
        DuckDBConfig(
            threads=1,
            pool_max_size=1,
            secrets=(DuckDBSecretConfig(name="gcs_asec", secret_type="http", value_provider=async_provider),),
        ),
        _client=cast("Any", async_proxy),
    )
    try:
        if failures_before_success == 1:
            assert await async_driver.select("SELECT 1 AS v") == [{"v": 1}]
        else:
            with pytest.raises(RuntimeError, match=f"HTTP {http_code}"):
                await async_driver.select("SELECT 1 AS v")
        assert async_proxy.attempts == 2
        assert async_provider.generation == 2
        assert async_provider.needs_refresh() is False
        assert await async_driver.select("SELECT 1 AS v") == [{"v": 1}]
        assert async_provider.generation == 2
        assert async_provider.needs_refresh() is False
    finally:
        await async_driver.close()
