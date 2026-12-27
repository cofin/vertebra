"""BrokerPlugin integration for Vertebra applications."""

import contextlib
from typing import TYPE_CHECKING, Any, NamedTuple

from vertebra.di import Provider
from vertebra.extensions.broker.engines import BrokerEngineDiscovery
from vertebra.extensions.broker.transport import AsyncBrokerTransport, BrokerConfig, SyncBrokerTransport
from vertebra.framework.config import AppConfig
from vertebra.framework.plugins import InitPlugin
from vertebra.telemetry.otel import DbPoolMetricSample
from vertebra.utils.concurrency import SyncPool

if TYPE_CHECKING:
    from vertebra.extensions.broker.transport import BrokerMetrics
    from vertebra.server.platform import ZPagesRegistry
    from vertebra.telemetry.otel import DbPoolRecorder

__all__ = ("BrokerPlugin",)


class _ProjectedBrokerMetrics(NamedTuple):
    """Unified partition-scoped or global broker metric projection."""

    active_leases: int = 0
    primary_in_use: int = 0
    overflow_in_use: int = 0
    waiting_threads: int = 0
    quarantined: int = 0
    total_acquired: int = 0
    total_released: int = 0
    total_expired: int = 0
    total_timeouts: int = 0
    total_reclaimed: int = 0
    total_quarantined: int = 0
    total_disposed: int = 0
    statement_cache_hits: int = 0
    statement_cache_misses: int = 0
    statement_cache_evictions: int = 0
    statement_cache_l1_hits: int = 0


_ZERO_PROJECTED_METRICS = _ProjectedBrokerMetrics()


class BrokerPlugin(InitPlugin):
    """Plugin managing shared database connection broker and statement cache."""

    def __init__(
        self,
        config: BrokerConfig | None = None,
        zpages: "ZPagesRegistry | None" = None,
        otel_recorder: "DbPoolRecorder | None" = None,
        name: str = "default",
        async_mode: bool = False,
    ) -> None:
        self.config = config or BrokerConfig()
        self.name = name
        self.zpages = zpages
        self.otel_recorder = otel_recorder
        self.async_mode = async_mode
        self._transport: SyncBrokerTransport | AsyncBrokerTransport = (
            AsyncBrokerTransport(self.config) if self.async_mode else SyncBrokerTransport(self.config)
        )
        self._partition_id: int | None = None
        if self.zpages is not None:
            self.register_zpages(self.zpages)

    @property
    def transport(self) -> SyncBrokerTransport | AsyncBrokerTransport:
        """Return the active broker transport."""
        return self._transport

    @property
    def partition_id(self) -> int | None:
        """Return the partition this plugin registered on the broker, or None before registration."""
        return self._partition_id

    def install_state(self, state_mapping: dict[str, Any]) -> SyncBrokerTransport | AsyncBrokerTransport:
        """Register the broker transport and metrics snapshot in state_mapping."""
        state_mapping[self.config.state_key] = self._transport
        state_mapping[self.config.metrics_state_key] = self._transport.metrics()
        return self._transport

    def snapshot_metrics(self) -> DbPoolMetricSample:
        """Create a point-in-time OpenTelemetry metric sample and record it."""
        p = self._project_metrics(self._transport.metrics())
        sample = DbPoolMetricSample(
            pool_name=self.name,
            active_leases=p.active_leases,
            primary_in_use=p.primary_in_use,
            overflow_in_use=p.overflow_in_use,
            max_capacity=self.config.pool_size + self.config.max_overflow,
            waiting_threads=p.waiting_threads,
            total_timeouts=p.total_timeouts,
            total_reclaimed=p.total_reclaimed,
            statement_cache_hits=p.statement_cache_hits,
            statement_cache_misses=p.statement_cache_misses,
            quarantined=p.quarantined,
            total_quarantined=p.total_quarantined,
            total_disposed=p.total_disposed,
        )
        if self.otel_recorder is not None:
            self.otel_recorder.record_sample(sample)
        return sample

    def register_zpages(self, zpages: "ZPagesRegistry") -> None:
        """Register broker telemetry snapshot provider with ZPagesRegistry."""
        self.zpages = zpages

        def provider() -> dict[str, object]:
            p = self._project_metrics(self._transport.metrics())
            total_cap = self.config.pool_size + self.config.max_overflow
            total_hits = p.statement_cache_hits + p.statement_cache_l1_hits
            total_lookups = total_hits + p.statement_cache_misses
            return {
                "pool_size": self.config.pool_size,
                "max_overflow": self.config.max_overflow,
                "utilization_ratio": p.active_leases / total_cap if total_cap > 0 else 0.0,
                "statement_cache_hit_ratio": total_hits / total_lookups if total_lookups > 0 else 0.0,
                **p._asdict(),
            }

        zpages.register_broker(self.name, provider)

    def on_app_init(self, app_config: Any) -> Any:
        """Configure Vertebra AppConfig or host application with broker state and DI providers."""
        BrokerEngineDiscovery.register_installed()
        self._partition_id = self._transport.register_partition(
            self.name, pool_size=self.config.pool_size, max_overflow=self.config.max_overflow
        )
        self._bind_state(getattr(app_config, "state", None))
        self._bind_dependencies(app_config)
        on_shutdown = getattr(app_config, "on_shutdown", None)
        if isinstance(on_shutdown, list) and self._shutdown_transport not in on_shutdown:
            on_shutdown.append(self._shutdown_transport)
        return app_config

    def _bind_state(self, target_state: Any) -> None:
        if target_state is None:
            return
        plugin_state_key = f"{self.config.state_key}_plugin"
        if isinstance(target_state, dict):
            self.install_state(target_state)
            target_state[plugin_state_key] = self
            if self.config.state_key == "db_broker":
                target_state.setdefault("db_broker", self._transport)
                target_state.setdefault("db_broker_plugin", self)
            zpages = target_state.get("zpages") if self.zpages is None else None
        else:
            setattr(target_state, self.config.state_key, self._transport)
            setattr(target_state, self.config.metrics_state_key, self._transport.metrics())
            setattr(target_state, plugin_state_key, self)
            if self.config.state_key == "db_broker":
                if getattr(target_state, "db_broker", None) is None:
                    target_state.db_broker = self._transport
                if getattr(target_state, "db_broker_plugin", None) is None:
                    target_state.db_broker_plugin = self
            zpages = getattr(target_state, "zpages", None) if self.zpages is None else None
        if zpages is not None and callable(getattr(zpages, "register_broker", None)):
            self.register_zpages(zpages)

    def _bind_dependencies(self, app_config: Any) -> None:
        dependencies = getattr(app_config, "dependencies", None)
        if not isinstance(dependencies, dict):
            return
        transport = self._transport

        def provide_broker_metrics() -> "BrokerMetrics":
            return transport.metrics()

        if isinstance(app_config, AppConfig):
            dependencies.setdefault(BrokerConfig, Provider.value(self.config, key=BrokerConfig, scope="app"))
            dependencies.setdefault(type(transport), Provider.value(transport, key=type(transport), scope="app"))
            dependencies.setdefault(
                self.config.state_key, Provider.value(transport, key=self.config.state_key, scope="app")
            )
            dependencies.setdefault(
                self.config.metrics_state_key,
                Provider(
                    provide_broker_metrics,
                    key=self.config.metrics_state_key,
                    scope="handler",
                    sync_to_thread=False,
                ),
            )
            return

        def provide_broker() -> SyncBrokerTransport | AsyncBrokerTransport:
            return transport

        dependencies.setdefault(self.config.state_key, provide_broker)
        dependencies.setdefault(self.config.metrics_state_key, provide_broker_metrics)

    def _project_metrics(self, m: "BrokerMetrics") -> _ProjectedBrokerMetrics:
        pool_m = m.pools.get(self.name)
        if self._partition_id is not None or pool_m is not None:
            if pool_m is None:
                return _ZERO_PROJECTED_METRICS
            return _ProjectedBrokerMetrics(
                active_leases=pool_m.active_leases,
                quarantined=pool_m.quarantined,
                total_acquired=pool_m.total_acquired,
                total_released=pool_m.total_released,
                total_reclaimed=pool_m.total_reclaimed,
                total_quarantined=pool_m.total_quarantined,
                total_disposed=pool_m.total_disposed,
            )
        return _ProjectedBrokerMetrics(
            active_leases=m.active_leases,
            primary_in_use=m.primary_in_use,
            overflow_in_use=m.overflow_in_use,
            waiting_threads=m.waiting_threads,
            quarantined=m.quarantined,
            total_acquired=m.total_acquired,
            total_released=m.total_released,
            total_expired=m.total_expired,
            total_timeouts=m.total_timeouts,
            total_reclaimed=m.total_reclaimed,
            total_quarantined=m.total_quarantined,
            total_disposed=m.total_disposed,
            statement_cache_hits=m.statement_cache_hits,
            statement_cache_misses=m.statement_cache_misses,
            statement_cache_evictions=m.statement_cache_evictions,
            statement_cache_l1_hits=m.statement_cache_l1_hits,
        )

    async def _shutdown_transport(self) -> None:
        transport = self._transport
        if transport.created:
            with contextlib.suppress(OSError, RuntimeError):
                await SyncPool.default().submit_async(transport.unlink)
        if isinstance(transport, AsyncBrokerTransport):
            await transport.aclose()
        else:
            await SyncPool.default().submit_async(transport.close)
