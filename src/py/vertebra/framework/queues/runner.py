"""Multi-lane worker runner, admission controller, and OpenTelemetry instrumentation."""

import asyncio
import contextlib
import contextvars
import inspect
import itertools
import logging
import signal
import time
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

import msgspec

from vertebra.framework.queues.base import (
    QUEUE_SERVICE_STATE_KEY,
    JobCancelledError,
    MaintenanceSweepResult,
)
from vertebra.telemetry.otel import SpanData, SpanExporter, TraceContext
from vertebra.typing import ImproperConfigurationError
from vertebra.utils._weak_cache import WeakIdentityCache, callable_cache_target
from vertebra.utils.lifecycle import LameDuckController
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from contextlib import AbstractAsyncContextManager

    from vertebra.di import DIContext, DIRegistry
    from vertebra.framework.queues.base import TaskEnvelope, TaskLane
    from vertebra.framework.queues.scheduler import CronScheduler
    from vertebra.framework.queues.service import QueueService

    class _LifespanFactory(Protocol):
        """Callable protocol returning an async lifespan context manager."""

        def __call__(self) -> AbstractAsyncContextManager[Any]:
            """Create a lifespan async context manager."""
            ...

    class _ReapStaleFn(Protocol):
        """Callable protocol for sync or async stale-task reaping."""

        def __call__(self) -> int | Awaitable[int]:
            """Reap stale queued tasks and return the reaped count."""
            ...


__all__ = (
    "LaneConfig",
    "LaneMetrics",
    "WorkerRunner",
    "parse_lane_concurrency",
    "parse_lanes",
    "run_oneshot",
)

type _HeartbeatCallMode = Literal["task_ids", "envelope_with_worker", "envelope"]

_HELD_LANE_KEY: contextvars.ContextVar[str | None] = contextvars.ContextVar("vertebra_held_lane_key", default=None)
_HEARTBEAT_SIG_CACHE: Final[WeakIdentityCache[str, _HeartbeatCallMode]] = WeakIdentityCache()

log = logging.getLogger(__name__)


class LaneConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Per-queue worker lane concurrency and drain timeout configuration."""

    queue_name: str
    """Logical queue name bound to this execution lane."""
    concurrency: int = 10
    """Maximum number of tasks allowed to execute concurrently in this lane."""
    drain_timeout_s: float = 30.0
    """Grace period in seconds to await in-flight tasks during lame-duck shutdown."""
    lane_kind: "TaskLane" = "io"
    """Workload scheduling class (`"io"`, `"cpu"`, or `"agent"`)."""


class LaneMetrics(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Observability metrics for a single worker execution lane."""

    queue_name: str
    """Logical queue name tracked by these metrics."""
    in_flight: int = 0
    """Number of tasks currently executing in the lane."""
    processed_total: int = 0
    """Cumulative count of tasks that completed without error."""
    failed_total: int = 0
    """Cumulative count of task executions that raised an exception."""
    dlq_total: int = 0
    """Cumulative count of tasks moved to the dead-letter queue after exhausting retries."""
    released_total: int = 0
    """Cumulative count of tasks that released their claim without ack or nack."""


class WorkerRunner:
    """Admission-controlled multi-lane worker runner with QueueService integration and lame-duck drain."""

    __slots__ = (
        "_active_heartbeats",
        "_app_di_context",
        "_cancel_on_claim_loss",
        "_di_registry",
        "_drain_hooks_done",
        "_envelope_tasks",
        "_heartbeat_interval_seconds",
        "_heartbeat_miss_threshold",
        "_heartbeat_misses",
        "_heartbeat_stop",
        "_heartbeat_task",
        "_in_flight",
        "_lame_duck",
        "_lane_counters",
        "_lanes",
        "_last_purge_at",
        "_last_reap_at",
        "_last_scheduler_tick_at",
        "_metrics",
        "_on_drain",
        "_on_maintenance_complete",
        "_purge_interval_seconds",
        "_queue_service",
        "_reap_interval_seconds",
        "_scheduler",
        "_scheduler_tick_interval_seconds",
        "_semaphores",
        "_span_exporter",
        "_stopping",
        "_terminal_retention_seconds",
    )

    def __init__(
        self,
        lanes: "Sequence[LaneConfig]",
        *,
        queue_service: "QueueService | None" = None,
        lame_duck: LameDuckController | None = None,
        span_exporter: SpanExporter | None = None,
        scheduler: "CronScheduler | None" = None,
        di_registry: "DIRegistry | None" = None,
        app_di_context: "DIContext | None" = None,
        heartbeat_interval_seconds: float = 10.0,
        heartbeat_miss_threshold: int | None = None,
        reap_interval_seconds: float = 60.0,
        scheduler_tick_interval_seconds: float = 1.0,
        purge_interval_seconds: float | None = None,
        terminal_retention_seconds: float | None = None,
        cancel_on_claim_loss: bool = True,
        on_drain: "Callable[[], Awaitable[None] | None] | None" = None,
        on_maintenance_complete: "Callable[[MaintenanceSweepResult], Awaitable[None] | None] | None" = None,
    ) -> None:
        self._lanes: dict[str, LaneConfig] = {lane.queue_name: lane for lane in lanes}
        self._lane_counters: dict[str, itertools.count[int]] = {lane.queue_name: itertools.count(1) for lane in lanes}
        self._semaphores: dict[str, asyncio.Semaphore] = {
            lane.queue_name: asyncio.Semaphore(max(1, lane.concurrency)) for lane in lanes
        }
        self._in_flight: set[asyncio.Task[Any]] = set()
        self._envelope_tasks: set[asyncio.Task[Any]] = set()
        self._active_heartbeats: dict[str, tuple[TaskEnvelope, asyncio.Task[Any]]] = {}
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._heartbeat_stop: asyncio.Event | None = None
        self._stopping = False
        self._drain_hooks_done: asyncio.Event | None = None
        self._queue_service = queue_service
        self._lame_duck = lame_duck or LameDuckController()
        self._span_exporter = span_exporter
        self._scheduler = scheduler
        self._di_registry = di_registry
        self._app_di_context = app_di_context
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        if heartbeat_miss_threshold is not None:
            self._heartbeat_miss_threshold = max(1, int(heartbeat_miss_threshold))
        elif queue_service is not None and hasattr(queue_service.config, "heartbeat_miss_threshold"):
            self._heartbeat_miss_threshold = max(1, int(queue_service.config.heartbeat_miss_threshold))
        else:
            self._heartbeat_miss_threshold = 2
        self._heartbeat_misses: dict[str, int] = {}
        self._reap_interval_seconds = max(0.0, reap_interval_seconds)
        self._last_reap_at: float = 0.0
        self._scheduler_tick_interval_seconds = max(0.001, scheduler_tick_interval_seconds)
        self._last_scheduler_tick_at: float = 0.0
        self._purge_interval_seconds = purge_interval_seconds
        self._terminal_retention_seconds = terminal_retention_seconds
        self._last_purge_at: float = 0.0
        self._cancel_on_claim_loss = cancel_on_claim_loss
        resolved_on_drain = on_drain
        if resolved_on_drain is None and queue_service is not None:
            resolved_on_drain = queue_service.config.on_drain
        self._on_drain = resolved_on_drain
        resolved_on_maintenance = on_maintenance_complete
        if resolved_on_maintenance is None and queue_service is not None:
            resolved_on_maintenance = getattr(queue_service.config, "on_maintenance_complete", None)
        self._on_maintenance_complete = resolved_on_maintenance
        self._metrics: dict[str, LaneMetrics] = {
            lane.queue_name: LaneMetrics(queue_name=lane.queue_name) for lane in lanes
        }

    @property
    def lanes(self) -> dict[str, LaneConfig]:
        """Return configured worker lanes keyed by queue name."""
        return dict(self._lanes)

    @property
    def metrics(self) -> dict[str, LaneMetrics]:
        """Return current observability metrics keyed by configured queue name."""
        return dict(self._metrics)

    @property
    def lame_duck(self) -> LameDuckController:
        """Return the bound LameDuckController."""
        return self._lame_duck

    @property
    def queue_service(self) -> "QueueService | None":
        """Return the bound QueueService if configured."""
        return self._queue_service

    @property
    def scheduler(self) -> "CronScheduler | None":
        """Return the bound CronScheduler if configured."""
        return self._scheduler

    @property
    def di_registry(self) -> "DIRegistry | None":
        """Return the bound DIRegistry if configured."""
        return self._di_registry

    @property
    def app_di_context(self) -> "DIContext | None":
        """Return the bound app-scoped DIContext if configured."""
        return self._app_di_context

    @property
    def heartbeat_interval_seconds(self) -> float:
        """Return the interval in seconds between visibility lease heartbeats."""
        return self._heartbeat_interval_seconds

    @property
    def heartbeat_miss_threshold(self) -> int:
        """Return the consecutive missed heartbeat count required before cancelling a task."""
        return self._heartbeat_miss_threshold

    @property
    def reap_interval_seconds(self) -> float:
        """Return the interval in seconds between stale-lease reap maintenance sweeps."""
        return self._reap_interval_seconds

    @property
    def purge_interval_seconds(self) -> float | None:
        """Return the optional interval in seconds between periodic terminal purge sweeps."""
        return self._purge_interval_seconds

    @property
    def terminal_retention_seconds(self) -> float | None:
        """Return the optional retention age in seconds before terminal task records are purged."""
        return self._terminal_retention_seconds

    @property
    def cancel_on_claim_loss(self) -> bool:
        """Return whether executing tasks are cancelled when heartbeat detects claim loss or cancel request."""
        return self._cancel_on_claim_loss

    @property
    def is_stopping(self) -> bool:
        """Return whether runner shutdown has commenced."""
        return self._stopping

    @property
    def on_drain(self) -> "Callable[[], Awaitable[None] | None] | None":
        """Return the configured drain callback, if any."""
        return self._on_drain

    @property
    def on_maintenance_complete(self) -> "Callable[[MaintenanceSweepResult], Awaitable[None] | None] | None":
        """Return the configured maintenance sweep completion callback, if any."""
        return self._on_maintenance_complete

    def submit(
        self,
        queue_name: str,
        job_factory: "Callable[[], Awaitable[Any] | Any]",
    ) -> asyncio.Task[Any]:
        """Schedule a job onto the specified queue lane bounded by that lane's semaphore."""
        if self._stopping:
            msg = f"Cannot submit job to lane {queue_name!r} while runner is stopping"
            raise RuntimeError(msg)
        lane_key = self._resolve_lane_key(queue_name)
        semaphore = self._ensure_semaphore(lane_key)

        async def _guarded() -> Any:
            async with semaphore:
                tok = _HELD_LANE_KEY.set(lane_key)
                self._adjust_in_flight_metric(lane_key, 1)
                try:
                    res = job_factory()
                    if inspect.isawaitable(res):
                        return await res
                    return res
                finally:
                    self._adjust_in_flight_metric(lane_key, -1)
                    _HELD_LANE_KEY.reset(tok)

        task = asyncio.get_running_loop().create_task(
            _guarded(),
            name=self._next_lane_task_name(lane_key),
        )
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)
        return task

    async def process_once(self) -> int:
        """Pull and concurrently process a task batch up to configured lane concurrency."""
        if self._queue_service is None:
            return 0

        await self._maybe_reap_stale()
        await self._maybe_purge_terminal()
        target_lanes = self._target_lanes()
        batch_limit = self._total_concurrency()
        envelopes = await self._queue_service.backend.dequeue(target_lanes, batch_size=batch_limit)
        if not envelopes:
            return 0

        held_lane = _HELD_LANE_KEY.get()
        tasks = [
            self._spawn_envelope_task(
                env,
                skip_semaphore=(len(envelopes) == 1 and held_lane == self._resolve_lane_key(env.lane)),
            )
            for env in envelopes
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for item in results:
            if isinstance(item, BaseException):
                raise item
        return len(envelopes)

    async def run(
        self,
        *,
        install_signal_handlers: bool = False,
        poll_interval_s: float = 0.05,
    ) -> None:
        """Run continuous concurrent pull loop across lanes until stopped."""
        current_task = asyncio.current_task()
        if current_task is not None:
            current_task.set_name("vertebra.worker.runner")
        if install_signal_handlers:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
                    loop.add_signal_handler(
                        sig,
                        lambda: loop.create_task(
                            self._handle_shutdown_signal(),
                            name="vertebra.worker.shutdown",
                        ),
                    )

        total_cap = self._total_concurrency()
        while not self._stopping:
            await self._maybe_tick_scheduler()
            await self._maybe_reap_stale()
            await self._maybe_purge_terminal()
            if self._queue_service is None:
                await asyncio.sleep(poll_interval_s)
                continue

            available = max(0, total_cap - len(self._envelope_tasks))
            if available == 0:
                if self._envelope_tasks:
                    await asyncio.wait(
                        tuple(self._envelope_tasks),
                        timeout=poll_interval_s,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                else:
                    await asyncio.sleep(poll_interval_s)
                continue

            envelopes = await self._queue_service.backend.dequeue(
                self._target_lanes(),
                batch_size=available,
            )
            if not envelopes:
                if self._envelope_tasks:
                    await asyncio.wait(
                        tuple(self._envelope_tasks),
                        timeout=poll_interval_s,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                else:
                    await asyncio.sleep(poll_interval_s)
                continue

            for env in envelopes:
                self._spawn_envelope_task(env)

    async def stop(self) -> None:
        """Stop accepting new jobs, run drain hooks once, and drain in-flight tasks within drain timeout."""
        self._stopping = True
        self._lame_duck.enter_lame_duck()
        max_timeout = max((lane.drain_timeout_s for lane in self._lanes.values()), default=30.0)
        deadline = time.monotonic() + max_timeout
        if self._drain_hooks_done is None:
            done_evt = asyncio.Event()
            self._drain_hooks_done = done_evt
            try:
                async with asyncio.timeout(max_timeout):
                    await self._invoke_drain_hooks()
            except TimeoutError:
                log.warning("WorkerRunner drain hooks timed out after %.2fs", max_timeout)
            finally:
                done_evt.set()
        elif not self._drain_hooks_done.is_set():
            hook_remaining = max(0.0, deadline - time.monotonic())
            try:
                async with asyncio.timeout(hook_remaining):
                    await self._drain_hooks_done.wait()
            except TimeoutError:
                log.warning("WorkerRunner drain hooks timed out after %.2fs", max_timeout)
        if not self._in_flight:
            await self._stop_heartbeat_loop()
            return
        while self._in_flight:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            pending = tuple(t for t in self._in_flight if not t.done())
            if not pending:
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=remaining)
            if any(not t.done() for t in pending):
                break
        await self._stop_heartbeat_loop()

    @staticmethod
    def parse_lanes(
        queues: str,
        concurrency: str = "10",
        *,
        drain_timeout_s: float = 30.0,
    ) -> tuple[LaneConfig, ...]:
        """Parse comma-separated queue names and concurrency limits into LaneConfig objects."""
        queue_names = [q.strip() for q in queues.split(",") if q.strip()]
        if not queue_names:
            queue_names = ["default"]
        raw_limits = [int(c.strip()) for c in concurrency.split(",") if c.strip()]
        if not raw_limits:
            raw_limits = [10]

        lanes: list[LaneConfig] = []
        for idx, name in enumerate(queue_names):
            limit = raw_limits[idx] if idx < len(raw_limits) else raw_limits[-1]
            lane_kind: TaskLane = "cpu" if name == "cpu" else ("agent" if name == "agent" else "io")
            lanes.append(
                LaneConfig(
                    queue_name=name,
                    concurrency=max(1, limit),
                    drain_timeout_s=drain_timeout_s,
                    lane_kind=lane_kind,
                )
            )
        return tuple(lanes)

    @staticmethod
    def parse_lane_concurrency(
        queues: str,
        lane_concurrency: str = "",
        *,
        default_concurrency: int = 10,
        drain_timeout_s: float = 30.0,
    ) -> tuple[LaneConfig, ...]:
        """Parse comma-separated queue names and lane=limit assignments into LaneConfig objects."""
        queue_names = [q.strip() for q in queues.split(",") if q.strip()]
        if not queue_names:
            queue_names = ["default"]

        explicit_limits: dict[str, int] = {}
        for entry in lane_concurrency.split(","):
            token = entry.strip()
            if not token or "=" not in token:
                continue
            k, v = token.split("=", 1)
            key = k.strip()
            if not key:
                continue
            with contextlib.suppress(ValueError):
                explicit_limits[key] = max(1, int(v.strip()))

        lanes: list[LaneConfig] = []
        for name in queue_names:
            limit = explicit_limits.get(name, max(1, default_concurrency))
            lane_kind: TaskLane = "cpu" if name == "cpu" else ("agent" if name == "agent" else "io")
            lanes.append(
                LaneConfig(
                    queue_name=name,
                    concurrency=limit,
                    drain_timeout_s=drain_timeout_s,
                    lane_kind=lane_kind,
                )
            )
        return tuple(lanes)

    @staticmethod
    def resolve_job(app: Any, job_name: str) -> "Callable[..., Any] | None":
        """Look up a named job callable on a Litestar or Vertebra app."""
        state = getattr(app, "state", None)
        if state is not None:
            jobs_map = state.get("vertebra_jobs") if hasattr(state, "get") else getattr(state, "vertebra_jobs", None)
            if isinstance(jobs_map, dict) and job_name in jobs_map:
                candidate: Callable[..., Any] = jobs_map[job_name]
                return candidate
        registry = getattr(app, "jobs", None)
        if isinstance(registry, dict) and job_name in registry:
            reg_candidate: Callable[..., Any] = registry[job_name]
            return reg_candidate
        return None

    @staticmethod
    def resolve_queue_service(target: Any) -> "QueueService":
        """Resolve a configured QueueService directly, from state, or from app-scoped DI."""
        queue_service_cls: type[QueueService] = ensure_module("vertebra.framework.queues.service").QueueService
        if isinstance(target, queue_service_cls):
            return target

        state = getattr(target, "state", None)
        candidate: Any = None
        if isinstance(state, Mapping):
            candidate = state.get(QUEUE_SERVICE_STATE_KEY)
        elif state is not None:
            get_fn = getattr(state, "get", None)
            if callable(get_fn):
                with contextlib.suppress(Exception):
                    candidate = get_fn(QUEUE_SERVICE_STATE_KEY)
            if candidate is None:
                candidate = getattr(state, QUEUE_SERVICE_STATE_KEY, None)

        if candidate is not None:
            if not isinstance(candidate, queue_service_cls):
                msg = (
                    f"Invalid {QUEUE_SERVICE_STATE_KEY!r} on {type(target).__name__}: "
                    f"expected QueueService, got {type(candidate).__name__}"
                )
                raise ImproperConfigurationError(msg)
            WorkerRunner._auto_bind_app_di(target, candidate)
            return candidate

        dependency_registry = getattr(target, "dependency_registry", None)
        dependency_context = getattr(target, "dependency_context", None)
        if dependency_registry is not None and dependency_context is not None:
            resolved_di = WorkerRunner._resolve_queue_service_from_di(
                target,
                dependency_registry,
                dependency_context,
                queue_service_cls,
            )
            if resolved_di is not None:
                WorkerRunner._auto_bind_app_di(target, resolved_di)
                return resolved_di

        msg = (
            f"No QueueService configured on {type(target).__name__}; "
            f"expected a QueueService, app.state[{QUEUE_SERVICE_STATE_KEY!r}], or an app-scoped "
            "QueueService dependency. Register QueuePlugin() or an app-scoped QueueService dependency."
        )
        raise ImproperConfigurationError(msg)

    @classmethod
    async def run_oneshot(cls, app: Any, job_name: str, *, payload: Any = None) -> int:
        """Enter the application lifespan, run a single named job, and return an exit code."""
        job_fn = cls.resolve_job(app, job_name)
        if job_fn is None:
            log.error("Oneshot job %r is not registered on application", job_name)
            return 1

        def _invoke() -> Any:
            if payload is not None:
                try:
                    sig = inspect.signature(job_fn)
                    if len(sig.parameters) > 0:
                        return job_fn(payload)
                except (TypeError, ValueError):
                    return job_fn(payload)
            return job_fn()

        lifespan_cm = getattr(app, "lifespan", None)
        try:
            if callable(lifespan_cm):
                async with cast("_LifespanFactory", lifespan_cm)():
                    res = _invoke()
                    if inspect.isawaitable(res):
                        await res
            else:
                res = _invoke()
                if inspect.isawaitable(res):
                    await res
        except Exception:
            log.exception("Oneshot job %r failed with unhandled exception", job_name)
            return 1
        return 0

    @staticmethod
    def _auto_bind_app_di(target: Any, service: "QueueService") -> None:
        """Bind ``target``'s DI registry and app context onto ``service`` when unset."""
        dep_reg = getattr(target, "dependency_registry", None)
        dep_ctx = getattr(target, "dependency_context", None)
        if dep_reg is None:
            return
        if service.di_registry is None or (
            service.di_registry is dep_reg and service.app_di_context is None and dep_ctx is not None
        ):
            service.bind_di(dep_reg, dep_ctx)

    @staticmethod
    def _resolve_queue_service_from_di(
        target: Any,
        dependency_registry: Any,
        dependency_context: Any,
        queue_service_cls: "type[QueueService]",
    ) -> "QueueService | None":
        """Resolve an app-scoped synchronous QueueService provider from ``dependency_registry``."""
        get_provider = getattr(dependency_registry, "get_provider", None)
        if not callable(get_provider):
            return None

        target_name = type(target).__name__
        for key in (queue_service_cls, "queue_service"):
            provider = get_provider(key)
            if provider is None:
                continue

            key_label = key.__name__ if isinstance(key, type) else repr(key)
            provider_scope = getattr(provider, "scope", None)
            if provider_scope != "app":
                msg = (
                    f"QueueService dependency {key_label} on {target_name} must be app-scoped "
                    f"(got scope {provider_scope!r}); register it with scope='app' or use QueuePlugin()"
                )
                raise ImproperConfigurationError(msg)

            is_async = bool(getattr(provider, "is_async", False))
            if getattr(dependency_registry, "is_frozen", False):
                get_plan = getattr(dependency_registry, "get_plan", None)
                if callable(get_plan):
                    plan = get_plan(key)
                    is_async = bool(getattr(plan, "is_subgraph_async", is_async))
            if is_async:
                msg = (
                    f"QueueService dependency {key_label} on {target_name} is async and cannot be "
                    "resolved synchronously; register a synchronous app-scoped provider or use QueuePlugin()"
                )
                raise ImproperConfigurationError(msg)

            resolved = dependency_context.solve_sync(key)
            if not isinstance(resolved, queue_service_cls):
                msg = (
                    f"Invalid QueueService dependency {key_label} on {target_name}: "
                    f"expected QueueService, got {type(resolved).__name__}"
                )
                raise ImproperConfigurationError(msg)
            return resolved

        return None

    def _resolve_lane_key(self, lane_or_queue: str) -> str:
        """Resolve a configured queue_name key from either queue_name or TaskLane kind."""
        if lane_or_queue in self._lanes:
            return lane_or_queue
        for key, cfg in self._lanes.items():
            if cfg.lane_kind == lane_or_queue:
                return key
        return lane_or_queue

    def _ensure_semaphore(self, lane_key: str) -> asyncio.Semaphore:
        """Return or initialize the admission semaphore for lane_key."""
        semaphore = self._semaphores.get(lane_key)
        if semaphore is None:
            cfg = self._lanes.get(lane_key)
            limit = max(1, cfg.concurrency) if cfg is not None else 10
            semaphore = asyncio.Semaphore(limit)
            self._semaphores[lane_key] = semaphore
        if lane_key not in self._metrics:
            self._metrics[lane_key] = LaneMetrics(queue_name=lane_key)
        return semaphore

    def _target_lanes(self) -> "list[TaskLane]":
        """Return unique TaskLane kinds configured on this runner."""
        target_lanes: list[TaskLane] = []
        for lane in self._lanes.values():
            if lane.lane_kind not in target_lanes:
                target_lanes.append(lane.lane_kind)
        if not target_lanes:
            target_lanes = ["cpu", "io", "agent"]
        return target_lanes

    def _total_concurrency(self) -> int:
        """Return total concurrent task capacity across configured lanes."""
        if not self._lanes:
            return 10
        return max(1, sum(max(1, lane.concurrency) for lane in self._lanes.values()))

    def _adjust_in_flight_metric(self, lane_key: str, delta: int) -> None:
        """Increment or decrement the in_flight counter for lane_key."""
        cur = self._metrics.get(lane_key) or LaneMetrics(queue_name=lane_key)
        self._metrics[lane_key] = msgspec.structs.replace(cur, in_flight=max(0, cur.in_flight + delta))

    def _next_lane_task_name(self, lane_key: str) -> str:
        """Return the next structured task name for ``lane_key``."""
        counter = self._lane_counters.get(lane_key)
        if counter is None:
            counter = itertools.count(1)
            self._lane_counters[lane_key] = counter
        return f"vertebra.worker.lane.{lane_key}.{next(counter)}"

    def _spawn_envelope_task(self, env: "TaskEnvelope", *, skip_semaphore: bool = False) -> asyncio.Task[int]:
        """Spawn a tracked asyncio.Task executing env under its resolved lane semaphore."""
        lane_key = self._resolve_lane_key(env.lane)
        semaphore = self._ensure_semaphore(lane_key)

        async def _runner() -> int:
            if skip_semaphore:
                return await self._process_envelope_guarded(env, lane_key=lane_key, track_metric=False)
            async with semaphore:
                return await self._process_envelope_guarded(env, lane_key=lane_key, track_metric=True)

        task = asyncio.get_running_loop().create_task(
            _runner(),
            name=self._next_lane_task_name(lane_key),
        )
        self._in_flight.add(task)
        self._envelope_tasks.add(task)
        task.add_done_callback(self._in_flight.discard)
        task.add_done_callback(self._envelope_tasks.discard)
        return task

    async def _maybe_tick_scheduler(self) -> int:
        """Run ``self._scheduler.tick()`` at most once per effective scheduler check interval."""
        if self._scheduler is None:
            return 0
        now = time.monotonic()
        interval = self._scheduler.next_tick_interval(self._scheduler_tick_interval_seconds)
        if self._last_scheduler_tick_at > 0.0 and (now - self._last_scheduler_tick_at) < interval:
            return 0
        self._last_scheduler_tick_at = now
        with contextlib.suppress(Exception):
            return int(await self._scheduler.tick())
        return 0

    def _resolve_heartbeat_target(
        self,
    ) -> "tuple[Callable[..., Any] | None, Callable[..., Any] | None, str]":
        """Resolve the preferred store or backend heartbeat callable and worker claim ID."""
        if self._queue_service is None:
            msg = "WorkerRunner requires an active QueueService before resolving heartbeat target"
            raise RuntimeError(msg)
        backend = self._queue_service.backend
        store = getattr(backend, "store", None) or getattr(backend, "_store", None)
        store_renew: Callable[..., Any] | None = getattr(store, "renew_claims", None) if store is not None else None
        if callable(store_renew):
            store_hb: Callable[..., Any] | None = store_renew
        else:
            raw_store_hb: Callable[..., Any] | None = getattr(store, "heartbeat", None) if store is not None else None
            store_hb = raw_store_hb if callable(raw_store_hb) else None
        backend_hb: Callable[..., Any] | None = getattr(backend, "heartbeat", None) if store_hb is None else None
        if not callable(backend_hb):
            backend_hb = None
        worker_id = str(getattr(backend, "claim_id", None) or self._queue_service.config.consumer_name)
        return store_hb, backend_hb, worker_id

    def _ensure_heartbeat_loop(self) -> None:
        """Ensure the single runner-level batched heartbeat task is active."""
        if (
            self._heartbeat_task is not None
            and not self._heartbeat_task.done()
            and self._heartbeat_task.cancelling() == 0
        ):
            if self._heartbeat_stop is not None and self._heartbeat_stop.is_set():
                self._heartbeat_stop.clear()
            return
        stop_evt = asyncio.Event()
        self._heartbeat_stop = stop_evt
        self._heartbeat_task = asyncio.get_running_loop().create_task(
            self._batched_heartbeat_loop(stop_evt),
            name="vertebra.worker.heartbeat",
        )

    async def _stop_heartbeat_loop(self) -> None:
        """Stop and await the runner-level batched heartbeat task without leaking pending tasks."""
        if self._heartbeat_stop is not None:
            self._heartbeat_stop.set()
        task = self._heartbeat_task
        if task is None:
            return
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        if self._heartbeat_task is task:
            self._heartbeat_task = None
            self._heartbeat_stop = None

    async def _batched_heartbeat_loop(self, stop_evt: asyncio.Event) -> None:
        """Periodically renew leases for all active envelopes in a single batched call."""
        try:
            while self._active_heartbeats and not self._stopping:
                try:
                    await asyncio.wait_for(stop_evt.wait(), timeout=self._heartbeat_interval_seconds)
                except TimeoutError:
                    if not self._active_heartbeats or self._stopping:
                        break
                    await self._send_batched_heartbeats()
                else:
                    if not self._active_heartbeats or self._stopping:
                        break
                    stop_evt.clear()
        finally:
            if self._heartbeat_task is asyncio.current_task():
                self._heartbeat_task = None
                self._heartbeat_stop = None

    async def _send_batched_heartbeats(self) -> None:
        """Dispatch one batched heartbeat or per-envelope legacy fallback for active tasks."""
        if self._queue_service is None or not self._active_heartbeats:
            return
        snapshot = list(self._active_heartbeats.items())
        if not snapshot:
            return
        store_hb, backend_hb, worker_id = self._resolve_heartbeat_target()
        if store_hb is None and backend_hb is None:
            return
        lease_seconds = self._heartbeat_interval_seconds * 3
        task_ids = sorted(task_id for task_id, _ in snapshot)
        heartbeat = store_hb if store_hb is not None else backend_hb
        if heartbeat is None:
            msg = "WorkerRunner heartbeat target must not be None"
            raise RuntimeError(msg)
        if store_hb is not None or _resolve_heartbeat_mode(heartbeat) == "task_ids":
            try:
                res = heartbeat(task_ids, worker_id=worker_id, lease_seconds=lease_seconds)
                if inspect.isawaitable(res):
                    res = await res
            except Exception:
                log.exception("Batched claim renewal failed")
                return
            partial = type(res) is int and 0 < res < len(task_ids)
            for task_id, (_env, exec_task) in snapshot:
                active = self._active_heartbeats.get(task_id)
                if exec_task.done() or active is None or active[1] is not exec_task:
                    continue
                outcome = res
                if partial:
                    try:
                        outcome = heartbeat([task_id], worker_id=worker_id, lease_seconds=lease_seconds)
                        if inspect.isawaitable(outcome):
                            outcome = await outcome
                    except Exception:
                        log.exception("Individual claim renewal failed")
                        continue
                self._apply_heartbeat_result(outcome, task_id, exec_task)
            return
        if backend_hb is None:
            msg = "WorkerRunner backend heartbeat callable must not be None"
            raise RuntimeError(msg)
        for task_id, (env, exec_task) in snapshot:
            active = self._active_heartbeats.get(task_id)
            if exec_task.done() or active is None or active[1] is not exec_task:
                continue
            try:
                res = _invoke_backend_heartbeat(
                    backend_hb,
                    env,
                    worker_id=worker_id,
                    lease_seconds=lease_seconds,
                )
                if inspect.isawaitable(res):
                    res = await res
            except Exception:
                log.exception("Individual claim renewal failed")
                continue
            self._apply_heartbeat_result(res, task_id, exec_task)

    def _apply_heartbeat_result(
        self,
        result: Any,
        task_id: str,
        exec_task: asyncio.Task[Any],
    ) -> None:
        """Cancel a specific active task after consecutive missed heartbeats or explicit cancel request."""
        if not self._cancel_on_claim_loss or self._queue_service is None or exec_task.done():
            return
        active = self._active_heartbeats.get(task_id)
        if active is None or active[1] is not exec_task:
            return
        signal_kind, cancel_reason = _detect_heartbeat_claim_loss(result, task_id)
        if signal_kind == "ok":
            touched = getattr(result, "touched_job_ids", None)
            if touched is None or task_id in touched:
                self._heartbeat_misses.pop(task_id, None)
            return
        if signal_kind == "locked":
            return
        if signal_kind == "cancel_requested":
            self._heartbeat_misses.pop(task_id, None)
            self._queue_service.mark_task_cancelled(task_id, reason=cancel_reason)
            exec_task.cancel()
            return
        misses = self._heartbeat_misses.get(task_id, 0) + 1
        self._heartbeat_misses[task_id] = misses
        if misses >= self._heartbeat_miss_threshold:
            self._heartbeat_misses.pop(task_id, None)
            self._queue_service.mark_task_claim_lost(task_id, reason=cancel_reason)
            exec_task.cancel()
        else:
            log.warning(
                "Heartbeat missed for task %s (%d/%d before cancellation)",
                task_id,
                misses,
                self._heartbeat_miss_threshold,
            )

    async def _invoke_maintenance_hook(self, result: MaintenanceSweepResult) -> None:
        """Invoke the optional post-maintenance callback, logging failures instead of raising."""
        hook = self._on_maintenance_complete
        if hook is None:
            return
        try:
            outcome = hook(result)
            if inspect.isawaitable(outcome):
                await outcome
        except Exception:
            log.warning(
                "WorkerRunner on_maintenance_complete callback failed for %s",
                result.kind,
                exc_info=True,
            )

    async def _maybe_reap_stale(self, *, force: bool = False) -> int:
        """Run backend.reap_stale() (or store.reap_stale()) at most once per reap_interval_seconds window."""
        if self._queue_service is None:
            return 0
        now = time.monotonic()
        if not force and self._last_reap_at > 0.0 and (now - self._last_reap_at) < self._reap_interval_seconds:
            return 0
        backend = self._queue_service.backend
        reap_fn = getattr(backend, "reap_stale", None)
        if not callable(reap_fn):
            store = getattr(backend, "store", None) or getattr(backend, "_store", None)
            reap_fn = getattr(store, "reap_stale", None) if store is not None else None
        if not callable(reap_fn):
            self._last_reap_at = now
            return 0
        self._last_reap_at = now
        started = time.monotonic()
        try:
            res = cast("_ReapStaleFn", reap_fn)()
            reaped = int(await res) if inspect.isawaitable(res) else int(res)
        except Exception:
            log.warning("WorkerRunner stale lease reap sweep failed", exc_info=True)
            return 0
        await self._invoke_maintenance_hook(
            MaintenanceSweepResult(
                kind="reap_stale",
                count=reaped,
                duration_seconds=time.monotonic() - started,
            )
        )
        return reaped

    async def _maybe_purge_terminal(self, *, force: bool = False) -> int:
        """Run ``QueueService.purge_terminal()`` at most once per ``purge_interval_seconds`` window."""
        if self._queue_service is None or self._purge_interval_seconds is None or self._purge_interval_seconds <= 0.0:
            return 0
        now = time.monotonic()
        if not force and self._last_purge_at > 0.0 and (now - self._last_purge_at) < self._purge_interval_seconds:
            return 0
        self._last_purge_at = now
        started = time.monotonic()
        try:
            purged = await self._queue_service.purge_terminal(
                older_than_seconds=self._terminal_retention_seconds,
            )
        except Exception:
            log.warning("WorkerRunner terminal purge sweep failed", exc_info=True)
            return 0
        await self._invoke_maintenance_hook(
            MaintenanceSweepResult(
                kind="purge_terminal",
                count=purged,
                duration_seconds=time.monotonic() - started,
            )
        )
        return purged

    async def _process_envelope_guarded(
        self,
        env: "TaskEnvelope",
        *,
        lane_key: str | None = None,
        track_metric: bool = True,
    ) -> int:
        """Execute single task envelope with lease heartbeats, scoped DI, and OpenTelemetry spans."""
        if self._queue_service is None:
            msg = "WorkerRunner requires an active QueueService before processing envelopes"
            raise RuntimeError(msg)
        queue_service = self._queue_service
        resolved_key = lane_key or self._resolve_lane_key(env.lane)
        if track_metric:
            self._adjust_in_flight_metric(resolved_key, 1)

        start_nano = time.time_ns()
        parent_ctx = TraceContext.parse(env.traceparent) if env.traceparent else None
        active_trace = parent_ctx.new_child() if parent_ctx else TraceContext.generate()
        token = TraceContext.set_current(active_trace)

        status = "ok"
        err_str: str | None = None
        store_hb, backend_hb, _ = self._resolve_heartbeat_target()
        outcome_holder = queue_service.new_envelope_outcome()
        current_task = asyncio.current_task()
        registered_heartbeat = False
        if (store_hb is not None or backend_hb is not None) and current_task is not None:
            self._active_heartbeats[env.task_id] = (env, current_task)
            registered_heartbeat = True
            self._ensure_heartbeat_loop()

        processed_count = 0
        try:
            await queue_service.process_envelope_with_outcome(
                env,
                di_registry=self._di_registry,
                app_di_context=self._app_di_context,
                outcome=outcome_holder,
            )
            cur = self._metrics.get(resolved_key) or LaneMetrics(queue_name=resolved_key)
            if outcome_holder.status == "released":
                status = "released"
                self._metrics[resolved_key] = msgspec.structs.replace(cur, released_total=cur.released_total + 1)
            elif outcome_holder.status == "fenced":
                status = "fenced"
            else:
                self._metrics[resolved_key] = msgspec.structs.replace(cur, processed_total=cur.processed_total + 1)
                processed_count = 1
        except asyncio.CancelledError:
            status = "fenced" if outcome_holder.status == "fenced" else "cancelled"
            raise
        except JobCancelledError:
            status = "fenced" if outcome_holder.status == "fenced" else "cancelled"
            raise
        except Exception as exc:
            status = "fenced" if outcome_holder.status == "fenced" else "error"
            err_str = str(exc)
            cur = self._metrics.get(resolved_key) or LaneMetrics(queue_name=resolved_key)
            dlq_inc = 1 if outcome_holder.dead_lettered else 0
            self._metrics[resolved_key] = msgspec.structs.replace(
                cur,
                failed_total=cur.failed_total + 1,
                dlq_total=cur.dlq_total + dlq_inc,
            )
            raise
        finally:
            if registered_heartbeat:
                active_entry = self._active_heartbeats.get(env.task_id)
                if active_entry is not None and active_entry[1] is current_task:
                    self._active_heartbeats.pop(env.task_id, None)
                    self._heartbeat_misses.pop(env.task_id, None)
                if not self._active_heartbeats and self._heartbeat_stop is not None:
                    self._heartbeat_stop.set()
            if track_metric:
                try:
                    self._adjust_in_flight_metric(resolved_key, -1)
                except Exception:
                    log.warning("Failed to adjust in-flight metric during task teardown", exc_info=True)
            end_nano = time.time_ns()
            try:
                TraceContext.reset_current(token)
            except Exception:
                log.warning("Failed to reset TraceContext during task teardown", exc_info=True)
            if self._span_exporter is not None:
                try:
                    backend_scheme = self._queue_service.config.backend_url.split("://")[0]
                    attrs: dict[str, Any] = {
                        "messaging.system": backend_scheme,
                        "messaging.destination.name": resolved_key,
                        "messaging.message.id": env.task_id,
                        "messaging.operation": "process",
                        "messaging.worker.lane": env.lane,
                        "messaging.message.attempt": env.attempt,
                        "status": status,
                    }
                    if err_str:
                        attrs["error.message"] = err_str
                    span = SpanData(
                        name=f"messaging.process {env.task_name}",
                        trace_id=active_trace.trace_id,
                        span_id=active_trace.span_id,
                        parent_span_id=parent_ctx.span_id if parent_ctx else None,
                        start_ns=start_nano,
                        duration_ns=end_nano - start_nano,
                        status_code=500 if status == "error" else 200,
                        attributes=attrs,
                    )
                    self._span_exporter.record_span(span)
                except Exception:
                    log.warning("Failed to record telemetry span during task teardown", exc_info=True)

        return processed_count

    async def _invoke_drain_hooks(self) -> None:
        """Invoke optional backend and runner drain hooks once with error isolation."""
        backend_hook: Any = None
        if self._queue_service is not None:
            candidate = getattr(self._queue_service.backend, "on_drain", None)
            if callable(candidate):
                backend_hook = candidate
                try:
                    res = candidate()
                    if inspect.isawaitable(res):
                        await res
                except Exception:
                    log.exception("Queue backend on_drain hook raised an exception")
        if self._on_drain is not None and self._on_drain != backend_hook:
            try:
                res = self._on_drain()
                if inspect.isawaitable(res):
                    await res
            except Exception:
                log.exception("WorkerRunner on_drain callback raised an exception")

    async def _handle_shutdown_signal(self) -> None:
        """Trigger graceful lame-duck transition and stop."""
        self._lame_duck.enter_lame_duck()
        await self.stop()


parse_lanes = WorkerRunner.parse_lanes
parse_lane_concurrency = WorkerRunner.parse_lane_concurrency
run_oneshot = WorkerRunner.run_oneshot


def _inspect_heartbeat_mode(heartbeat_fn: "Callable[..., Any]") -> _HeartbeatCallMode:
    """Inspect a backend heartbeat callable's calling convention."""
    try:
        sig = inspect.signature(heartbeat_fn)
    except (TypeError, ValueError):
        return "envelope"
    params = list(sig.parameters.values())
    if params and params[0].name == "task_ids":
        return "task_ids"
    if params and params[0].name == "envelope_or_ids" and "worker_id" in sig.parameters:
        return "envelope_with_worker"
    return "envelope"


def _resolve_heartbeat_mode(heartbeat_fn: "Callable[..., Any]") -> _HeartbeatCallMode:
    """Resolve and weakref-cache a backend heartbeat callable's calling convention."""
    target, tag = callable_cache_target(heartbeat_fn)
    return _HEARTBEAT_SIG_CACHE.get_or_compute(
        target,
        tag,
        lambda: _inspect_heartbeat_mode(heartbeat_fn),
    )


def _invoke_backend_heartbeat(
    heartbeat_fn: "Callable[..., Any]",
    env: "TaskEnvelope",
    *,
    worker_id: str,
    lease_seconds: float,
) -> Any:
    """Invoke a queue backend heartbeat callback using its cached calling convention."""
    mode = _resolve_heartbeat_mode(heartbeat_fn)
    if mode == "task_ids":
        return heartbeat_fn([env.task_id], worker_id=worker_id, lease_seconds=lease_seconds)
    if mode == "envelope_with_worker":
        return heartbeat_fn(env, worker_id=worker_id, lease_seconds=lease_seconds)
    return heartbeat_fn(env, lease_seconds=lease_seconds)


def _detect_heartbeat_claim_loss(
    result: Any,
    task_id: str,
) -> tuple[Literal["ok", "locked", "claim_lost", "cancel_requested"], str]:
    if isinstance(result, bool):
        return ("ok", "") if result else ("claim_lost", "Worker lost visibility claim")
    if isinstance(result, int):
        return ("claim_lost", "Worker lost visibility claim") if result <= 0 else ("ok", "")
    missed = getattr(result, "missed_job_ids", None)
    if missed is not None and task_id in missed:
        return "claim_lost", "Worker lost visibility claim"
    locked = getattr(result, "locked_job_ids", None)
    if locked is not None and task_id in locked:
        return "locked", ""
    cancelled = getattr(result, "cancel_requested_job_ids", None)
    if cancelled is not None and task_id in cancelled:
        return "cancel_requested", "Cancellation requested by backend"
    return "ok", ""
