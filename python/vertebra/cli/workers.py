"""Multi-lane background worker execution helper invoked by ``vtb run --worker-only`` and ``--oneshot-job``."""

import asyncio
import contextlib
import logging
import os
import sys
import time
from collections.abc import Callable, MutableMapping
from pathlib import Path
from typing import Any, cast

from vertebra.framework.app import Vertebra
from vertebra.server.lanes import WorkerRunner
from vertebra.server.platform import HealthProbeServer, LameDuckController, ZPagesRegistry
from vertebra.server.worker import Worker, WorkerStartupError
from vertebra.server.worker.runtime import loop_telemetry_enabled
from vertebra.supervisor.integration import EXIT_STARTUP_FAILURE, enter_app_server_lifespan
from vertebra.telemetry.otel import EventLoopMetricSample, EventLoopRecorder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_async, shield_cleanup
from vertebra.utils.module_loader import import_app, import_optional

__all__ = ("execute_worker_cli",)

logger = logging.getLogger(__name__)


def execute_worker_cli(
    app_path: str,
    *,
    queues: str = "default",
    concurrency: str = "10",
    drain_timeout_s: float = 30.0,
    run_until_stopped: bool = False,
    oneshot_job: str | None = None,
    payload: Any = None,
    health_probe: tuple[str, int] | None = None,
) -> int:
    """Load the target application, enter its lifespan, bind QueueService, and run worker lanes."""
    prev_litestar_app = os.environ.get("LITESTAR_APP")
    prev_vertebra_app = os.environ.get("VERTEBRA_APP")
    cwd_str = str(Path.cwd().resolve())
    if cwd_str not in sys.path:
        sys.path.insert(0, cwd_str)
    os.environ["LITESTAR_APP"] = app_path
    os.environ["VERTEBRA_APP"] = app_path
    try:
        try:
            app = import_app(app_path)
        except Exception as exc:
            detail = str(exc)
            logger.exception("Worker startup failed during import of %r: %s", app_path, detail)
            return EXIT_STARTUP_FAILURE
        if oneshot_job:
            return _run_with_worker_lifespan(
                app,
                app_path,
                lambda: run_async(WorkerRunner.run_oneshot(app, oneshot_job, payload=payload)),
            )

        try:
            lanes = WorkerRunner.parse_lanes(queues, concurrency, drain_timeout_s=drain_timeout_s)
        except (ImproperConfigurationError, ValueError) as exc:
            detail = str(exc)
            logger.exception("Worker startup failed due to invalid lane configuration: %s", detail)
            return EXIT_STARTUP_FAILURE
        initial_state = getattr(app, "state", None)
        existing_ld = initial_state.get("lame_duck") if isinstance(initial_state, MutableMapping) else None
        existing_zp = initial_state.get("zpages") if isinstance(initial_state, MutableMapping) else None
        registered_zpages = existing_zp if isinstance(existing_zp, ZPagesRegistry) else None
        if isinstance(existing_ld, LameDuckController):
            lame_duck = existing_ld
        elif registered_zpages is not None:
            lame_duck = registered_zpages.lame_duck
        else:
            lame_duck = LameDuckController()
        zpages = registered_zpages or ZPagesRegistry("vertebra-worker", lame_duck=lame_duck)

        async def _serve_workers() -> int:
            queue_plugin = initial_state.get("queue_plugin") if isinstance(initial_state, MutableMapping) else None
            run_app_lifespan = bool(getattr(queue_plugin, "run_app_lifespan", True))
            async with contextlib.AsyncExitStack() as async_stack:
                if run_app_lifespan:
                    try:
                        if isinstance(app, Vertebra):
                            await app.startup()
                            async_stack.push_async_callback(app.shutdown)
                        else:
                            lifespan_fn = getattr(app, "lifespan", None)
                            if callable(lifespan_fn):
                                cm = lifespan_fn()
                                if hasattr(cm, "__aenter__"):
                                    await async_stack.enter_async_context(
                                        cast("contextlib.AbstractAsyncContextManager[Any]", cm)
                                    )
                    except Exception as exc:
                        raise WorkerStartupError("/", "lifespan") from exc

                queue_service = WorkerRunner.resolve_queue_service(app)
                app_di_registry = getattr(app, "dependency_registry", None)
                app_di_context = getattr(app, "dependency_context", None)
                purge_interval = getattr(queue_plugin, "purge_interval_seconds", None)
                terminal_retention = getattr(queue_plugin, "terminal_retention_seconds", None)
                on_maintenance_complete = getattr(queue_plugin, "on_maintenance_complete", None)
                runner = WorkerRunner(
                    lanes,
                    queue_service=queue_service,
                    lame_duck=lame_duck,
                    di_registry=app_di_registry,
                    app_di_context=app_di_context,
                    purge_interval_seconds=purge_interval,
                    terminal_retention_seconds=terminal_retention,
                    on_drain=queue_service.config.on_drain,
                    on_maintenance_complete=on_maintenance_complete,
                )
                running_loop = asyncio.get_running_loop()
                zpages.register_event_loop("worker", running_loop)
                telemetry_binding = _start_worker_loop_telemetry(running_loop, zpages)
                stop_loop_telemetry: Callable[[], None] | None = None
                state = getattr(app, "state", None)
                if isinstance(state, MutableMapping):
                    state["vertebra_worker_runner"] = runner
                    state["vertebra_lame_duck"] = lame_duck
                    state["vertebra_zpages"] = zpages
                if telemetry_binding is not None:
                    loop_recorder, stop_loop_telemetry = telemetry_binding
                    if isinstance(state, MutableMapping):
                        state["vertebra_loop_recorder"] = loop_recorder

                probe_server: HealthProbeServer | None = None
                try:
                    if health_probe is not None:
                        probe_host, probe_port = health_probe
                        probe_server = HealthProbeServer(
                            zpages,
                            host=probe_host,
                            port=probe_port,
                            worker_runner=runner,
                        )
                        await probe_server.start()
                        if isinstance(state, MutableMapping):
                            state["vertebra_health_probe_server"] = probe_server
                            state["vertebra_health_probe_port"] = probe_server.bound_port

                    zpages.set_var("worker_state", "ready")
                    try:
                        if run_until_stopped:
                            await runner.run(install_signal_handlers=True)
                    finally:
                        zpages.set_var("worker_state", "draining")
                        try:
                            await shield_cleanup(runner.stop())
                        finally:
                            if probe_server is not None:
                                await shield_cleanup(probe_server.stop())
                                probe_server = None
                            zpages.set_var("worker_state", "stopped")
                finally:
                    if probe_server is not None:
                        await shield_cleanup(probe_server.stop())
                    if stop_loop_telemetry is not None:
                        stop_loop_telemetry()
            return 0

        def _run_serve() -> int:
            try:
                return run_async(_serve_workers())
            except KeyboardInterrupt:
                return 0

        return _run_with_worker_lifespan(app, app_path, _run_serve)
    finally:
        if prev_litestar_app is None:
            os.environ.pop("LITESTAR_APP", None)
        else:
            os.environ["LITESTAR_APP"] = prev_litestar_app
        if prev_vertebra_app is None:
            os.environ.pop("VERTEBRA_APP", None)
        else:
            os.environ["VERTEBRA_APP"] = prev_vertebra_app


def _detect_loop_backend_name(loop: asyncio.AbstractEventLoop) -> str:
    """Return the canonical backend name for a running event loop instance."""
    module = type(loop).__module__
    for name in ("zuvloop", "uvloop", "winloop", "rloop"):
        if module == name or module.startswith(f"{name}."):
            return name
    return "asyncio"


def _start_worker_loop_telemetry(
    loop: asyncio.AbstractEventLoop,
    zpages: ZPagesRegistry,
) -> tuple[EventLoopRecorder, Callable[[], None]] | None:
    """Start periodic scheduling-lag sampling on loop when VERTEBRA_LOOP_TELEMETRY is enabled."""
    if not loop_telemetry_enabled():
        return None
    interval = Worker._loop_telemetry_interval()
    recorder = EventLoopRecorder(emit_otel=import_optional("opentelemetry.metrics") is not None)
    backend = _detect_loop_backend_name(loop)
    if backend == "zuvloop":
        recorder.configure_zuvloop(loop, metrics_interval_ms=max(1, round(interval * 1000.0)))
    zpages.register_loop_recorder("worker", recorder)

    stopped = False
    timer_handle: asyncio.TimerHandle | None = None

    def _arm() -> None:
        nonlocal timer_handle
        if stopped or loop.is_closed():
            return
        timer_handle = loop.call_later(interval, _sample, time.monotonic() + interval)

    def _sample(expected_at: float) -> None:
        nonlocal timer_handle
        timer_handle = None
        if stopped:
            return
        lag_ms = max(0.0, (time.monotonic() - expected_at) * 1000.0)
        try:
            recorder.record(
                EventLoopMetricSample(
                    shard_id=0,
                    backend=backend,
                    lag_ms=lag_ms,
                    active_tasks=len(asyncio.all_tasks(loop)),
                )
            )
        except Exception:
            logger.exception("Worker event loop telemetry sample failed")
        _arm()

    def _stop() -> None:
        nonlocal stopped, timer_handle
        stopped = True
        if timer_handle is not None:
            timer_handle.cancel()
            timer_handle = None

    _arm()
    return recorder, _stop


def _run_with_worker_lifespan(app: Any, app_path: str, action: Callable[[], int]) -> int:
    """Enter server lifespans and run a worker action, returning ``EXIT_STARTUP_FAILURE`` on startup errors."""
    lifespan_entered = False
    try:
        with enter_app_server_lifespan(app, app_path=app_path):
            lifespan_entered = True
            try:
                return action()
            except (WorkerStartupError, ImproperConfigurationError) as exc:
                cause = exc.__cause__ or exc
                logger.exception(
                    "Worker startup failed for %r: %s",
                    app_path,
                    cause,
                    exc_info=(type(cause), cause, cause.__traceback__),
                )
                return EXIT_STARTUP_FAILURE
    except Exception as exc:
        if lifespan_entered:
            raise
        detail = str(exc)
        logger.exception("Worker startup failed during lifespan startup for %r: %s", app_path, detail)
        return EXIT_STARTUP_FAILURE
