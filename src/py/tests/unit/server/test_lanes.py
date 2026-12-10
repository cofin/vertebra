"""Unit tests for multi-lane admission-controlled worker runner and CLI commands."""

import asyncio
import contextlib
import importlib
import inspect
from collections.abc import AsyncGenerator, Callable, Sequence
from types import SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra.cli.run import run
from vertebra.framework import Vertebra
from vertebra.framework.di import Provider
from vertebra.framework.queues import (
    LaneConfig,
    QueueConfig,
    QueueService,
    WorkerRunner,
)
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY
from vertebra.typing import ImproperConfigurationError


def _load_litestar_worker_test_primitives() -> tuple[Any, Callable[..., Callable[[Callable[..., Any]], Any]]]:
    """Load Litestar and get or fallback doubles when optional extra is absent."""
    try:
        mod = importlib.import_module("litestar")
    except ImportError:

        def get_stub(path: str, **_kwargs: Any) -> Callable[[Callable[..., Any]], Any]:
            def wrap(fn: Callable[..., Any]) -> Any:
                return SimpleNamespace(paths={path}, http_methods={"GET"}, fn=fn)

            return wrap

        class LitestarStub:
            __slots__ = ("_on_shutdown", "_on_startup", "routes", "state")

            def __init__(
                self,
                route_handlers: Sequence[Any] | None = None,
                *,
                on_startup: Sequence[Callable[..., Any]] | None = None,
                on_shutdown: Sequence[Callable[..., Any]] | None = None,
                **_kwargs: Any,
            ) -> None:
                self.routes = list(route_handlers or ())
                self._on_startup = tuple(on_startup or ())
                self._on_shutdown = tuple(on_shutdown or ())
                self.state: dict[str, Any] = {}

            @contextlib.asynccontextmanager
            async def lifespan(self) -> AsyncGenerator[None]:
                for hook in self._on_startup:
                    res = hook()
                    if inspect.isawaitable(res):
                        await res
                try:
                    yield
                finally:
                    for hook in self._on_shutdown:
                        res = hook()
                        if inspect.isawaitable(res):
                            await res

        return LitestarStub, get_stub
    else:
        return mod.Litestar, mod.get


Litestar, get = _load_litestar_worker_test_primitives()


def test_parse_worker_lanes_matches_queues_and_concurrency() -> None:
    """Verify WorkerRunner.parse_lanes parses comma-separated queues and concurrency limits."""
    lanes = WorkerRunner.parse_lanes("default,etl,notifications", "10,2,5", drain_timeout_s=15.0)
    assert len(lanes) == 3
    assert lanes[0] == LaneConfig(queue_name="default", concurrency=10, drain_timeout_s=15.0)
    assert lanes[1] == LaneConfig(queue_name="etl", concurrency=2, drain_timeout_s=15.0)
    assert lanes[2] == LaneConfig(queue_name="notifications", concurrency=5, drain_timeout_s=15.0)

    single_conc = WorkerRunner.parse_lanes("default,etl", "4")
    assert [lane.concurrency for lane in single_conc] == [4, 4]


@pytest.mark.anyio
async def test_multi_lane_worker_runner_isolates_lane_concurrency() -> None:
    """Verify WorkerRunner enforces independent per-lane concurrency semaphores and drains cleanly."""
    lanes = WorkerRunner.parse_lanes("default,etl", "3,1", drain_timeout_s=5.0)
    runner = WorkerRunner(lanes)

    active_by_lane: dict[str, int] = {"default": 0, "etl": 0}
    peak_by_lane: dict[str, int] = {"default": 0, "etl": 0}
    completed: list[str] = []
    default_full = asyncio.Event()
    etl_entered = asyncio.Event()
    release_jobs = asyncio.Event()

    async def make_job(lane_name: str, job_id: str) -> None:
        active_by_lane[lane_name] += 1
        peak_by_lane[lane_name] = max(peak_by_lane[lane_name], active_by_lane[lane_name])
        if lane_name == "default" and active_by_lane["default"] == 3:
            default_full.set()
        if lane_name == "etl":
            etl_entered.set()
        await release_jobs.wait()
        active_by_lane[lane_name] -= 1
        completed.append(f"{lane_name}:{job_id}")

    tasks = [
        runner.submit("etl", lambda: make_job("etl", "e1")),
        runner.submit("etl", lambda: make_job("etl", "e2")),
        runner.submit("default", lambda: make_job("default", "d1")),
        runner.submit("default", lambda: make_job("default", "d2")),
        runner.submit("default", lambda: make_job("default", "d3")),
    ]
    await asyncio.wait_for(asyncio.gather(default_full.wait(), etl_entered.wait()), timeout=2.0)
    assert active_by_lane["etl"] == 1
    assert active_by_lane["default"] == 3
    release_jobs.set()
    await asyncio.gather(*tasks)
    await runner.stop()

    assert peak_by_lane["etl"] == 1
    assert peak_by_lane["default"] == 3
    assert len(completed) == 5


@pytest.mark.anyio
async def test_run_oneshot_job_executes_inside_app_lifespan() -> None:
    """Verify WorkerRunner.run_oneshot enters app lifespan, runs the named job, and returns exit code 0."""
    events: list[str] = []

    async def on_startup() -> None:
        events.append("startup")

    async def on_shutdown() -> None:
        events.append("shutdown")

    async def rebuild_search_index() -> None:
        events.append("job:rebuild_search_index")

    @get("/healthz", sync_to_thread=False)
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    app = Litestar(
        route_handlers=[healthz],
        on_startup=[on_startup],
        on_shutdown=[on_shutdown],
    )
    app.state["vertebra_jobs"] = {"rebuild_search_index": rebuild_search_index}

    code = await WorkerRunner.run_oneshot(app, "rebuild_search_index")
    assert code == 0
    assert events == ["startup", "job:rebuild_search_index", "shutdown"]

    missing_code = await WorkerRunner.run_oneshot(app, "unknown_job")
    assert missing_code == 1


def test_vtb_run_worker_only_and_oneshot_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify vtb run --worker-only and vtb run --oneshot-job --payload dispatch cleanly."""
    recorded: dict[str, Any] = {}

    def fake_execute_worker_cli(
        app_path: str,
        *,
        queues: str = "default",
        concurrency: str = "10",
        drain_timeout_s: float = 30.0,
        oneshot_job: str | None = None,
        payload: Any = None,
        run_until_stopped: bool = False,
        health_probe: tuple[str, int] | None = None,
    ) -> int:
        recorded["app_path"] = app_path
        recorded["queues"] = queues
        recorded["concurrency"] = concurrency
        recorded["drain_timeout_s"] = drain_timeout_s
        recorded["oneshot_job"] = oneshot_job
        recorded["payload"] = payload
        recorded["run_until_stopped"] = run_until_stopped
        recorded["health_probe"] = health_probe
        return 0

    monkeypatch.setattr("vertebra.cli.workers.execute_worker_cli", fake_execute_worker_cli)
    cli_runner = CliRunner()
    res = cli_runner.invoke(
        run,
        [
            "example.app:app",
            "--worker-only",
            "--queues",
            "default,etl",
            "--lane-concurrency",
            "default=10,etl=2",
            "--drain-timeout",
            "20000",
            "--no-banner",
        ],
    )
    assert res.exit_code == 0, res.output
    assert recorded == {
        "app_path": "example.app:app",
        "queues": "default,etl",
        "concurrency": "10,2",
        "drain_timeout_s": 20.0,
        "oneshot_job": None,
        "payload": None,
        "run_until_stopped": True,
        "health_probe": ("127.0.0.1", 8000),
    }

    oneshot_recorded: dict[str, Any] = {}

    def fake_oneshot_worker_cli(
        app_path: str,
        *,
        oneshot_job: str | None = None,
        payload: Any = None,
        **_kwargs: object,
    ) -> int:
        assert oneshot_job is not None
        oneshot_recorded["app_path"] = app_path
        oneshot_recorded["job_name"] = oneshot_job
        oneshot_recorded["payload"] = payload
        return 0

    monkeypatch.setattr("vertebra.cli.workers.execute_worker_cli", fake_oneshot_worker_cli)
    run_res = cli_runner.invoke(
        run,
        ["example.app:app", "--oneshot-job", "sync_catalog", "--payload", '{"full":true}', "--no-banner"],
    )
    assert run_res.exit_code == 0, run_res.output
    assert oneshot_recorded == {"app_path": "example.app:app", "job_name": "sync_catalog", "payload": {"full": True}}


@pytest.mark.parametrize(
    "target_kind",
    ["direct", "dict_state", "attr_state"],
)
def test_resolve_queue_service_supported_targets(target_kind: str) -> None:
    """WorkerRunner.resolve_queue_service resolves direct QueueService and dict/attr state keys."""
    qs = QueueService()
    if target_kind == "direct":
        target: Any = qs
    elif target_kind == "dict_state":
        target = SimpleNamespace(state={QUEUE_SERVICE_STATE_KEY: qs})
    else:
        target = SimpleNamespace(state=SimpleNamespace(**{QUEUE_SERVICE_STATE_KEY: qs}))

    assert WorkerRunner.resolve_queue_service(target) is qs


@pytest.mark.parametrize(
    "bad_target",
    [
        SimpleNamespace(state={}),
        SimpleNamespace(state={QUEUE_SERVICE_STATE_KEY: "not-a-queue-service"}),
        SimpleNamespace(state=SimpleNamespace()),
        SimpleNamespace(),
    ],
)
def test_resolve_queue_service_rejects_missing_or_invalid_targets(bad_target: Any) -> None:
    """WorkerRunner.resolve_queue_service raises ImproperConfigurationError for missing or wrong-typed bindings."""
    with pytest.raises(ImproperConfigurationError, match="vertebra_queue_service"):
        WorkerRunner.resolve_queue_service(bad_target)


def test_resolve_queue_service_missing_error_mentions_state_key_and_queue_plugin() -> None:
    """Missing QueueService error cites both vertebra_queue_service and QueuePlugin."""
    app = Vertebra()
    with pytest.raises(ImproperConfigurationError) as exc_info:
        WorkerRunner.resolve_queue_service(app)
    message = str(exc_info.value)
    assert QUEUE_SERVICE_STATE_KEY in message
    assert "QueuePlugin" in message


def test_resolve_queue_service_from_di_type_and_named_keys() -> None:
    """WorkerRunner.resolve_queue_service resolves app-scoped QueueService registered only in DI."""
    type_svc = QueueService(QueueConfig(backend_url="memory://"))
    app_by_type = Vertebra(
        dependencies={QueueService: Provider.value(type_svc, key=QueueService, scope="app")},
    )
    assert QUEUE_SERVICE_STATE_KEY not in app_by_type.state
    assert WorkerRunner.resolve_queue_service(app_by_type) is type_svc

    named_svc = QueueService(QueueConfig(backend_url="memory://"))
    app_by_name = Vertebra(
        dependencies={"queue_service": Provider.value(named_svc, key="queue_service", scope="app")},
    )
    assert QUEUE_SERVICE_STATE_KEY not in app_by_name.state
    assert WorkerRunner.resolve_queue_service(app_by_name) is named_svc

    app_both = Vertebra(
        dependencies={
            QueueService: Provider.value(type_svc, key=QueueService, scope="app"),
            "queue_service": Provider.value(named_svc, key="queue_service", scope="app"),
        },
    )
    assert WorkerRunner.resolve_queue_service(app_both) is type_svc

    state_svc = QueueService(QueueConfig(backend_url="memory://"))
    app_state_priority = Vertebra(
        state={QUEUE_SERVICE_STATE_KEY: state_svc},
        dependencies={QueueService: Provider.value(type_svc, key=QueueService, scope="app")},
    )
    assert WorkerRunner.resolve_queue_service(app_state_priority) is state_svc


@pytest.mark.parametrize("scope", ["request", "handler"])
def test_resolve_queue_service_rejects_non_app_scoped_di_provider(scope: str) -> None:
    """Non-app-scoped DI QueueService providers raise ImproperConfigurationError."""
    svc = QueueService(QueueConfig(backend_url="memory://"))
    app = Vertebra(
        dependencies={QueueService: Provider.value(svc, key=QueueService, scope=scope)},
    )
    with pytest.raises(ImproperConfigurationError, match="app-scoped"):
        WorkerRunner.resolve_queue_service(app)


def test_resolve_queue_service_rejects_async_di_provider() -> None:
    """Async app-scoped DI QueueService providers raise ImproperConfigurationError."""
    svc = QueueService(QueueConfig(backend_url="memory://"))

    async def provide_queue() -> QueueService:
        return svc

    app = Vertebra(
        dependencies={QueueService: Provider(provide_queue, key=QueueService, scope="app")},
    )
    with pytest.raises(ImproperConfigurationError, match="QueuePlugin"):
        WorkerRunner.resolve_queue_service(app)


@pytest.mark.parametrize("dep_key", [QueueService, "queue_service"])
def test_resolve_queue_service_rejects_wrong_type_di_provider(dep_key: Any) -> None:
    """App-scoped DI providers returning a non-QueueService raise ImproperConfigurationError."""
    app = Vertebra(
        dependencies={dep_key: Provider.value("not-a-queue-service", key=dep_key, scope="app")},
    )
    with pytest.raises(ImproperConfigurationError, match="expected QueueService"):
        WorkerRunner.resolve_queue_service(app)
