"""Unit tests for HealthProbeServer Prometheus /metrics exposition and worker probe CLI options."""

from __future__ import annotations

from typing import Any

import pytest
from click.testing import CliRunner

from vertebra.cli.workers import workers
from vertebra.server.lanes import LaneConfig, LaneMetrics, WorkerRunner
from vertebra.server.platform import HealthProbeServer, LameDuckController, ZPagesRegistry


class _RunnerStub:
    """Minimal WorkerRunner stand-in exposing lane configs and counters."""

    def __init__(self, lanes: dict[str, LaneConfig], metrics: dict[str, LaneMetrics]) -> None:
        self.lanes = lanes
        self.metrics = metrics


@pytest.mark.anyio
async def test_health_probe_prometheus_metrics_renders_lanes_and_backlog() -> None:
    """HealthProbeServer.render_prometheus_metrics formats lane counters, concurrency, and queue backlog."""
    lame_duck = LameDuckController()
    zpages = ZPagesRegistry("vertebra-worker", lame_duck=lame_duck)
    runner = _RunnerStub(
        lanes={
            "default": LaneConfig(queue_name="default", concurrency=8),
            'etl"quoted': LaneConfig(queue_name='etl"quoted', concurrency=2),
        },
        metrics={
            "default": LaneMetrics(queue_name="default", in_flight=3, processed_total=42, failed_total=1),
            'etl"quoted': LaneMetrics(queue_name='etl"quoted', in_flight=0, processed_total=7, failed_total=0),
        },
    )

    async def backlog_provider() -> dict[str, int]:
        return {"default": 12, "etl": 5}

    probe = HealthProbeServer(zpages, worker_runner=runner, metrics_provider=backlog_provider)
    output = await probe.render_prometheus_metrics()

    assert "# TYPE vertebra_worker_ready gauge\nvertebra_worker_ready 1" in output
    assert 'vertebra_worker_lane_in_flight{lane="default"} 3' in output
    assert 'vertebra_worker_lane_completed_total{lane="default"} 42' in output
    assert 'vertebra_worker_lane_failed_total{lane="default"} 1' in output
    assert 'vertebra_worker_lane_concurrency{lane="default"} 8' in output
    assert 'vertebra_worker_lane_completed_total{lane="etl\\"quoted"} 7' in output
    assert 'vertebra_worker_queue_backlog{queue="default"} 12' in output
    assert 'vertebra_worker_queue_backlog{queue="etl"} 5' in output

    lame_duck.enter_lame_duck()
    draining_output = await probe.render_prometheus_metrics()
    assert "vertebra_worker_ready 0" in draining_output


@pytest.mark.anyio
async def test_health_probe_prometheus_metrics_with_sync_provider_and_real_runner() -> None:
    """HealthProbeServer supports synchronous metrics_provider callbacks and real WorkerRunner instances."""
    zpages = ZPagesRegistry("vertebra-worker")
    runner = WorkerRunner([LaneConfig(queue_name="io", concurrency=4)])
    probe = HealthProbeServer(zpages, worker_runner=runner, metrics_provider=lambda: {"io": 9})
    output = await probe.render_prometheus_metrics()
    assert 'vertebra_worker_lane_concurrency{lane="io"} 4' in output
    assert 'vertebra_worker_queue_backlog{queue="io"} 9' in output


@pytest.mark.parametrize(
    ("extra_args", "expected_probe"),
    [
        ([], None),
        (["--health-probe-port", "9100"], ("127.0.0.1", 9100)),
        (["--health-probe-host", "0.0.0.0", "--health-probe-port", "9101"], ("0.0.0.0", 9101)),
        (["--health-probe-host", "0.0.0.0"], ("0.0.0.0", 8000)),
    ],
)
def test_workers_run_cli_wires_health_probe_options(
    monkeypatch: pytest.MonkeyPatch,
    extra_args: list[str],
    expected_probe: tuple[str, int] | None,
) -> None:
    """vtb workers run forwards --health-probe-host and --health-probe-port to execute_worker_cli."""
    captured: dict[str, Any] = {}

    def fake_execute(app_path: str, **kwargs: Any) -> int:
        captured["app_path"] = app_path
        captured.update(kwargs)
        return 0

    monkeypatch.setattr("vertebra.cli.workers.resolve_cli_app_path", lambda arg: arg or "demo:app")
    monkeypatch.setattr("vertebra.cli.workers.execute_worker_cli", fake_execute)

    result = CliRunner().invoke(workers, ["run", "demo:app", *extra_args])
    assert result.exit_code == 0, result.output
    assert captured["health_probe"] == expected_probe
