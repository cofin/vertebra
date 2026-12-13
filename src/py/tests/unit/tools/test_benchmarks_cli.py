"""Unit tests for benchmark tooling, free-threaded guards, and regression detection."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from click.testing import CliRunner
from tools.benchmarks.baseline import BaselineRecord, compare_baselines
from tools.benchmarks.cli import _build_load_config, _build_target_hooks, _select_driver, cli
from tools.benchmarks.micro import (
    ArrowIpcBenchResult,
    benchmark_arrow_ipc_stream,
    benchmark_broker_lease_checkout,
    benchmark_cache_memory_get_set,
    benchmark_dispatch_compiled_async_batch,
    benchmark_dispatch_compiled_batch,
    benchmark_host_fastpath_dispatch,
    benchmark_live_room_broadcast_projected,
    benchmark_live_room_broadcast_unprojected,
    run_all_micro_benchmarks,
)
from tools.benchmarks.runner import EphemeralTlsCertHook
from tools.benchmarks.scenarios import SCENARIOS
from tools.benchmarks.targets import ALL_TARGETS, VERTEBRA_TARGETS, _ft_run

from vertebra._vertebra import submit_batch_raw
from vertebra.extensions.starlette.fastpath import DirectRouteDispatcher as StarletteDirectRouteDispatcher
from vertebra.server import _dispatch


@pytest.mark.parametrize(("name", "port", "scheme"), [("vtb-h2c", 8023, "http"), ("vtb-h2-tls", 8024, "https")])
def test_http2_targets_use_h2load(name: str, port: int, scheme: str) -> None:
    assert name in VERTEBRA_TARGETS
    target = ALL_TARGETS[name]
    assert target.protocol == "http2"
    assert target.transport == "native"
    scenario = SCENARIOS["plaintext"]
    driver = _select_driver(target, scenario)
    assert driver == "h2load"
    url, config = _build_load_config(target, scenario, driver_name=driver, duration=2, concurrency=4, rate=None)
    assert url == config.url == f"{scheme}://127.0.0.1:{port}/plaintext"
    hooks = _build_target_hooks(target)
    if scheme == "https":
        assert len(hooks) == 1
        assert isinstance(hooks[0], EphemeralTlsCertHook)
    else:
        assert not hooks
        assert target.env["VERTEBRA_H2C"] == "1"


def test_run_without_measurements_fails(tmp_path: Path) -> None:
    output = tmp_path / "results.jsonl"
    result = CliRunner().invoke(cli, ["run", "-t", "vtb-h2c", "--protocol", "grpc", "-o", str(output)])
    assert result.exit_code == 1
    assert "No benchmark results collected" in result.output
    assert not output.exists()


def test_ft_run_missing_binary_raises_file_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _ft_run raises FileNotFoundError when the free-threaded binary does not exist."""
    monkeypatch.setattr(
        "tools.benchmarks.targets._ft_server_binary",
        lambda: "/tmp/nonexistent-path-to-vertebra-server-ft",
    )
    with pytest.raises(FileNotFoundError, match="Free-threaded server binary not found"):
        _ft_run("test-arg")


def test_micro_benchmarks_emit_expected_keys() -> None:
    """Verify run_all_micro_benchmarks executes and populates all required metrics."""
    with patch("tools.benchmarks.micro.measure_import_statement_ms", return_value=12.5) as mock_measure:
        suite = run_all_micro_benchmarks(iterations=5)

    expected_samples = {
        "request_headers_materialization",
        "asgi_scope_build_and_copy",
        "asgi_dispatch_batch",
        "dispatch_compiled_batch",
        "dispatch_compiled_async_batch",
        "params_extract_invoke",
        "di_guard_invoke",
        "host_fastpath_dispatch",
        "cache_memory_get_set",
        "broker_lease_checkout",
        "wsgi_environ_items",
        "rsgi_scope_build",
        "response_construct",
        "serializers_msgpack_json",
        "provider_stream_openai_chat",
        "live_room_broadcast_unprojected",
        "live_room_broadcast_projected",
    }
    assert set(suite.samples.keys()) == expected_samples

    for name in expected_samples:
        sample = suite.samples[name]
        assert sample.iterations == 5
        assert sample.median_ns > 0
        assert sample.p99_ns >= sample.median_ns
        assert sample.ops_per_sec > 0

    assert suite.import_ms == {
        "import_vertebra_ms": 12.5,
        "import_vertebra_framework_ms": 12.5,
        "import_vertebra_app_ms": 12.5,
    }
    assert [call.args[0] for call in mock_measure.call_args_list] == [
        "import vertebra",
        "import vertebra.framework",
        "from vertebra import Vertebra, get",
    ]


def test_baseline_check_fails_on_3pct_throughput_drop_or_5pct_p99_increase() -> None:
    """Verify compare_baselines detects throughput drops > 3% and latency increases > 5%."""
    baseline = BaselineRecord(
        name="pre-refactor",
        commit="edceea6",
        timestamp="2026-10-22T00:00:00Z",
        criterion_ns_per_iter={"spsc::throughput": 100.0},
        micro_ops_per_sec={"request_headers_materialization": 1000.0},
        micro_p99_ns={"request_headers_materialization": 200.0},
        import_ms={"import_vertebra_ms": 25.0},
        e2e_rps={"vtb-embedded-native::plaintext": 50000.0},
    )

    clean_current = BaselineRecord(
        name="current",
        commit="edceea6",
        timestamp="2026-10-22T01:00:00Z",
        criterion_ns_per_iter={"spsc::throughput": 102.0},
        micro_ops_per_sec={"request_headers_materialization": 990.0},
        micro_p99_ns={"request_headers_materialization": 205.0},
        import_ms={"import_vertebra_ms": 26.0},
        e2e_rps={"vtb-embedded-native::plaintext": 49000.0},
    )
    assert compare_baselines(baseline, clean_current) == []

    regressed_throughput = BaselineRecord(
        name="current",
        commit="edceea6",
        timestamp="2026-10-22T01:00:00Z",
        criterion_ns_per_iter={"spsc::throughput": 100.0},
        micro_ops_per_sec={"request_headers_materialization": 900.0},
        micro_p99_ns={"request_headers_materialization": 200.0},
        import_ms={"import_vertebra_ms": 25.0},
        e2e_rps={"vtb-embedded-native::plaintext": 50000.0},
    )
    regs_tp = compare_baselines(baseline, regressed_throughput)
    assert len(regs_tp) == 1
    assert (
        "REGRESSION [micro_ops_per_sec] request_headers_materialization: -10.00% exceeds -3.00% threshold" in regs_tp[0]
    )

    regressed_latency = BaselineRecord(
        name="current",
        commit="edceea6",
        timestamp="2026-10-22T01:00:00Z",
        criterion_ns_per_iter={"spsc::throughput": 110.0},
        micro_ops_per_sec={"request_headers_materialization": 1000.0},
        micro_p99_ns={"request_headers_materialization": 220.0},
        import_ms={"import_vertebra_ms": 27.5},
        e2e_rps={"vtb-embedded-native::plaintext": 50000.0},
    )
    regs_lat = compare_baselines(baseline, regressed_latency)
    assert len(regs_lat) == 3
    assert any("criterion_ns_per_iter" in r and "+10.00% exceeds +5.00% threshold" in r for r in regs_lat)
    assert any("micro_p99_ns" in r and "+10.00% exceeds +5.00% threshold" in r for r in regs_lat)
    assert any("import_ms" in r and "+10.00% exceeds +5.00% threshold" in r for r in regs_lat)


def test_benchmark_arrow_ipc_stream_smoke() -> None:
    """Verify benchmark_arrow_ipc_stream returns positive open and iterate metrics for both workloads."""
    result = benchmark_arrow_ipc_stream(
        tiny_batches=4,
        tiny_rows_per_batch=4,
        large_batches=2,
        large_rows_per_batch=16,
        columns=5,
        iterations=1,
        rounds=1,
        warmup_rounds=0,
    )
    assert isinstance(result, ArrowIpcBenchResult)
    for workload in (result.tiny_batches, result.large_batches):
        assert workload.payload_bytes > 0
        for sample in (workload.open_sample, workload.iterate_sample):
            assert sample.median_ns > 0
            assert sample.p99_ns >= sample.median_ns
            assert sample.ops_per_sec > 0


def test_benchmark_arrow_ipc_stream_missing_pyarrow_returns_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify benchmark_arrow_ipc_stream returns None when pyarrow is unavailable."""

    def _fake_import_optional(name: str) -> object | None:
        if name == "pyarrow":
            return None
        return object()

    monkeypatch.setattr("tools.benchmarks.micro.import_optional", _fake_import_optional)
    assert benchmark_arrow_ipc_stream(iterations=1, rounds=1, warmup_rounds=0) is None


def test_dispatch_compiled_batch_uses_native_batch_submit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify dispatch_compiled_batch runs the native batch submit fast path over 8 requests."""
    batch_lengths: list[int] = []

    def spy_submit_batch_raw(items: list[Any]) -> None:
        batch_lengths.append(len(items))
        submit_batch_raw(items)

    monkeypatch.setattr(_dispatch, "submit_batch_raw", spy_submit_batch_raw)
    sample = benchmark_dispatch_compiled_batch(iterations=2)

    assert sample.name == "dispatch_compiled_batch"
    assert sample.median_ns > 0
    assert sample.ops_per_sec > 0
    assert len(batch_lengths) == 14
    assert all(length == 8 for length in batch_lengths)


def test_dispatch_compiled_async_batch_uses_native_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """Guarded handlers follow the native async batch path."""
    batches: list[list[int]] = []
    drive = _dispatch.drive_native_batch

    def record(items: list[Any], **kwargs: Any) -> Any:
        batches.append([item[0] for item in items])
        return drive(items, **kwargs)

    monkeypatch.setattr(_dispatch, "drive_native_batch", record)
    sample = benchmark_dispatch_compiled_async_batch(iterations=2)
    assert sample.name == "dispatch_compiled_async_batch"
    assert sample.median_ns > 0
    assert sample.ops_per_sec > 0
    assert batches == [list(range(1, 9))] * 14


def test_cache_memory_and_broker_lease_benchmarks() -> None:
    """Verify cache_memory_get_set and broker_lease_checkout succeed with positive timings."""
    cache_sample = benchmark_cache_memory_get_set(iterations=2)
    broker_sample = benchmark_broker_lease_checkout(iterations=2)

    assert cache_sample.name == "cache_memory_get_set"
    assert cache_sample.median_ns > 0
    assert cache_sample.ops_per_sec > 0
    assert broker_sample.name == "broker_lease_checkout"
    assert broker_sample.median_ns > 0
    assert broker_sample.ops_per_sec > 0


@pytest.mark.parametrize(
    ("bench", "expected_name"),
    [
        (benchmark_live_room_broadcast_unprojected, "live_room_broadcast_unprojected"),
        (benchmark_live_room_broadcast_projected, "live_room_broadcast_projected"),
    ],
    ids=["unprojected", "projected"],
)
def test_live_room_broadcast_benchmarks_report_samples(bench: Any, expected_name: str) -> None:
    """Verify each LiveStateRoom broadcast benchmark reports a named sample with positive timings."""
    sample = bench(iterations=2)

    assert sample.name == expected_name
    assert sample.iterations == 2
    assert sample.median_ns > 0
    assert sample.ops_per_sec > 0


def test_host_fastpath_dispatch_returns_response_tuple(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify host_fastpath_dispatch returns (status, headers, body) tuples rather than None."""
    outcomes: list[Any] = []
    real_dispatch = StarletteDirectRouteDispatcher.dispatch

    async def spy_dispatch(self: StarletteDirectRouteDispatcher, *args: Any, **kwargs: Any) -> Any:
        outcome = await real_dispatch(self, *args, **kwargs)
        outcomes.append(outcome)
        return outcome

    monkeypatch.setattr(StarletteDirectRouteDispatcher, "dispatch", spy_dispatch)
    sample = benchmark_host_fastpath_dispatch(iterations=1)

    assert sample.name == "host_fastpath_dispatch"
    assert sample.median_ns > 0
    assert sample.ops_per_sec > 0
    assert len(outcomes) >= 1
    for outcome in outcomes:
        assert isinstance(outcome, tuple)
        assert len(outcome) == 3
        status, headers, body = outcome
        assert status == 200
        assert isinstance(headers, list)
        assert isinstance(body, (bytes, memoryview))
