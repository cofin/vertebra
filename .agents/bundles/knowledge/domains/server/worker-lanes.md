---
type: Concept
title: "Multi-Lane Worker Runner"
description: "Admission-controlled background task worker lanes (LaneConfig, WorkerRunner) and vtb run worker modes."
status: stable
tags:
  - domains
  - server
  - worker-lanes
  - queues
  - cli
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-sync
    at: "2026-11-12T01:15:00Z"
    commit: c8722c76
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-server-lanes-py
    resource: repo:src/py/vertebra/server/lanes.py
    title: "Python implementation module (src/py/vertebra/server/lanes.py)"
  - id: src-cli-workers-py
    resource: repo:src/py/vertebra/cli/workers.py
    title: "Python implementation module (src/py/vertebra/cli/workers.py)"
  - id: src-cli-run-py
    resource: repo:src/py/vertebra/cli/run.py
    title: "Python implementation module (src/py/vertebra/cli/run.py)"
  - id: src-cli-dev-py
    resource: repo:src/py/vertebra/cli/dev.py
    title: "Python implementation module (src/py/vertebra/cli/dev.py)"
---

# Multi-Lane Worker Runner

<!-- truth: start -->
- **Canonical Server Module (`vertebra.server.lanes`)**: [`LaneConfig`](../../../../../src/py/vertebra/server/lanes.py)[^src-server-lanes-py], [`LaneMetrics`](../../../../../src/py/vertebra/server/lanes.py), and [`WorkerRunner`](../../../../../src/py/vertebra/server/lanes.py) live in `vertebra.server.lanes` alongside `QUEUE_SERVICE_STATE_KEY` (`"vertebra_queue_service"`), `parse_lanes`, `parse_lane_concurrency`, and `run_oneshot` (`vertebra.cli.workers` exports `execute_worker_cli`, `run_workers`, `workers`).
- **Co-Located, Worker-Only & Oneshot Execution**: `vtb run` and `vtb dev` support `--with-workers / --no-workers`, `--queues`, `--lane-concurrency` (e.g. `high=16,default=8,embeddings=2`), and `[tool.vertebra.workers]` in `pyproject.toml` to co-locate `WorkerRunner` inside the server lifecycle; `vtb run --worker-only` runs lanes with `HealthProbeServer` only, while `vtb run --oneshot-job <job> --payload <json>` executes standalone jobs.
<!-- truth: end -->

[`vertebra.server.lanes`](../../../../../src/py/vertebra/server/lanes.py) defines [`LaneConfig`](../../../../../src/py/vertebra/server/lanes.py), [`LaneMetrics`](../../../../../src/py/vertebra/server/lanes.py), and [`WorkerRunner`](../../../../../src/py/vertebra/server/lanes.py), which [`vertebra.cli.workers`](../../../../../src/py/vertebra/cli/workers.py)[^src-cli-workers-py] drives for admission-controlled background queues (`asyncio.Semaphore` isolation), co-located HTTP worker execution, `--worker-only` probe deployments, and oneshot job execution.

## 1. Domain Types (`server/lanes.py`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`LaneConfig`](../../../../../src/py/vertebra/server/lanes.py) | `vertebra.server.lanes` | Frozen `msgspec.Struct(gc=False, kw_only=True)` defining a queue lane's `queue_name`, `concurrency: int = 10`, `drain_timeout_s: float = 30.0`, and `lane_kind: TaskLane = "io"`. |
| [`LaneMetrics`](../../../../../src/py/vertebra/server/lanes.py) | `vertebra.server.lanes` | Frozen `msgspec.Struct(gc=False, kw_only=True)` tracking per-lane `in_flight`, `processed_total`, `failed_total`, and `dlq_total`. |
| [`WorkerRunner`](../../../../../src/py/vertebra/server/lanes.py) | `vertebra.server.lanes` | Manages per-lane `asyncio.Semaphore` pools, structured task names (`vertebra.worker.runner`, `vertebra.worker.lane.{lane}.{seq}`, `vertebra.worker.heartbeat.{lane}`, `vertebra.worker.shutdown`), visibility lease heartbeats (`heartbeat_interval_seconds=10.0`), stale-lease reaping (`reap_interval_seconds=60.0`), optional `CronScheduler` ticks, scoped DI `Container`, OTel `SpanExporter` spans, and in-flight tracking (`submit`, `process_once`, `run`, `stop`, `parse_lanes`, `parse_lane_concurrency`, `resolve_job`, `resolve_queue_service`, `run_oneshot`). |

## 2. Admission Control, Draining & Oneshot Execution

- **Lane Parsing (`WorkerRunner.parse_lanes`, `parse_lane_concurrency`)**: Splits comma-separated `--queues` (default `"default"`) and `--concurrency` (default `"10"`) or `lane=limit` assignments into a tuple of `LaneConfig` instances, clamping each lane's concurrency to `>= 1`, inferring `lane_kind` (`"cpu"`, `"agent"`, or `"io"`), and repeating the final concurrency limit when fewer limits than queues are provided.
- **Semaphore-Guarded Submission (`submit`)**: `runner.submit(queue_name, job_factory)` acquires the lane's `asyncio.Semaphore` (lazily creating `asyncio.Semaphore(10)` for unconfigured queue names) before invoking `job_factory()` and awaiting the result if awaitable. Submissions while stopping raise `RuntimeError`.
- **Graceful Drain (`stop`)**: Sets `_stopping = True`, transitions `lame_duck.enter_lame_duck()`, and waits up to `max(lane.drain_timeout_s)` (default `30.0` seconds) for all in-flight `asyncio.Task` instances to finish.
- **Oneshot Job Execution (`resolve_job`, `run_oneshot`)**: Resolves a named callable from `app.state["vertebra_jobs"]` or `app.jobs`, enters `app.lifespan()` when callable, awaits the job, and returns exit code `0` on success or `1` on missing job / unhandled exception.

## 3. CLI Integration (`cli/workers.py`)

- **[`execute_worker_cli`](../../../../../src/py/vertebra/cli/workers.py)** (invoked by `vtb run APP --worker-only` and `vtb run APP --oneshot-job <job>`): Sets `LITESTAR_APP` and `VERTEBRA_APP`, imports `APP` via `import_app`, enters lifespan via `enter_app_server_lifespan` (and non-`App` async `app.lifespan()` when callable), resolves `queue_service = WorkerRunner.resolve_queue_service(app)`, attaches `WorkerRunner`, `LameDuckController`, `ZPagesRegistry` (registering `"worker"` loop for `/taskz` and optional `VERTEBRA_LOOP_TELEMETRY` sampling), and optional `HealthProbeServer` (`health_probe=(host, port)` for `vtb run --worker-only`) to `app.state`, runs `await runner.run(install_signal_handlers=True)` continuously when `run_until_stopped=oneshot_job is None`, drains via `runner.stop()` on shutdown, and executes `--oneshot-job` tasks through `WorkerRunner.run_oneshot`.

Provenance sources: [^src-cli-run-py], [^src-cli-dev-py].

[^src-server-lanes-py]: `src/py/vertebra/server/lanes.py` — Python implementation module (src/py/vertebra/server/lanes.py).
[^src-cli-workers-py]: `src/py/vertebra/cli/workers.py` — Python implementation module (src/py/vertebra/cli/workers.py).
[^src-cli-run-py]: `src/py/vertebra/cli/run.py` — Python implementation module (src/py/vertebra/cli/run.py).
[^src-cli-dev-py]: `src/py/vertebra/cli/dev.py` — Python implementation module (src/py/vertebra/cli/dev.py).
