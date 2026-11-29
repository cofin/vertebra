---
type: Task
id: native-hot-paths:ch12:t07
chapter_id: ch12-a2a-native-grpc
title: Live grpcio test and latency benchmark
description: Run the official A2A gRPC stub against a live Vertebra server over cleartext HTTP/2 in embedded and SHM topologies, and record unary and per-event costs against the grpcio binding.
status: draft
state: completed
priority: high
verification_strategy: live-server-integration-test-and-benchmark-script
worksheet_format: compact
depends_on: ["native-hot-paths:ch12:t06"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - .agents/bundles/knowledge/workflow.md
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_vertebra_server.py
  - src/py/tests/unit/agent/test_a2a_grpc_binding.py
  - src/py/tests/integration/agent/a2a_conformance_app.py
  - tools/benchmarks/apps/data_grpc.py
files:
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_a2a_grpc_ingress.py
  - tools/benchmarks/a2a_grpc.py
tests:
  - src/py/tests/integration/server/test_a2a_grpc_ingress.py
  - src/py/tests/integration/server/test_vertebra_server.py
estimated_loc: 320
plan_revision: 1
plan_commit: null
commit: 6952595d
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec sections 1.2, 2.6, and 2.7
tags: [a2a, grpc, integration-test, benchmark]
---
# Live grpcio test and latency benchmark

## Objective & Scope Boundary

Prove the ingress binding with a real gRPC client and a real server process, and record the numbers R13 asks for. `grpcio` is installed by the `a2a` extra (`a2a-sdk[grpc,signing]` in `pyproject.toml`), so the test adds no dependency. This task writes tests and one benchmark script. It changes no production module. Contracts are fixed in the chapter spec. [^chapter-spec]

## Bounded Read Manifest

- `integration/server/conftest.py` — `live_vertebra_server`, `_STREAMING_FIXTURE_MODULE`, `_reserve_ephemeral_port`, `_wait_until_healthy`. The fixture already runs `embedded` and `shm`.
- `test_a2a_grpc_binding.py` — the assertions to mirror against the ingress.
- `a2a_conformance_app.py` — an A2A app module built from the plugin.

## Contracts & Edge Cases

Refactor `conftest.py` without changing the existing fixture's behavior:

```python
@contextlib.contextmanager
def launch_vertebra_server(
    module_source: str,
    topology: str,
    tmp_path_factory: pytest.TempPathFactory,
    *,
    extra_env: Mapping[str, str] | None = None,
) -> Iterator[LiveServerHandle]: ...
```

`live_vertebra_server` calls it with `_STREAMING_FIXTURE_MODULE`. A new module-scoped fixture `live_a2a_grpc_server`, parametrized over `embedded` and `shm`, calls it with an A2A app module and `extra_env={"VERTEBRA_H2C": "1"}`.

The A2A app module source:

- Builds the agent plugin with `A2ABindingsConfig(grpc_ingress=True, grpc_require_auth=True)` and a `CallableIdentitySource` that maps `x-fixture-caller` to `alice` or `bob` in tenant `stock`.
- Uses an executor that completes at once, except message id `subscribe`, which waits for a cross-thread gate opened by `POST /gate/open`.
- Uses an executor mode `burst:N` that emits N artifact updates, for the per-event benchmark.
- Exposes `GET /health` and `GET /subscriptions`, which returns the live subscriber count of the task service.

The health probe speaks HTTP/1.1 on the same port; `h2c.rs` detects the protocol per connection.

- The fixture skips when `find_server_binary` fails, as the existing fixture does.
- Each test uses `timeout=5` on every stub call so a missing trailer fails fast.

`tools/benchmarks/a2a_grpc.py` runs as `uv run --no-sync python -m tools.benchmarks.a2a_grpc`. It starts the same service twice: on `grpc.aio.Server` through `register_a2a_grpc`, and on a Vertebra subprocess with `grpc_ingress=True`. It prints one JSON object through `vertebra.utils.serializers`:

| Field | Meaning |
| --- | --- |
| `send_message_p50_us`, `send_message_p99_us` per binding | 2,000 sequential unary `SendMessage` calls after 200 warm-up calls |
| `stream_event_us` per binding | `(stream wall time - unary p50) / N` for `SendStreamingMessage` with `burst:500`, median of 20 streams |
| `topology`, `python`, `build` | Run conditions |

## Test Matrix

All tests live in `test_a2a_grpc_ingress.py`, use `grpc.aio.insecure_channel` and `A2AServiceStub`, and run once per topology.

| Test | Asserts |
| --- | --- |
| `test_ingress_unary_send_and_get_task` | `SendMessage` returns a completed task; `GetTask` returns it; trailing metadata status is OK |
| `test_ingress_scopes_tasks_to_caller` | Bob gets `NOT_FOUND`; no caller gets `UNAUTHENTICATED`; `a2a-version: 1.1` gets `FAILED_PRECONDITION` |
| `test_ingress_error_exposes_rich_status` | `status_from_call` on the `NOT_FOUND` error returns `ErrorInfo` with domain `a2a-protocol.org` |
| `test_ingress_streaming_message_ends_with_ok_trailers` | First event is `task`; last is a completed `status_update`; `await stream.code()` is OK |
| `test_ingress_subscribe_delivers_before_and_after_gate` | Snapshot arrives while the gate is closed; completion arrives after it opens; then `StopAsyncIteration` |
| `test_ingress_deadline_returns_deadline_exceeded` | `SubscribeToTask` with `timeout=0.3` on a gated task raises `DEADLINE_EXCEEDED` |
| `test_ingress_cancel_releases_subscription` | After `stream.cancel()`, `GET /subscriptions` returns zero within two seconds |
| `test_ingress_push_config_and_extended_card_methods` | The four push-config methods and `GetExtendedAgentCard` return the statuses the grpcio binding returns |
| `test_ingress_list_and_cancel_task` | `ListTasks` pages the caller's tasks; `CancelTask` on a gated task returns a canceled task |

Together with the first two rows, every one of the eleven methods is called at least once.

## Verification

```bash
make dev
uv run --no-sync pytest src/py/tests/integration/server/test_a2a_grpc_ingress.py src/py/tests/integration/server/test_vertebra_server.py -q
uv run --no-sync ruff check src/py/tests/integration/server tools/benchmarks/a2a_grpc.py
uv run --no-sync python -m tools.benchmarks.a2a_grpc
```

The pytest command finishes in under 60 seconds on a built tree; it starts two server processes per test module. `make dev` is needed once after t02 and t03.

## Acceptance Criteria

- All nine tests pass in both topologies with no skip on a tree where the server binary is built.
- `test_vertebra_server.py` still passes, which shows the fixture refactor kept behavior.
- The benchmark JSON for a release build (`make build`) is pasted into this worksheet under a `Measured` heading, with the grpcio binding as before and the ingress as after.
- Ingress `stream_event_us` is lower than the grpcio binding's. If ingress `send_message_p50_us` is higher, the worksheet says so and names the largest cost from a `py-spy` or `cProfile` capture.

## Notes & Discoveries

The nine A2A tests and the three native-route tests pass in both topologies, and the release-build benchmark is recorded under Measured.

- `conftest.py` has `launch_vertebra_server(module_source, topology, tmp_path_factory, *, extra_env)`; `live_vertebra_server` calls it. ch06's hub tests already use it.
- `test_a2a_grpc_ingress.py` defines `live_a2a_grpc_server` (the A2A app module and fixture live in the test module, next to the tests that read them) and the nine A2A tests. `GET /subscriptions` counts live `on_subscribe_to_task` generators through a wrapper the fixture app installs.
- The module also runs three native-route tests against a second fixture app (`live_grpc_routes_server`): unary OK and `GrpcError` trailers with `grpc-status-details-bin`, streaming OK trailers, deadline, and client cancel. They pass in both topologies (6 passed), which proves trailers, deadlines, and the close notice end to end.
- `PushNotificationDispatcher.enqueue` creates its drain task after it releases its delivery lock (`6952595d`, ch06 t11). Under the server's eager task factory the drain used to run inline and re-acquire the same lock, which hung every live A2A call. The live suite passes (24 tests).
- `test_vertebra_server.py` passes with the refactored fixture (32 tests, both topologies).
- `tools/benchmarks/a2a_grpc.py` runs both bindings, or one with `--binding grpcio|ingress`.

### Measured

`python -m tools.benchmarks.a2a_grpc` with `VERTEBRA_SERVER_BINARY` set to a release `vertebra-server` (`cargo build --release -p vertebra-http --bin vertebra-server --features python,tls,compression,http3`, linked to the venv Python) and a release `_vertebra` (`maturin develop --uv --release`), embedded topology, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 2.3 at start, no other work running. Two runs (the `build` field is the path of the release binary copied out of `src/rs/target/release`):

```json
{"grpcio":{"send_message_p50_us":563.0,"send_message_p99_us":791.7,"stream_event_us":58.49},"ingress":{"send_message_p50_us":357.6,"send_message_p99_us":467.8,"stream_event_us":39.36},"topology":"embedded","python":"3.12.13","build":"/private/tmp/claude-501/-Users-cody-Code-calderous-vertebra/6c09d0af-3245-4a3b-a96f-06a4ee324751/scratchpad/m/bin/vertebra-server-cur"}
{"grpcio":{"send_message_p50_us":561.4,"send_message_p99_us":700.3,"stream_event_us":58.42},"ingress":{"send_message_p50_us":372.4,"send_message_p99_us":486.8,"stream_event_us":39.19},"topology":"embedded","python":"3.12.13","build":"/private/tmp/claude-501/-Users-cody-Code-calderous-vertebra/6c09d0af-3245-4a3b-a96f-06a4ee324751/scratchpad/m/bin/vertebra-server-cur"}
```

The grpcio binding is the before and the ingress the after. Ingress `stream_event_us` (39.2 to 39.4) is lower than grpcio (58.4 to 58.5), and ingress `send_message_p50_us` (358 to 372) is also lower than grpcio (561 to 563), so no profile is required. The release build covers `_vertebra` and the server binary; the other extensions stay on their debug builds because the benchmark does not load them.

- Remaining: none.

[^chapter-spec]: [Chapter spec](../spec.md).
