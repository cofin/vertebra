---
type: Task
id: "ch06:t08"
chapter_id: ch06-python-extensions-cli-build
title: "Accelerate gRPC unary dispatch and fix APEX sync races and client locks"
description: "Eliminate 2-task unary gRPC wrapper and unbounded health watch queue (+35-60%, -300 to -420 LOC); replace APEX 20k OrderedDict deep-copy/race, use direct decode, and lock AsyncHttpClient init (+40-80%, -200 to -300 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/extensions/grpc/registry.py
  - src/py/vertebra/extensions/grpc/discovery.py
  - src/py/vertebra/extensions/grpc/proto.py
  - src/py/vertebra/extensions/grpc/web_wire.py
  - src/py/vertebra/extensions/grpc/plugin.py
  - src/py/vertebra/extensions/apex/bridge.py
  - src/py/vertebra/extensions/apex/session.py
  - src/py/vertebra/extensions/apex/gateway.py
  - src/py/vertebra/extensions/apex/openapi.py
files:
  - src/py/vertebra/extensions/grpc/registry.py
  - src/py/vertebra/extensions/grpc/discovery.py
  - src/py/vertebra/extensions/grpc/proto.py
  - src/py/vertebra/extensions/grpc/web_wire.py
  - src/py/vertebra/extensions/grpc/plugin.py
  - src/py/vertebra/extensions/apex/bridge.py
  - src/py/vertebra/extensions/apex/session.py
  - src/py/vertebra/extensions/apex/gateway.py
  - src/py/vertebra/extensions/apex/openapi.py
tests:
  - src/py/tests/unit/extensions/grpc/test_grpc_disconnect.py
  - src/py/tests/unit/extensions/grpc/test_grpc_discovery.py
  - src/py/tests/unit/extensions/grpc/test_grpc_interceptors.py
  - src/py/tests/unit/extensions/grpc/test_grpc_native_routes.py
  - src/py/tests/unit/extensions/grpc/test_grpc_web_dispatch.py
  - src/py/tests/unit/extensions/apex/test_apex.py
  - src/py/tests/unit/extensions/apex/test_apex_gateway.py
  - src/py/tests/unit/extensions/apex/test_apex_ords.py
  - src/py/tests/unit/extensions/apex/test_apex_session.py
  - src/py/tests/unit/extensions/apex/test_apex_sync.py
estimated_loc: 380
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py
    title: "GrpcServiceRegistry two-task unary RPC lifecycle wrapper"
  - id: grpc-discovery
    resource: repo:src/py/vertebra/extensions/grpc/discovery.py
    title: "GrpcHealthService unbounded asyncio.Queue per Watch stream"
  - id: apex-bridge
    resource: repo:src/py/vertebra/extensions/apex/bridge.py
    title: "ApexOfflineSyncEngine 20k OrderedDict deep copy and lost-update race"
  - id: apex-session
    resource: repo:src/py/vertebra/extensions/apex/session.py
    title: "ApexSessionAuth two-step JSON decode/convert and to_builtins encode"
  - id: apex-gateway
    resource: repo:src/py/vertebra/extensions/apex/gateway.py
    title: "ApexGateway unlocked lazy AsyncHttpClient initialization"
  - id: apex-openapi
    resource: repo:src/py/vertebra/extensions/apex/openapi.py
    title: "ORDS transport unlocked lazy AsyncHttpClient initialization"
tags:
  - grpc
  - apex
  - concurrency
  - performance
  - debloat
---

# ch06:t08 — gRPC Fastpath & APEX Concurrency

## Objective & Scope Boundary

Eliminate unary gRPC task/closure overhead (`+35-60%`, `-300` to `-420` LOC) and bound health watch queues, while eliminating APEX's 20k-entry `OrderedDict` copy/race, double JSON decode, and unlocked `AsyncHttpClient` initialization (`+40-80%`, `-200` to `-300` LOC)[^ch06-spec].

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/{registry,discovery,proto,web_wire,plugin}.py`
- `src/py/vertebra/extensions/apex/{bridge,session,gateway,openapi}.py`

## Contracts & Edge Cases

1. **Direct unary gRPC execution (`grpc/registry.py`)**:
   - Remove the unconditional two-task (`work_task` + `receive_task`) and four-closure wrapper on unary RPCs in `_execute_with_lifecycle`[^grpc-registry].
   - Execute unary handlers directly in the current task (under `asyncio.timeout_at` only when `deadline_at is not None`), engaging a disconnect watcher only when the coroutine suspends on I/O or on streaming RPCs so `http.disconnect` cancellation still cancels long-running unary RPCs cleanly without paying two `create_task` spawns on fast unary calls.
   - Flatten `_run_interceptors` fast path when `not self._interceptors` without creating nested closure frames.
2. **Bounded health watch queue (`grpc/discovery.py`)**:
   - Replace unbounded `asyncio.Queue()` in `GrpcHealthService.watch_stream` with a bounded queue (`maxsize=64`)[^grpc-discovery].
   - When `set_status` or `shutdown` encounters a full watcher queue, drop the oldest queued status entry before `put_nowait` so slow watchers never leak memory and always receive the latest status plus the `None` shutdown sentinel.
3. **gRPC debloat (`-300` to `-420` LOC)**: Consolidate repeated descriptor/framing/codec helpers across `grpc/{registry,discovery,proto,web_wire,plugin}.py`.
4. **APEX overlay delta & lock discipline (`apex/bridge.py`)**:
   - Replace `OrderedDict(self._item_watermarks)` and `OrderedDict(self._etags)` deep copies in `ApexOfflineSyncEngine.sync_batch` with small per-batch overlay dicts (`delta_watermarks: dict[str, int]`, `delta_etags: dict[str, str]`) that fall back to the live bounded `OrderedDict`s on lookup[^apex-bridge].
   - Guard live `self._item_watermarks` and `self._etags` mutations across `register_etag()`, `record_server_item_write()`, and `sync_batch()` commit with a `threading.Lock` so concurrent sync writes during `await` are merged rather than overwritten (fixing the lost-update race)[^apex-bridge].
5. **Direct msgspec session codec (`apex/session.py`)**:
   - Encode `ApexHandoffClaims` directly with `encode_json_bytes(claims)` instead of `msgspec.to_builtins(claims)`[^apex-session].
   - Decode directly with `decode_json(raw_bytes, type=ApexHandoffClaims)` instead of two-step `decode_json` + `msgspec.convert`[^apex-session].
6. **Locked lazy `AsyncHttpClient` init (`apex/{gateway,openapi}.py`)**:
   - Guard lazy `AsyncHttpClient(follow_redirects=False)` creation in `ApexGateway._default_ords_transport`[^apex-gateway] and `_DefaultAsyncHttpORDSTransport.send_request`[^apex-openapi] with a per-instance `threading.Lock` (double-checked init) so concurrent tasks never leak orphaned HTTP clients.
7. **APEX debloat (`-200` to `-300` LOC)**: Deduplicate shared identifier validators, JSON schema helpers, and tool-registration wrappers across `apex/`.

## Test Matrix

| Scenario | Assertion |
|---|---|
| Fast unary gRPC RPC (with & without deadline) | Completes without spawning `work_task`/`receive_task` pair; returns exact response + trailers |
| Slow unary gRPC RPC with client `http.disconnect` | Cancels in-flight handler cleanly and sets `responder.disconnected = True` |
| `GrpcHealthService.watch_stream` with 500 rapid `set_status` calls before reader drains | Queue stays bounded (`<= 64`), delivers latest status, and terminates cleanly on `shutdown()` |
| `ApexOfflineSyncEngine` populated with 10,000 entries + concurrent `register_etag` during `sync_batch` | O(batch) allocation (no full copy) and concurrent `register_etag` survives `sync_batch` commit |
| `ApexSessionAuth` issue + verify roundtrip & malformed token rejection | Direct struct encode/decode preserves exact validation error handling |
| Concurrent `ApexGateway` / ORDS requests before first client init | Constructs exactly one `AsyncHttpClient` instance closed cleanly by `aclose()`/`close()` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/grpc src/py/vertebra/extensions/apex
uv run --no-sync mypy src/py/vertebra/extensions/grpc src/py/vertebra/extensions/apex
uv run --no-sync pytest src/py/tests/unit/extensions/grpc/test_grpc_disconnect.py src/py/tests/unit/extensions/grpc/test_grpc_discovery.py src/py/tests/unit/extensions/grpc/test_grpc_interceptors.py src/py/tests/unit/extensions/grpc/test_grpc_native_routes.py src/py/tests/unit/extensions/grpc/test_grpc_web_dispatch.py src/py/tests/unit/extensions/apex -q --tb=short
```

## Acceptance Criteria

- [ ] Unary gRPC dispatch eliminates the 2-task wrapper while preserving disconnect cancellation and deadlines.
- [ ] `GrpcHealthService` watch queues are bounded with coalescing and guaranteed shutdown wakeup.
- [ ] `ApexOfflineSyncEngine` uses locked delta overlays with zero 20k `OrderedDict` copy and zero lost-update race.
- [ ] `apex/session.py` uses direct msgspec struct encode/decode and `apex/{gateway,openapi}.py` lock `AsyncHttpClient` init.
- [ ] Combined LOC drops by `300-420` in `grpc/` and `200-300` in `apex/` with all unit tests passing.

[^ch06-spec]: `../spec.md`
[^grpc-registry]: `src/py/vertebra/extensions/grpc/registry.py`
[^grpc-discovery]: `src/py/vertebra/extensions/grpc/discovery.py`
[^apex-bridge]: `src/py/vertebra/extensions/apex/bridge.py`
[^apex-session]: `src/py/vertebra/extensions/apex/session.py`
[^apex-gateway]: `src/py/vertebra/extensions/apex/gateway.py`
[^apex-openapi]: `src/py/vertebra/extensions/apex/openapi.py`
