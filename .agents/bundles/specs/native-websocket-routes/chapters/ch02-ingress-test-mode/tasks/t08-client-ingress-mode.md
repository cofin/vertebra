---
type: Task
id: "native-websocket-routes:ch02:t08"
chapter_id: ch02-ingress-test-mode
title: Test client ingress mode
description: Add realtime_transport and recheck_realtime_sockets to both test clients, run the ingress harness for the client's lifetime, and resolve ingress LiveState paths before native routes and mounts.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch02:t07", "native-websocket-routes:ch01:t13"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/_ingress.py
  - src/py/tests/unit/framework/test_live_state.py
files:
  - src/py/vertebra/testing/_client.py
  - src/py/tests/unit/testing/test_client_realtime_ingress.py
tests:
  - src/py/tests/unit/testing/test_client_realtime_ingress.py
estimated_loc: 190
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 814909c3cb8419b6b424a9252fc72ed1de381df1
last_verified_at: 2026-12-11T17:01:16Z
last_verified_commit: d0fec075a9b6a3cffbde476dc00efd64426740dc
verification_evidence: "pytest src/py/tests/unit/testing/ test_live_state.py: 280 passed; ruff, mypy, pyright clean"
sources:
  - id: test-client
    resource: repo:src/py/vertebra/testing/_client.py::_BaseTestClient
    title: "Client lifecycle and websocket target resolution"
  - id: upgrade-intercept
    resource: repo:src/rs/vertebra-http/src/response.rs
    title: "Realtime mounts match before the worker bridge"
tags: [testing, live-state, ingress, test-client]
---

## Objective & Scope Boundary

Expose ingress mode on both clients (R12) [^test-client]. The default `"asgi"` keeps every existing test unchanged.

## Bounded Read Manifest

- `_client.py`: `__init__`, enter and exit methods, `_prepare_websocket_target` (with the ch01 native step), `create_test_client`, `create_async_test_client`.
- `_ingress.py`: harness API (t06, t07).
- `test_live_state.py`: LiveState fixtures to copy.

## Contracts & Edge Cases

- `realtime_transport: Literal["asgi", "ingress"] = "asgi"` on both clients and both factories; other values raise `ValueError`.
- Ingress mode opens the harness after app startup and awaits `aclose()` before app shutdown.
- `_prepare_websocket_target` order in ingress mode: `harness.match(path)`, then the native router, then mounts. This matches the Rust order [^upgrade-intercept].
- `recheck_realtime_sockets()` returns the closed count; the async client's version is `async def`. Both raise `RuntimeError` in `"asgi"` mode or outside the client context. In ingress mode, `websocket_connect()` also raises `RuntimeError` outside the client context.
- Harness entry is all or nothing: a mount that fails to attach leaves every mount detached with its native sink, and the error propagates.
- Ingress sockets get `max_unread_frames=SOCKET_QUEUE_DEPTH`; other WebSocket targets stay unbounded.
- Ticket POSTs use normal HTTP dispatch; the bound sink stores grants in the harness table.
- Root-prefixed LiveState mounts keep the ASGI path, as on the server.
- With `extensions={}`, the harness target raises `ValueError` under `raise_server_exceptions=True` and closes `1011` otherwise; the docstring says so.

## Test Matrix

| Test | Client | Asserts |
| --- | --- | --- |
| `test_ingress_mode_ticket_socket_sync_exchange` | Sync | Ticket, upgrade, `SYNC_RESPONSE` |
| `test_async_ingress_mode_ticket_socket_sync_exchange` | Async | Same, awaited |
| `test_ingress_mode_reused_ticket_is_401` | Sync | Second upgrade denied 401 |
| `test_ingress_mode_insecure_without_loopback_opt_in_is_403` | Sync | `http://` base URL with `allow_insecure_loopback=False` |
| `test_ingress_mode_recheck_closes_revoked_socket` | Sync | Returns 1; close `1008` |
| `test_ingress_mode_nested_plugin_mount` | Sync | `/api/_live/doc` through the harness |
| `test_recheck_requires_ingress_mode` | Both | `RuntimeError` |
| `test_ingress_mode_leaves_mount_detached_after_exit` | Sync | A later `"asgi"` client stores tickets in `store` |
| `test_failed_ingress_open_leaves_mount_usable_over_asgi` | Sync | One mount at two prefixes; a later `"asgi"` socket opens |
| `test_ingress_websocket_needs_entered_client` | Both | `RuntimeError` before entry |
| `test_ingress_mode_root_mount_keeps_asgi_path` | Sync | Root mount stays unattached and answers over ASGI |
| `test_stalled_reader_lags_behind_room_and_closes_1013` | Async | 3000 publications, no reads: 65 frames, then `1013` |
| `test_reading_socket_keeps_up_with_room` | Async | 3000 publications with a reader: all arrive in order |
| `test_ingress_socket_without_http_response_extension` | Sync | `ValueError` or close `1011` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_client.py src/py/tests/unit/testing/test_client_realtime_ingress.py
uv run --no-sync ruff format --check src/py/vertebra/testing/_client.py src/py/tests/unit/testing/test_client_realtime_ingress.py
uv run --no-sync mypy src/py/vertebra/testing/_client.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client_realtime_ingress.py src/py/tests/unit/testing/test_client.py src/py/tests/unit/framework/test_live_state.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and existing client and LiveState tests pass unchanged.
- The new parameter and method carry `Args`, `Returns`, and `Raises` docstring sections.

## Notes & Discoveries

Both clients open the harness on entry, after lifespan startup when `run_lifespan=True`, and close it before lifespan shutdown. `IngressRealtimeHarness.publish` hands a call from another thread or event loop to the harness loop with `call_soon_threadsafe`; `test_publish_from_another_thread_reaches_waiting_socket` publishes from a second thread while a sync-client socket waits and records the thread each delivery runs on, so a delivery off the client loop fails every run. Commit `814909c3c` also changes `_ingress.py` for this hand-off. The async half of `test_recheck_requires_ingress_mode` is `test_async_recheck_requires_ingress_mode`, and an unknown `realtime_transport` raises `ValueError`.

[^test-client]: repo:src/py/vertebra/testing/_client.py::_BaseTestClient
[^upgrade-intercept]: repo:src/rs/vertebra-http/src/response.rs
