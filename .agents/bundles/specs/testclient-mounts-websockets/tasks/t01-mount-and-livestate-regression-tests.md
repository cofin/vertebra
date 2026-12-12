---
type: Task
id: testclient-mounts-websockets:t01
chapter_id: null
title: Regression tests for LiveStatePlugin, nested LiveState mounts, mounted SSE, and 404 WebSocket denials
description: Pin shipped test-client behavior that has no coverage yet, through public seams in the canonical test-client module.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/unit/testing/test_client.py
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/_websocket.py
  - src/py/vertebra/testing/_mounts.py
  - src/py/vertebra/framework/realtime_auth.py
files:
  - src/py/tests/unit/testing/test_client.py
tests:
  - src/py/tests/unit/testing/test_client.py
estimated_loc: 150
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sync-test-client
    resource: repo:src/py/vertebra/testing/_client.py::SyncTestClient
    title: Sync in-process test client
  - id: async-test-client
    resource: repo:src/py/vertebra/testing/_client.py::AsyncTestClient
    title: Async in-process test client
  - id: live-plugin
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStatePlugin
    title: LiveState init plugin
  - id: live-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: LiveState ticket mount
tags: [testing, websocket, live-state, sse, regression]
---

## Objective & Scope Boundary

Add regression tests for requirements R1 through R4 in the root `spec.md`. Every test goes in `src/py/tests/unit/testing/test_client.py`.

The behavior already works, so each test passes on first run. If any assertion fails, stop. Record the failure under `## Notes & Discoveries` and route it through `/flow:revise`. Do not edit production code in this task.

## Bounded Read Manifest

- `src/py/tests/unit/testing/test_client.py`: read these helpers and tests and reuse them:
  - `_TicketLiveState`
  - `_make_asgi_echo_app`
  - `_make_wsgi_echo_app`
  - `_build_live_state_ws_app`
  - `test_sync_client_live_state_ticket_mount_websocket_end_to_end`
  - `test_async_client_live_state_ticket_mount_websocket_end_to_end`
  - `test_websocket_cookie_forwarding_and_unmatched_404`
  - `test_sync_client_streaming_and_sse_responses`
- `src/py/vertebra/framework/realtime_auth.py`: `LiveStatePlugin.__init__`, `on_app_init`, `_mount_on_app`.
- `src/py/vertebra/testing/_websocket.py`: `resolve_websocket_mount`, which returns `None` for WSGI and RSGI leaves.

## Contracts & Edge Cases

- **LiveState plugin variant**: Add a keyword-only `via_plugin: bool = False` parameter to `_build_live_state_ws_app`. When it is `True`, return `Vertebra(plugins=[LiveStatePlugin(mount)])` instead of calling `app.mount("/_live", mount)`.
  - Parametrize both existing end-to-end tests with `@pytest.mark.parametrize("via_plugin", [False, True])` and pass the value through.
  - The existing assertions then cover the plugin path. They check ticket `200`, the accepted `vertebra.livestate.v1`, `SYNC_REQUEST` to `SYNC_RESPONSE`, `401`/`403` HTTP denials, `4401`/`4403` close codes, and `1013` in the sync test.
  - Import `LiveStatePlugin` into the existing `vertebra.framework.realtime_auth` import block.
- **Nested plugin mount**: Add `test_sync_client_nested_live_state_plugin_mount`.
  - Build `inner = _build_live_state_ws_app(via_plugin=True)` and `outer = Vertebra()`, then call `outer.mount("/api", inner)`.
  - Use `SyncTestClient(outer, base_url="https://api.example.test")`.
  - Reuse `auth_headers` and `origin_headers` from the end-to-end tests. The ticket POST needs the allowed origin plus the bearer token, or it returns `403`/`401`. The upgrade needs the origin header, or it returns `403`.
  - POST to `/api/_live/ticket`, then open `/api/_live/doc` with the ticket subprotocol and assert `SYNC_RESPONSE`.
  - Open a second upgrade with the same ticket and assert `WebSocketDenialError` with `status_code == 401`, because the grant was consumed.
- **Mounted SSE**: Add a local ASGI app that sends `http.response.start` with `content-type: text/event-stream`. It then sends `b"event: tick\ndata: 1\n\n"` with `more_body=True` and `b"data: 2\n\n"` with `more_body=False`. Mount it at `/events` with `protocol="asgi"`.
  - Add a nested `Vertebra` sub-app at `/sub` whose async-generator route `/tick` returns `(200, [("content-type", "text/event-stream")], gen())` and yields two events.
  - Add `test_sync_client_mounted_sse_responses` and `test_async_client_mounted_sse_responses` (`@pytest.mark.anyio`). Each asserts exact `iter_sse()` lists for both mounts and checks the `content-type` header.
- **404 WebSocket denials**: Add `test_websocket_denies_wsgi_mount_and_native_route_with_404`.
  - Build an app with a native `@app.get("/native")` route and `app.mount("/legacy", _make_wsgi_echo_app("legacy"), protocol="wsgi")`.
  - Assert that `websocket_connect("/native")` and `websocket_connect("/legacy/socket")` each raise `WebSocketDenialError` with `status_code == 404`.
- Tests must not use `time.sleep` or mocks of `vertebra.testing`, and must not add inline `#` comments. Each test gets a one-line docstring.

## Test Matrix

| Test | Client | Asserts |
| --- | --- | --- |
| `test_sync_client_live_state_ticket_mount_websocket_end_to_end[via_plugin=True]` | Sync | Existing assertions on plugin-registered mount |
| `test_async_client_live_state_ticket_mount_websocket_end_to_end[via_plugin=True]` | Async | Existing assertions plus no leaked tasks |
| `test_sync_client_nested_live_state_plugin_mount` | Sync | Ticket and socket under `/api/_live`, `SYNC_RESPONSE`, reused ticket `401` |
| `test_sync_client_mounted_sse_responses` | Sync | `iter_sse()` events from ASGI and nested `Vertebra` mounts |
| `test_async_client_mounted_sse_responses` | Async | Same as sync |
| `test_websocket_denies_wsgi_mount_and_native_route_with_404` | Sync | `WebSocketDenialError.status_code == 404` for both targets |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/testing/test_client.py
uv run --no-sync ruff format --check src/py/tests/unit/testing/test_client.py
uv run --no-sync mypy src/py/tests/unit/testing/test_client.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py -q --tb=short
```

## Acceptance Criteria

- All tests in the matrix exist and pass, and the 101 existing tests still pass.
- Only `src/py/tests/unit/testing/test_client.py` changes.
- Ruff, Ruff format, and Mypy report no issues on the file.

## Notes & Discoveries

None yet. Record here any assertion that fails against current behavior, with the observed result.

[^sync-test-client]: repo:src/py/vertebra/testing/_client.py::SyncTestClient
[^async-test-client]: repo:src/py/vertebra/testing/_client.py::AsyncTestClient
[^live-plugin]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStatePlugin
[^live-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
