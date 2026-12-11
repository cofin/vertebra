---
type: Spec
flow_id: testclient-mounts-websockets
title: TestClient Mount and WebSocket Coverage Closure
description: Pin the shipped TestClient mount dispatch and websocket_connect behavior for LiveStatePlugin, nested mounts, and mounted SSE, and document the in-process WebSocket dispatch path.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
current_task: testclient-mounts-websockets:t01
plan_revision: 2
plan_commit: 06acb8fb6
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-315
    resource: https://github.com/cofin/vertebra/issues/315
    title: "TestClient support for WebSocket upgrades and mounted ASGI sub-apps"
  - id: async-test-client
    resource: repo:src/py/vertebra/testing/_client.py::AsyncTestClient
    title: "Async in-process test client with mount dispatch and websocket_connect"
  - id: sync-test-client
    resource: repo:src/py/vertebra/testing/_client.py::SyncTestClient
    title: "Sync in-process test client with mount dispatch and websocket_connect"
  - id: dispatch-http-mount
    resource: repo:src/py/vertebra/testing/_mounts.py::dispatch_http_mount
    title: "ASGI, WSGI, and RSGI mount drivers used by the test clients"
  - id: resolve-ws-mount
    resource: repo:src/py/vertebra/testing/_websocket.py::resolve_websocket_mount
    title: "Recursive leaf ASGI WebSocket mount resolution"
  - id: async-ws-session
    resource: repo:src/py/vertebra/testing/_websocket.py::AsyncWebSocketTestSession
    title: "In-process ASGI WebSocket session driver"
  - id: live-plugin
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStatePlugin
    title: "Init plugin that mounts LiveStateTicketMount at app construction"
  - id: live-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: "Ticket route, ASGI socket path, and ingress socket methods"
  - id: ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "Worker bridge from ingress WebSocket operations to ASGI apps"
  - id: realtime-connections
    resource: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
    title: "Worker side of ingress-served LiveState sockets"
  - id: asgi-www-spec
    resource: https://asgi.readthedocs.io/en/latest/specs/www.html
    title: "ASGI HTTP and WebSocket message format"
tags: [testing, websocket, mounts, live-state, test-client]
---

<!-- truth: start -->
- Most of issue #315 already ships in `vertebra.testing` (release 0.12.0, credited in `docs/changelog/index.md`). The issue text describes 0.11.0 and is out of date. [^issue-315]
- `SyncTestClient` and `AsyncTestClient` already match mounts by longest segment-boundary prefix and pick the target type (`Vertebra`, ASGI, WSGI, RSGI). They strip the prefix and set `root_path`, and with `run_lifespan=True` they run mount lifespans in LIFO order. [^sync-test-client] [^async-test-client] [^dispatch-http-mount]
- `websocket_connect(url, *, subprotocols, params, headers, cookies, client, extensions, handshake_timeout)` already exists on both clients. It yields `SyncWebSocketTestSession` / `AsyncWebSocketTestSession` with text/bytes/JSON send and receive, `close`, `accepted_subprotocol`, `close_code`, and `close_reason`. [^async-ws-session]
- Vertebra has no native Python WebSocket route type. A WebSocket reaches Python only through the Rust ingress, via one of two worker bridges. [^ws-bridge] [^realtime-connections]
- Bridge 1: `AsgiWebSocketRegistry` drives mounted ASGI apps.
- Bridge 2: `RealtimeConnections` drives `LiveStateTicketMount` through `open_socket` / `socket_frame` / `recheck_socket` / `close_socket`.
- The test client calls the mounted ASGI callable directly with an ASGI 3.0 `websocket` scope, so it needs no Rust shim. For `LiveStateTicketMount` it runs the mount's ASGI socket path, which keeps tickets in `store` and has no ingress grant table. [^resolve-ws-mount] [^live-mount] [^asgi-www-spec]
- `LiveStatePlugin` mounts its `LiveStateTicketMount` in an `on_app_ready` callback while `Vertebra.__init__` runs, so the test client sees it like any `app.mount(...)` target. [^live-plugin]
- An exploratory script confirmed four more behaviors that have no tests yet:
  - `LiveStatePlugin` ticket plus upgrade.
  - The same flow inside a nested `Vertebra` mount.
  - `iter_sse()` on a multi-chunk SSE response from a mounted ASGI app.
  - `iter_sse()` on SSE from a nested `Vertebra` app.
- This spec adds regression tests for those gaps. It also documents the dispatch path and LiveState testing recipe, and fills in the public `websocket_connect` docstrings.
- Behavior in production code does not change. Request handling is not touched.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue #315 asks `vertebra.testing` to do two things. First, dispatch HTTP and SSE requests to `app.mount(...)` sub-apps, including `LiveStatePlugin` at `/_live`. Second, open in-process WebSocket sessions with `websocket_connect(...)`. [^issue-315]

Both capabilities exist in code today, and 101 tests in `src/py/tests/unit/testing/test_client.py` pass. Some paths still have no tests, and the docs do not explain how the test client reaches WebSocket code.

Objectives:

- Pin `LiveStatePlugin` (not only a hand-mounted `LiveStateTicketMount`) through ticket POST, WebSocket upgrade, binary `StateDeltaFrame` exchange, and `401`/`403` denials or `4401`/`4403` close codes.
- Pin `LiveStatePlugin` inside a nested `Vertebra` mount, where the ticket binds the accumulated mount root.
- Pin SSE responses from a mounted ASGI app (multi-chunk `more_body`) and from a nested `Vertebra` app through `TestResponse.iter_sse()`.
- Pin `WebSocketDenialError(404)` for WebSocket requests that resolve to a WSGI mount or a native HTTP route.
- Document the dispatch path, the LiveState recipe, and the `extensions={}` switch between HTTP denial and close-code denial.

### 1.2 Upstream Execution Baseline

Where the issue and the code disagree, this spec follows the code.

| Issue claim (0.11.0) | Code today | Evidence |
| --- | --- | --- |
| Test client dispatches only root-router routes | Dispatches `Vertebra`, ASGI, WSGI, RSGI, and lazy string mounts by longest segment-boundary prefix; native routes win over mounts unless a catch-all `:path` route is less specific | `_BaseTestClient._resolve_mount_override`, `resolve_test_mount`, `match_mount_prefix` |
| No mount lifespans | `MountLifespanManager` starts `Vertebra` and ASGI mount lifespans and shuts them down LIFO, unwinding on failure | `_mounts.py` |
| No `websocket_connect` | Sync context manager on `SyncTestClient`, async context manager on `AsyncTestClient` | `_client.py`, `_websocket.py` |
| `POST /_live/ticket` unreachable | Works over HTTPS base URLs or `allow_insecure_loopback` | `test_sync_client_live_state_ticket_mount_dispatch` |
| No close-code inspection | `WebSocketDisconnect.code` and `ws.close_code` keep `4401`, `4403`, `1013` | `test_sync_client_live_state_ticket_mount_websocket_end_to_end` |
| Native Vertebra WebSocket routes | No such route type exists; the Litestar converter lists WebSocket decorators as unconvertible | `docs/usage/litestar-migration.md`, `framework/_app.py` |
| Client class named `TestClient` | Public names are `SyncTestClient` and `AsyncTestClient` | `vertebra.testing.__all__` |

Untested paths confirmed working by a throwaway script run on `flow-specs` at `7f7970d5b`:

| Path | Observed result |
| --- | --- |
| `Vertebra(plugins=[LiveStatePlugin(mount)])` ticket POST + upgrade + `SYNC_REQUEST` | `200`, accepted `vertebra.livestate.v1`, `SYNC_RESPONSE` |
| Same plugin app mounted at `/api` under a root `Vertebra` | Ticket at `/api/_live/ticket`, socket at `/api/_live/doc` accepted |
| Mounted ASGI SSE with two `http.response.body` chunks | `iter_sse()` yields both events, sync and async |
| Nested `Vertebra` async-generator SSE route | `iter_sse()` yields both events |
| WebSocket to a native HTTP route path or WSGI/RSGI mount | `WebSocketDenialError`, `status_code == 404` |

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Test clients | `src/py/vertebra/testing/_client.py::SyncTestClient`, `::AsyncTestClient` | Public API, in-process | `docs/usage/testing.md`, `knowledge/testing/polyglot-test-matrix.md` |
| Mount drivers | `src/py/vertebra/testing/_mounts.py::dispatch_http_mount`, `::compile_test_mounts` | Internal, in-process | `knowledge/testing/polyglot-test-matrix.md` |
| WebSocket sessions | `src/py/vertebra/testing/_websocket.py::AsyncWebSocketTestSession`, `::resolve_websocket_mount` | Public session types, in-process ASGI driver | `docs/usage/testing.md` |
| LiveState mount and plugin | `src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount`, `::LiveStatePlugin` | Public API, ASGI callable plus ingress methods | `docs/usage/queues-and-realtime.md`, `knowledge/domains/framework/live-state.md` |
| Production WebSocket bridges | `src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry`, `src/py/vertebra/server/_realtime.py::RealtimeConnections` | Remote-owned (Rust ingress), not driven by the test client | `knowledge/domains/framework/live-state.md` |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` section 6, In-Process Test Clients.
- `.agents/bundles/knowledge/domains/framework/live-state.md` (ticket route, ingress grant store, ASGI fallback).
- `.agents/bundles/knowledge/domains/framework/routing-and-app.md` (`Vertebra.mount`, `on_app_ready`).
- `.agents/skills/python-framework/SKILL.md` (no inline `#` comments, Google docstrings, centralized serializers).
- `.agents/skills/review-tests/SKILL.md` (observable assertions, fault paths, `@pytest.mark.anyio`).

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1**: Tests drive `LiveStatePlugin`-registered mounts through `SyncTestClient` and `AsyncTestClient`. They cover ticket POST, ticket-subprotocol upgrade, `SYNC_REQUEST` to `SYNC_RESPONSE`, HTTP `401`/`403` denials, and `4401`/`4403` close codes with `extensions={}`.
- **R2**: A test drives a `LiveStatePlugin` app mounted under a parent `Vertebra` prefix. The ticket and the socket both resolve under the accumulated root path.
- **R3**: Tests read `iter_sse()` events from a multi-chunk SSE response served by a mounted ASGI app and by a nested `Vertebra` app, sync and async.
- **R4**: A test asserts `WebSocketDenialError` with `status_code == 404` when a WebSocket URL resolves to a native HTTP route or a WSGI mount.
- **R5**: `docs/usage/testing.md` covers four points:
  - Vertebra has no native WebSocket routes.
  - `websocket_connect` targets mounted ASGI apps and `LiveStateTicketMount` / `LiveStatePlugin`.
  - The LiveState ticket-and-socket recipe.
  - Mounted SSE buffering.
- **R6**: The public `websocket_connect` docstrings on both clients carry Google-style `Args`, `Yields`, and `Raises` sections.
- **R7**: The `polyglot-test-matrix.md` and `live-state.md` knowledge chapters state that the test client drives the ASGI socket path, and that the ingress bridges are covered by server tests.

### 2.2 Public Signatures (existing, unchanged)

The signatures below exist today. R6 rewrites only the docstrings.

```python
class SyncTestClient(_BaseTestClient):
    @contextlib.contextmanager
    def websocket_connect(
        self,
        url: str,
        *,
        subprotocols: Sequence[str] = (),
        params: Mapping[str, Any] | Sequence[tuple[str, Any]] | str | None = None,
        headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
        cookies: Mapping[str, str] | None = None,
        client: tuple[str, int] | None = None,
        extensions: Mapping[str, Mapping[str, Any]] | None = None,
        handshake_timeout: float | None = 5.0,
    ) -> Iterator[SyncWebSocketTestSession]:
        """Open a synchronous in-process WebSocket session against a mounted ASGI application.

        Args:
            url: Absolute or base-relative URL; the scheme selects ``ws`` or ``wss``.
            subprotocols: Offered subprotocols, sent as ``Sec-WebSocket-Protocol``.
            params: Query parameters appended to ``url``.
            headers: Request headers merged over client defaults.
            cookies: Cookies merged over the client cookie jar for this handshake.
            client: Peer address placed in the scope; defaults to the client setting.
            extensions: ASGI scope extensions; ``None`` advertises ``websocket.http.response``
                and ``{}`` makes servers deny with close codes instead of HTTP responses.
            handshake_timeout: Seconds to wait for accept, close, or denial; ``None`` waits forever.

        Yields:
            The accepted session, closed with code ``1000`` on exit.

        Raises:
            WebSocketDenialError: The path matches no ASGI mount or the server denied the upgrade with an HTTP response.
            WebSocketDisconnect: The server closed before accepting, or the application raised
                before accepting with ``raise_server_exceptions=False`` (code ``1011``).
            Exception: The application raised before accepting with ``raise_server_exceptions=True``;
                the original exception propagates unchanged.
            RuntimeError: Called inside a running event loop.
            TimeoutError: The handshake did not finish within ``handshake_timeout``.
        """
```

`AsyncTestClient.websocket_connect` has the same parameters. It is an `@contextlib.asynccontextmanager` yielding `AsyncWebSocketTestSession` and does not raise `RuntimeError` for a running loop. The pre-accept application error behavior on both clients is pinned by `test_sync_client_websocket_server_exception_propagation`.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| Test code | `SyncTestClient.websocket_connect` / `AsyncTestClient.websocket_connect` | `_BaseTestClient._prepare_websocket_target` |
| `_prepare_websocket_target` | `resolve_websocket_mount(compiled_mounts, path)` | `CompiledTestMount.children` for nested `Vertebra` mounts |
| `_prepare_websocket_target` | `build_websocket_scope(...)` | Client cookie jar, merged headers, mount `lifespan_state` |
| `AsyncWebSocketTestSession.connect` | ASGI callable `(scope, receive, send)` | `LiveStateTicketMount.__call__` or any ASGI app |
| `LiveStateTicketMount._websocket` | `store.consume(...)`, `resolve_room`, `LiveStateRoom.handle_client_frame` | `MemoryRealtimeTicketStore` (no ingress grant table) |
| Test code | `client.post("/_live/ticket")` | `dispatch_http_mount` (ASGI) to `LiveStateTicketMount._http` |
| Rust ingress (production only) | `AsgiWebSocketRegistry.handle` / `RealtimeConnections` | Same ASGI app / `LiveStateTicketMount.open_socket` family |

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Expected behavior | Covered by |
| --- | --- | --- |
| Ticket POST over plain `http://testserver` without loopback opt-in | `403` | Existing test |
| Upgrade without ticket, default extensions | `WebSocketDenialError(401)` | t01 (plugin variant) |
| Upgrade without ticket, `extensions={}` | `WebSocketDisconnect(code=4401)` | t01 (plugin variant) |
| Upgrade from a disallowed origin, default extensions | `WebSocketDenialError(403)` | t01 (plugin variant) |
| Upgrade from a disallowed origin, `extensions={}` | `WebSocketDisconnect(code=4403)` | t01 (plugin variant) |
| Epoch lookup unavailable, `extensions={}` | `WebSocketDisconnect(code=1013)` | t01 (plugin variant) |
| Ticket reused for a second upgrade | `401` denial (grant consumed) | t01 nested test |
| WebSocket URL resolves to a WSGI mount | `WebSocketDenialError(404)` | t01 |
| WebSocket URL resolves to a native HTTP route | `WebSocketDenialError(404)` | t01 |
| Mounted ASGI SSE with `more_body=True` chunks | Buffered body; `iter_sse()` returns every event | t01 |
| Infinite SSE stream from a mount | Buffers until the app returns; tests must use finite streams | Documented in t02 |

### 2.5 Acceptance Scenarios

1. Given `Vertebra(plugins=[LiveStatePlugin(mount)])` and `SyncTestClient(app, base_url="https://api.example.test")`, a ticket POST with an allowed origin and bearer token returns `200` with a `ticket`. Then `websocket_connect("/_live/doc", subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{ticket}"))` accepts `vertebra.livestate.v1`, and a `SYNC_REQUEST` frame yields a `SYNC_RESPONSE` frame.
2. Given the same app under `AsyncTestClient`, the same exchange succeeds with awaited session calls.
3. Given a root `Vertebra` that mounts the plugin app at `/api`, the ticket from `/api/_live/ticket` opens `/api/_live/doc`, and a second upgrade with the same ticket raises `WebSocketDenialError(401)`.
4. Given a mounted ASGI app streaming two SSE chunks, `client.get("/events/stream").iter_sse()` returns `[{"event": "tick", "data": "1"}, {"event": "message", "data": "2"}]` on both clients.
5. Given a nested `Vertebra` app with an async-generator SSE route, `iter_sse()` returns both events.
6. Given a WSGI mount at `/legacy` and a native `GET /native` route, `websocket_connect` on either path raises `WebSocketDenialError` with `status_code == 404`.

### 2.6 Alternatives Considered

| Option | Depth / locality / adapters | Decision |
| --- | --- | --- |
| **A. Drive the mounted ASGI callable in-process (current code)** | One adapter: the ASGI 3.0 scope. Matches production `AsgiWebSocketRegistry`, which also calls the ASGI app. Covers `LiveStateTicketMount` through its ASGI socket path. | Keep. Add coverage and docs only. |
| B. Python shim that emulates the ingress realtime ops (`open_socket`, `socket_frame`, `recheck_socket`, `close_socket`) | Rust owns origin, ticket, and grant checks on that path, and `realtime_grant_put` needs the native grant table. A shim would reimplement Rust policy in Python and test a copy. | Reject. Server tests (`test_realtime_dispatch.py`) already cover the ingress operations. |
| C. Add native `@app.websocket` routes plus a test-client driver | New public framework surface, a Rust routing change, and offload-plan work. It goes beyond issue #315, which targets mounts. | Reject for this spec. It needs its own spec if wanted. |

### 2.7 Non-Goals / Out-of-Scope

- Native Vertebra WebSocket route types or decorators.
- Driving the Rust ingress realtime bridge (`attach_ingress`, `REALTIME_HANDLER_ID`) or the ASGI WebSocket bridge from the test client.
- WebSocket sessions against RSGI mounts. Production `_build_asgi_websocket_registry` serves only ASGI mounts, so the test client's `404` matches the server.
- Incremental (unbuffered) streaming of mounted SSE responses.
- Changes to `_mounts.py`, `_websocket.py`, or `realtime_auth.py` behavior.

### 2.8 Failure Modes / Invariants

- Production request paths are untouched. Only test files, docs, knowledge chapters, and two docstrings change.
- New tests use public seams only: `SyncTestClient`, `AsyncTestClient`, `LiveStatePlugin`, `LiveStateTicketMount`, `StateDeltaFrame`. They do not mock the system under test.
- Async tests use `@pytest.mark.anyio`. Tests use no wall-clock sleeps.
- No test asserts versions, `__all__` snapshots, or frozen/slotted type traits.
- If a new test fails, record the defect under the t01 worksheet's `## Notes & Discoveries` heading and route it through `/flow:revise`. Do not patch production code inside t01.

## 3. Documentation & OKF Knowledge Plan

[0/4 files documented]

- [ ] `docs/usage/testing.md` — Testing Mounted Sub-Applications gains a mounted-SSE bullet. Testing WebSocket Endpoints gains three things: a dispatch-path paragraph (no native WebSocket routes, ASGI and LiveState mounts only, `404` for other targets), the `extensions={}` close-code switch, and a `LiveStatePlugin` ticket-and-socket example.
- [ ] `docs/usage/queues-and-realtime.md` — the "Other ASGI servers" subsection links to the testing recipe. It also states that in-process tests run this ASGI socket path.
- [ ] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — section 6 records the dispatch path, `LiveStatePlugin` and nested-mount coverage, mounted SSE buffering, and `404` for WSGI/RSGI/native targets.
- [ ] `.agents/bundles/knowledge/domains/framework/live-state.md` — adds an in-process testing bullet. It says the test client runs the ASGI socket path with `store`, and that the ingress operations are covered by `src/py/tests/unit/server/test_realtime_dispatch.py`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task |
| --- | --- |
| R1 | `testclient-mounts-websockets:t01` |
| R2 | `testclient-mounts-websockets:t01` |
| R3 | `testclient-mounts-websockets:t01` |
| R4 | `testclient-mounts-websockets:t01` |
| R5 | `testclient-mounts-websockets:t02` |
| R6 | `testclient-mounts-websockets:t02` |
| R7 | `testclient-mounts-websockets:t02` |

## 5. Implementation Plan

- [ ] testclient-mounts-websockets:t01 — Regression tests for LiveStatePlugin, nested LiveState mounts, mounted SSE, and 404 WebSocket denials (tasks/t01-mount-and-livestate-regression-tests.md)
- [ ] testclient-mounts-websockets:t02 — Testing docs, realtime docs, knowledge chapters, and websocket_connect docstrings (tasks/t02-testing-docs-and-knowledge.md)

t02 depends on t01, so the docs describe behavior the tests pin. Neither task edits Rust or TypeScript, so neither needs `make dev`.

**Chapter / Phase Recovery Checkpoint** (Python only, about 30s measured):

```bash
uv run --no-sync ruff check src/py/tests/unit/testing/test_client.py src/py/vertebra/testing/_client.py
uv run --no-sync ruff format --check src/py/tests/unit/testing/test_client.py src/py/vertebra/testing/_client.py
uv run --no-sync mypy src/py/vertebra/testing/_client.py src/py/tests/unit/testing/test_client.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py -q --tb=short
flow okf validate .agents/bundles
```

## 6. Current State & Remaining Plan Snapshot

- The mount dispatch, mount lifespans, `websocket_connect`, and LiveState ticket mount support exist and pass 101 tests in `test_client.py`.
- Remaining: t01 adds regression tests for the four untested paths, and t02 documents the dispatch path and LiveState testing recipe.
- When both tasks complete, issue #315's acceptance criteria are met by shipped code with tests and docs.

[^issue-315]: https://github.com/cofin/vertebra/issues/315
[^async-test-client]: repo:src/py/vertebra/testing/_client.py::AsyncTestClient
[^sync-test-client]: repo:src/py/vertebra/testing/_client.py::SyncTestClient
[^dispatch-http-mount]: repo:src/py/vertebra/testing/_mounts.py::dispatch_http_mount
[^resolve-ws-mount]: repo:src/py/vertebra/testing/_websocket.py::resolve_websocket_mount
[^async-ws-session]: repo:src/py/vertebra/testing/_websocket.py::AsyncWebSocketTestSession
[^live-plugin]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStatePlugin
[^live-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
[^ws-bridge]: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
[^realtime-connections]: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
[^asgi-www-spec]: https://asgi.readthedocs.io/en/latest/specs/www.html
