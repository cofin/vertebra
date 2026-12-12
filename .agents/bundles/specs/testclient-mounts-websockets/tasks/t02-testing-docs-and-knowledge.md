---
type: Task
id: testclient-mounts-websockets:t02
chapter_id: null
title: Testing docs, realtime docs, knowledge chapters, and websocket_connect docstrings
description: Document the in-process WebSocket dispatch path, the LiveState testing recipe, and mounted SSE buffering, and complete the public websocket_connect docstrings.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [testclient-mounts-websockets:t01]
read_set:
  - docs/usage/testing.md
  - docs/usage/queues-and-realtime.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - src/py/vertebra/testing/_client.py
  - src/py/tests/unit/testing/test_client.py
files:
  - docs/usage/testing.md
  - docs/usage/queues-and-realtime.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - src/py/vertebra/testing/_client.py
tests: []
estimated_loc: 110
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
  - id: ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: Production ASGI WebSocket bridge
tags: [docs, testing, websocket, live-state, okf]
---

## Objective & Scope Boundary

Meet R5, R6, and R7 from the root `spec.md`. Edit only the files listed in `files:`.

The `_client.py` edit changes docstrings only: no signatures, logic, or imports. Write in plain present tense. Do not mention the issue number, specs, tasks, or planning anywhere in `docs/**`.

## Bounded Read Manifest

- `docs/usage/testing.md`: sections "Streaming and Server-Sent Events", "Testing Mounted Sub-Applications", and "Testing WebSocket Endpoints".
- `docs/usage/queues-and-realtime.md`: the "Other ASGI servers" subsection.
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`: the truth block and section 6.
- `.agents/bundles/knowledge/domains/framework/live-state.md`: the truth block and the ticket, upgrade, and "Other ASGI servers" bullets.
- `src/py/vertebra/testing/_client.py`: `SyncTestClient.websocket_connect` and `AsyncTestClient.websocket_connect`.
- The t01 tests in `src/py/tests/unit/testing/test_client.py` are the source for the docs example.

## Contracts & Edge Cases

- **Docstrings (R6)**: Replace both one-line `websocket_connect` docstrings with the Google-style text in root `spec.md` section 2.2.
  - On the async client, drop the `RuntimeError` entry and say the method yields `AsyncWebSocketTestSession`.
  - Keep the `Exception` entry on both clients: an application error before accept propagates unchanged with `raise_server_exceptions=True`. Keep the `WebSocketDisconnect` entry's `1011` case for `raise_server_exceptions=False`. `test_sync_client_websocket_server_exception_propagation` pins both.
- **`docs/usage/testing.md` (R5)**:
  - In "Testing Mounted Sub-Applications", add one bullet: streamed and SSE responses from mounted ASGI and nested `Vertebra` apps are buffered into `TestResponse`. `iter_sse()` reads them, and tests must use finite streams.
  - Open "Testing WebSocket Endpoints" with a short paragraph. Vertebra apps declare no WebSocket routes directly. `websocket_connect` drives mounted ASGI apps, including inside nested `Vertebra` mounts, and `LiveStateTicketMount` / `LiveStatePlugin` with an in-process ASGI scope. WebSocket URLs that resolve to a WSGI or RSGI mount, a native HTTP route, or nothing raise `WebSocketDenialError` with status `404`.
  - Add a bullet on `extensions=`. The default scope advertises `websocket.http.response`, so `LiveStateTicketMount` denies with HTTP `401`/`403` (`WebSocketDenialError`), matching the ingress's pre-upgrade rejections. Passing `extensions={}` makes it close with `4401`/`4403` (`WebSocketDisconnect`).
  - Add a `LiveStatePlugin` example built from the t01 plugin test: `Vertebra(plugins=[LiveStatePlugin(mount)])`, an HTTPS `base_url`, a ticket POST, `websocket_connect` with `("vertebra.livestate.v1", f"vertebra.ticket.{ticket}")`, and a `SYNC_REQUEST` / `SYNC_RESPONSE` exchange with `StateDeltaFrame`.
    - Use placeholder credentials such as `test-token-placeholder`.
    - Before committing, run the snippet as a script in the session scratchpad.
  - Add one sentence: the test client runs the mount's ASGI socket path with its `store`, not the ingress grant table.
- **`docs/usage/queues-and-realtime.md`**: In "Other ASGI servers", add a sentence saying `SyncTestClient` and `AsyncTestClient` run this ASGI socket path, and link to `testing.md#testing-websocket-endpoints`.
- **`polyglot-test-matrix.md` (R7)**: Extend the section 6 WebSocket bullet with four facts:
  - The client calls the mounted ASGI callable directly, and Vertebra has no native WebSocket route type.
  - `LiveStatePlugin` and nested-mount coverage exist.
  - Targets other than ASGI and LiveState mounts deny with `404`.
  - Mounted SSE is buffered.
  - Keep the truth block at 40 lines or fewer. Keep `sources:` and `[^id]:` footnotes 1:1, adding `repo:src/py/vertebra/framework/realtime_auth.py::LiveStatePlugin` if you cite it.
- **`live-state.md` (R7)**: Add an "In-process tests" bullet. `SyncTestClient` and `AsyncTestClient` drive the ticket route and the ASGI socket path with `store`. The ingress operations are covered by `src/py/tests/unit/server/test_realtime_dispatch.py`. Add a matching source and footnote if you cite a new file.
- Neither knowledge chapter may contain standalone `---` body rules, `Revision History` headings, or line-number references.

## Test Matrix

| Check | Command | Expected |
| --- | --- | --- |
| Docstring lint | `uv run --no-sync ruff check src/py/vertebra/testing/_client.py` | No issues |
| Docstring types | `uv run --no-sync mypy src/py/vertebra/testing/_client.py` | No issues |
| Behavior unchanged | `uv run --no-sync pytest src/py/tests/unit/testing/test_client.py -q --tb=short` | All pass |
| OKF bundle | `flow okf validate .agents/bundles` | No findings in edited chapters |
| Docs example | Run the new `LiveStatePlugin` snippet as a scratch script | Exits `0` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_client.py
uv run --no-sync ruff format --check src/py/vertebra/testing/_client.py
uv run --no-sync mypy src/py/vertebra/testing/_client.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py -q --tb=short
flow okf validate .agents/bundles
```

## Acceptance Criteria

- Root `spec.md` section 3 shows `[4/4 files documented]` with every item checked.
- Both `websocket_connect` docstrings carry `Args`, `Yields`, and `Raises`, and no signature changes.
- The `docs/usage/testing.md` LiveState example runs unchanged as a script.
- `flow okf validate .agents/bundles` reports nothing for the two edited knowledge chapters.

[^sync-test-client]: repo:src/py/vertebra/testing/_client.py::SyncTestClient
[^async-test-client]: repo:src/py/vertebra/testing/_client.py::AsyncTestClient
[^live-plugin]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStatePlugin
[^ws-bridge]: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
