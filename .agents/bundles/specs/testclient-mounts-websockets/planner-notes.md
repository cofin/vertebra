# Planner Notes: testclient-mounts-websockets

## Files Written

- `spec.md`
- `tasks/t01-mount-and-livestate-regression-tests.md`
- `tasks/t02-testing-docs-and-knowledge.md`
- `planner-notes.md`

## Task Summaries

- `testclient-mounts-websockets:t01`: Parametrizes the existing LiveState end-to-end tests over `LiveStatePlugin` registration. It also adds tests for a nested plugin mount with ticket reuse, SSE through ASGI and nested `Vertebra` mounts, and `404` WebSocket denials for WSGI mounts and native routes. Edits only `test_client.py`.
- `testclient-mounts-websockets:t02`: Documents the in-process WebSocket dispatch path, the `extensions={}` close-code switch, a `LiveStatePlugin` recipe, and mounted SSE buffering. It updates `testing.md`, `queues-and-realtime.md`, and two knowledge chapters, and writes full Google-style docstrings for both `websocket_connect` methods.

## Root Spec Issues

- The issue describes release 0.11.0. Mount dispatch, mount lifespans, `websocket_connect`, and LiveState ticket support already ship, and `docs/changelog/index.md` credits #315. The spec only adds coverage and docs. Section 1.2 lists each claim the code contradicts.
- Vertebra has no native Python WebSocket route type. WebSockets reach Python only through the Rust ingress bridges `AsgiWebSocketRegistry` and `RealtimeConnections`. The test client calls the mounted ASGI callable directly, so it needs no shim.

## Open Questions

- Should issue #315 be closed once this spec lands? The changelog already credits it.
- RSGI mount WebSockets are out of scope because the server's ASGI WebSocket registry serves only ASGI mounts. Should a follow-up spec add RSGI WebSocket mounts in both the server and the test client?
- Native `@app.websocket` routes are out of scope (Alternative C). Should they be planned as a separate framework spec?
- The ingress realtime path (`attach_ingress`, `REALTIME_HANDLER_ID`) is covered only by server tests, not by the test client. Is that split acceptable, or is an ingress-parity harness wanted?
