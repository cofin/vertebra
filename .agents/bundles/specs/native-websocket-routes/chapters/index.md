# Chapters: Native WebSocket Routes and In-Process Ingress Realtime Tests

* [ch01 — Native WebSocket Routes](ch01-native-routes/spec.md) — [completed] `@app.websocket` routes with request seeds, guards, origin checks, connect tokens, worker and test-client dispatch ahead of mounts, codegen, AsyncAPI, and their docs.
* [ch02 — Ingress Test Mode](ch02-ingress-test-mode/spec.md) — [completed] `realtime_transport="ingress"` on the test clients, a Python admission port pinned by vectors that the extracted Rust `admit_upgrade` also runs, and its docs. Depends on ch01.
