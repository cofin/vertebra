# Specifications

Active specifications. Each closes the gaps left after the 0.12.0 release shipped the matching GitHub issue, except `aistudio-acp-relay`, which fixes a defect found during setup.

* [aistudio-acp-relay](aistudio-acp-relay/spec.md) — [planned] The generated AI Studio Node server relays the frontend's ACP WebSocket and MCP traffic to `VERTEBRA_URL` instead of falling back to preview mode.
* [passkey-signup](passkey-signup/spec.md) — [planned] Atomic signup credential writes and cancellation-safe save-or-discard in `PasskeyService` passwordless signup (#305).
* [refresh-token-rotation](refresh-token-rotation/spec.md) — [planned] Secret-free cookie responses, per-session logout, cookieless CSRF exemption, and `SecurityPlugin` refresh and logout endpoints (#306).
* [sqlspec-native-plugin](sqlspec-native-plugin/spec.md) — [planned] Type keys for every driver, replica and routing session keys, factory option forwarding, and a stronger Litestar-free check for the native `SQLSpecPlugin` (#307).
* [static-files-plugin](static-files-plugin/spec.md) — [planned] Consistent fallback 404s, MIME types that match between Python and Rust, Windows device-name blocking, and a usage guide for `StaticFilesPlugin` and `SPAPlugin` (#308).
* [live-state-viewer-projection](live-state-viewer-projection/spec.md) — [planned] Shared projected encodings, per-group projector failure isolation, broadcast micro-benchmarks, and fog-of-war and whisper acceptance tests for `LiveStateRoom` (#309).
* [webmcp-server-confirmation](webmcp-server-confirmation/spec.md) — [planned] Confirmation handler context, a typed decline error, manifest-advertised confirmation endpoints, and real jsdom coverage for WebMCP (#310).
* [wasm-exports-policy-parity](wasm-exports-policy-parity/spec.md) — [planned] Enforced epoch timeouts in exports mode and Wasmtime mode, with a per-module epoch ticker so concurrent calls keep their own budgets (#311).
* [spa-build-config](spa-build-config/spec.md) — [planned] Three chapters: `frontend_root` module resolution and Tauri `public_dir`, HTML shell template compatibility, and worker entry manifest targets (#314, #312, #313).
* [testclient-mounts-websockets](testclient-mounts-websockets/spec.md) — [planned] Regression tests and docs for the shipped TestClient mount dispatch and `websocket_connect` paths (#315).
* [perf-headroom](perf-headroom/spec.md) — [planned] Twelve chapters of non-breaking speed-ups and dead-code removal across the DuckDB driver, local storage, the Python request path, async database hand-offs, HTTP ingress, the worker bridge, and the TypeScript client.
