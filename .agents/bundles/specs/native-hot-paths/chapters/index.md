# Chapters: Native hot paths and protocol naming

- [ch01 — Protocol naming](ch01-protocol-naming/spec.md) — [completed] Rename version-relative MCP, A2A, build, and telemetry symbols with no aliases.
- [ch02 — SSE framing and broker](ch02-sse-framing-and-broker/spec.md) — [completed] Build frames from bytes and make replay lossless.
- [ch03 — MCP request path](ch03-mcp-request-path/spec.md) — [completed] Remove per-request rebuilds, scans, and client churn from MCP.
- [ch04 — A2A request path](ch04-a2a-request-path/spec.md) — [completed] Index the task store, drop protobuf round trips, and stop polling.
- [ch05 — Agent turn streaming](ch05-agent-turn-streaming/spec.md) — [completed] Cut per-token plumbing and fix workflow persistence.
- [ch06 — Native SSE hub](ch06-native-sse-hub/spec.md) — [completed] Serve agent streams from the Rust SSE hub.
- [ch07 — Native outbound HTTP](ch07-native-outbound-http/spec.md) — [completed] Add a native HTTP client and provider stream and move every outbound client onto it.
- [ch08 — Native realtime authorization](ch08-native-realtime-auth/spec.md) — [completed] Run authorized LiveState WebSockets on the Vertebra ingress.
- [ch09 — Discovery and assets](ch09-discovery-and-assets/spec.md) — [completed] Register discovery documents in Rust and fix asset serving costs.
- [ch10 — Sidecar startup](ch10-sidecar-startup/spec.md) — [completed] Verify the sidecar cache by manifest and ship bytecode and precompressed assets.
- [ch11 — Client realtime](ch11-client-realtime/spec.md) — [completed] Fix reconnect jitter, LiveState batching, and SSE consumption in the TypeScript client.
- [ch12 — A2A native gRPC](ch12-a2a-native-grpc/spec.md) — [completed] Serve A2A gRPC through the native ingress.
