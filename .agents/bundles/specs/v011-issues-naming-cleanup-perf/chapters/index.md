# Chapters — Vertebra v0.11 Issues, Naming Sweep, Deslop & Performance

Execution begins with `ch01-naming-sweep` so every subsequent chapter targets final clean-break domain names. Chapters `ch02`, `ch03`, and `ch04` depend only on `ch01-naming-sweep` and run in parallel. Chapter `ch05-dead-code-deslop-and-hygiene` runs after `ch01`, `ch02`, and `ch04` so shared SQLSpec and TypeScript files stay serialized. Chapter `ch06-performance-optimizations` runs last after `ch01` through `ch05` finish.

| Chapter | Title | Depends on | Planning | State |
| :--- | :--- | :--- | :--- | :--- |
| `ch01-naming-sweep` | Clean-break domain naming sweep across Python, Rust, TypeScript, and PY-07 validator | none | `complete` | completed |
| `ch02-auth-security-sqlspec` | Open issues #305 passkey signup, #306 JWT refresh rotation and dual cookie/bearer, and #307 native SQLSpecPlugin | `ch01-naming-sweep` | `complete` | completed |
| `ch03-testing-static-live-wasm` | Open issues #315 test client mounts and WebSockets, #308 StaticFilesPlugin and SPAPlugin, #309 LiveStateRoom projection, and #311 WASM exports timeout | `ch01-naming-sweep` | `complete` | completed |
| `ch04-build-pipeline-and-webmcp` | Open issues #314 frontend_root, #312 HTML shell template, #313 Web Worker target, and #310 WebMCP server confirmation loop | `ch01-naming-sweep` | `complete` | completed |
| `ch05-dead-code-deslop-and-hygiene` | Dead code removal, Python/Rust/TS anti-slop cleanup, test hygiene, and .agents/OKF validation sync | `ch01-naming-sweep`, `ch02-auth-security-sqlspec`, `ch04-build-pipeline-and-webmcp` | `complete` | completed |
| `ch06-performance-optimizations` | Benchmarked Python import-time, Python/TS hot-path, Rust HTTP/SHM, and PyO3 FFI performance improvements | `ch01-naming-sweep`, `ch02-auth-security-sqlspec`, `ch03-testing-static-live-wasm`, `ch04-build-pipeline-and-webmcp`, `ch05-dead-code-deslop-and-hygiene` | `complete` | completed |
