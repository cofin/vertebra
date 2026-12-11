# Build, Codegen, Wasm & Supervision

Build orchestration (`vertebra.build`), schema and client code generation, reproducible standalone and onefile packaging, WebAssembly plugin sandboxes (`vertebra.wasm`), and multi-worker process supervision (`vertebra.supervisor`). See [Packaging & Deployment](../../usage/packaging-and-deployment.md) for CLI and deployment workflows.

| Page | Responsibility |
| --- | --- |
| **[Build Orchestration & Packaging](build.md)** | Coordinate Rust extension builds, TypeScript codegen, and frontend bundling from `pyproject.toml`, and package an app into a relocatable directory or self-extracting binary. |
| **[Schema & Client Codegen](codegen.md)** | Generate `.d.ts` types, Zod and Valibot validators, OpenAPI 3.1 JSON, `.proto` schemas, and typed RPC clients from Python routes. |
| **[WebAssembly Sandbox & Supervisor](wasm.md)** | Run fuel- and memory-bounded WASI plugins and supervise multi-worker OS processes. |
