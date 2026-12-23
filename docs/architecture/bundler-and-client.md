# Bundler, QuickJS SSR & TypeScript SDK

Vertebra pairs its Python and Rust backend with a built-in frontend bundler (`vertebra-bundler`) and the `@vertebra/client` TypeScript SDK (`src/ts/vertebra-client/`).

## Built-In JavaScript Bundler

The native bundler uses Oxc to resolve and link ESM, CommonJS, and JSON module graphs for each configured JavaScript, TypeScript, or JSX entry. Vite remains available when you need its plugin ecosystem or the [static SPA exporter](../usage/frontend-and-ssr.md). Code generation produces the route manifest and TypeScript declarations separately.

In `vtb dev`, load `/__vertebra/hmr-boot.js` as a module to connect the browser to `/__vertebra/hmr`. The server sends a ping every 20 seconds. The watcher can refresh a stylesheet, signal new types or reload the page. With code generation enabled, changes to Python sources and stubs regenerate types in a fresh interpreter before the browser gets the update.

`DevMiddleware` adds the script before the closing body tag in uncompressed HTML up to 8 MiB. Larger streams, partial responses and encoded bodies pass through unchanged. Remove any custom connection to the old development socket at `/__vertebra/ws`. Public realtime topics under `/__vertebra/ws/{topic}` are separate.

## QuickJS Server-Side Rendering Pool

The `vertebra-bundler` extension runs an in-process pool of QuickJS runtimes.

1. Each QuickJS worker loads the compiled SSR bundle once at startup.
2. Sync and async SSR clients send the Inertia page payload to a pooled worker in memory while releasing the Python GIL.
3. The rendered HTML head and body fragments return directly to Python.

## TypeScript Client Subpaths

`@vertebra/client` exposes tree-shakeable ESM entry points:

| Subpath | Responsibility |
| --- | --- |
| `@vertebra/client` | Core HTTP client, typed error classes, SSE and WebSocket clients, and root re-exports |
| `@vertebra/client/live` | Binary live-state sync, hybrid logical clocks, offline delta queuing, and FNV-1a hashing |
| `@vertebra/client/agent` | MCP, A2A, agent streaming, and workflow live-state clients |
| `@vertebra/client/apex` | Oracle APEX island mounting and offline mutation outbox |
| `@vertebra/client/arrow` | Binary Apache Arrow IPC stream fetcher |
| `@vertebra/client/wasm` | Browser WebAssembly module loader and execution client |
| `@vertebra/client/telemetry` | W3C `traceparent` parser, generator, and header injector |
| `@vertebra/client/react`, `/vue`, `/svelte`, `/angular`, `/htmx`, `/vite` | Framework hooks, stores, services, HTMX request helper, and Vite plugin |
