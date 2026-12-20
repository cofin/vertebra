---
type: Concept
title: "WASM Plugin Host & Browser Bridge"
description: "Capability-scoped WASMPluginHost and WASMSandboxPolicy in Python (vertebra.wasm) paired with the @vertebra/client/wasm WASMClient."
status: stable
tags:
  - domains
  - frontend
  - wasm
  - sandbox
  - plugins
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:bb-executor
    at: "2026-12-17T23:15:00Z"
    commit: cd553e2a4
  - by: agent:codex
    at: '2026-11-29T02:53:38.051053+00:00'
    commit: 4a66a64f
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-wasm-init-py
    resource: repo:src/py/vertebra/wasm/__init__.py
    title: "Python implementation module (src/py/vertebra/wasm/__init__.py)"
  - id: src-src-wasm-ts
    resource: repo:src/ts/vertebra-client/src/wasm.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/wasm.ts)"
  - id: src-tests-wasm-test-ts
    resource: repo:src/ts/vertebra-client/tests/wasm.test.ts
    title: "TypeScript client module (src/ts/vertebra-client/tests/wasm.test.ts)"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Optional [wasmtime] dependency declaration in pyproject.toml"
---

# WASM Plugin Host & Browser Bridge

<!-- truth: start -->
- `WASMPluginHost`, `WASMModuleConfig`, and `WASMSandboxPolicy` validate the 8-byte WebAssembly core module header (`WASM_MAGIC_HEADER`, `\x00asm\x01\x00\x00\x00`) and Component Model header (`WASM_COMPONENT_MAGIC_HEADER`, `\x00asm\x0d\x00\x01\x00`), share a host `wasmtime.Engine` with cached `InstancePre` (core) and configured `component.Linker` instances, enforce per-call fuel, memory, table-element (`max_table_elements`), and epoch-deadline budgets (`WASMExecutionError`), support `owned-v1` linear-memory ABI parity on core guests, and optionally execute guest modules via the `[wasmtime]` extra (`wasmtime>=25.0`, raising `MissingDependencyError` when absent) [^src-wasm-init-py] [^src-pyproject-toml].
- `_validate_policy_support` splits policy fields into widening fields and resource bounds. `exports` mode rejects every widening field (`allow_network=True`, `allowed_preopen_dirs`, `allow_preopen_write=True`, `env_vars`) at registration with an `ImproperConfigurationError` that names each field, and Wasmtime mode rejects each one the runtime cannot enforce. Wasmtime mode passes `env_vars` through the `WasiConfig.env` setter (validating keys/values against empty strings, `=`, and NUL), mounts preopens at `/preopen/{index}` read-only by default (`allow_preopen_write=False`), and applies `max_table_elements` on `Store.set_limits` (failing closed when `table_elements` is unsupported). Resource bounds (`max_fuel`, `max_memory_bytes`, `max_table_elements`, `epoch_timeout_ms`) are never rejected for being stricter [^src-wasm-init-py].
- `WASMPluginHost(policy=...)` is the default and the ceiling for its modules. `WASMModuleConfig.policy` defaults to `None`, which inherits the host policy, and `_widened_fields` rejects a module policy with a larger numeric limit (`max_memory_bytes`, `max_fuel`, `max_table_elements`, `epoch_timeout_ms`), `allow_network=True` or `allow_preopen_write=True` the host forbids, a resolved `allowed_preopen_dirs` entry outside the host's, or an `env_vars` key the host lacks. `WASMPluginHost()` sets no ceiling [^src-wasm-init-py].
- `WASMSandboxPolicy` rejects relative `allowed_preopen_dirs` with `ValueError`. Registration stores each preopen as `Path.resolve(strict=True)` (a missing directory raises `ImproperConfigurationError`), checks inherited host directories against the ceiling too, and `_check_preopen_dir` refuses a call with `WASMExecutionError` when a stored directory no longer resolves to itself or leaves the ceiling [^src-wasm-init-py].
- Core guests importing `wasi_snapshot_preview1` link through `Linker.define_wasi()` and `Store.set_wasi()`, and Component Model guests (`WASM_COMPONENT_MAGIC_HEADER`) link WASI 0.2 through `wasmtime.component.Linker.add_wasip2()` (plus `add_wasi_http()` and `Store.set_wasi_http()` when `allow_network=True`). Components importing `wasi:http/*` or `wasi:sockets/*` are rejected when `allow_network=False`, `wasi:sockets/*` additionally requires `WasiConfig.inherit_network`, and `wasi_unstable` is not linked [^src-wasm-init-py].
- `exports` mode enforces any positive `epoch_timeout_ms` as a post-return deadline: an overrunning Python callable raises `WASMExecutionError` after it returns. Wasmtime mode detects `Config.epoch_interruption` on the class, so the write-only property in wasmtime 51 enables it, and a per-module `_EpochTicker` traps each call no earlier than its own budget [^src-wasm-init-py].
- `@vertebra/client/wasm` exports `WASMClient` and `WASM_MAGIC_BYTES` for validated browser and worker module instantiation under bounded memory page limits [^src-src-wasm-ts].
<!-- truth: end -->

Vertebra provides a capability-scoped WebAssembly plugin host in Python ([`vertebra.wasm`](../../../../../src/py/vertebra/wasm/__init__.py)[^src-wasm-init-py], optional `[wasmtime]` extra in [`pyproject.toml`](../../../../../pyproject.toml)[^src-pyproject-toml]) and a matching browser/worker instantiation helper in TypeScript ([`@vertebra/client/wasm`](../../../../../src/ts/vertebra-client/src/wasm.ts)[^src-src-wasm-ts]).

## 1. Python Sandboxed Host (`vertebra.wasm`)

| Symbol | Responsibility |
|---|---|
| [`WASM_MAGIC_HEADER`](../../../../../src/py/vertebra/wasm/__init__.py) | Canonical 8-byte WebAssembly core module binary magic + version header (`b"\x00asm\x01\x00\x00\x00"`). |
| [`WASM_COMPONENT_MAGIC_HEADER`](../../../../../src/py/vertebra/wasm/__init__.py) | Canonical 8-byte WebAssembly Component Model binary magic + layer header (`b"\x00asm\x0d\x00\x01\x00"`). |
| [`WASMSandboxPolicy`](../../../../../src/py/vertebra/wasm/__init__.py) | Frozen `msgspec.Struct(gc=False, kw_only=True)` specifying `max_memory_bytes` (default `64 MiB`), `max_fuel` (`10_000_000`), `max_table_elements` (`10_000`), `epoch_timeout_ms` (`500`), `allow_network` (`False`), `allowed_preopen_dirs`, `allow_preopen_write` (`False`), and `env_vars`; rejects non-positive limits, and `env_vars` keys that are empty or contain `=` or NUL or values that contain NUL, with `ValueError`. |
| [`WASMModuleConfig`](../../../../../src/py/vertebra/wasm/__init__.py) | Frozen `msgspec.Struct(gc=False, kw_only=True)` pairing `name: str`, `wasm_source: str \| Path \| bytes`, and `policy: WASMSandboxPolicy \| None` (`None` inherits the host policy); `validate_binary` accepts both core and Component Model headers and `is_component` identifies Component Model binaries. |
| [`WASMPluginHost`](../../../../../src/py/vertebra/wasm/__init__.py) | Validates core and Component Model binaries via `validate_binary(wasm_bytes)`, applies its optional policy as the default and ceiling for modules, enforces fail-closed policy support via `_require_wasi_support` on `__init__` and `_validate_policy_support` on `register_module(config, exports=...)`, returns each module's effective policy from `get_module`, raises `MissingDependencyError("wasmtime", extra="wasmtime")` for guest Wasm registration when `[wasmtime]` is not installed, shares a `wasmtime.Engine` and caches compiled `InstancePre` (core) and configured `wasmtime.component.Linker` instances, links WASI preview1 (`Linker.define_wasi`) or WASI 0.2 (`wasmtime.component.Linker.add_wasip2` and `add_wasi_http`), resolves top-level and `interface#func` component exports (calling `post_return` when present), enforces fuel, memory, table-element, and epoch deadlines on `call_export` through a per-module epoch ticker (10 ms tick, thread exits when idle, a call never traps before its own budget), and provides `owned-v1`-aware `call_json`, `call_msgpack`, and `dispatch_http` (`WASMHttpEnvelope` / `WASMHttpResponse`). |

- **Fail-closed sandbox enforcement**: `WASMPluginHost(policy)` runs `_require_wasi_support` on its policy whether or not `wasmtime` is installed, rejecting widening fields no runtime can enforce while accepting any `epoch_timeout_ms`, which Python exports always enforce. `register_module(config, exports=...)` resolves the effective policy, rejects one that widens the host ceiling, then runs `_validate_policy_support(policy, exports_mode=..., is_component=...)`. Core modules importing `wasi_snapshot_preview1` require `WasiConfig`, `Linker.define_wasi`, and `Store.set_wasi`; Component Model binaries require `wasmtime.component` (`Component`, `Linker.instantiate`, `Component.type.imports`), reject `wasi:http/*` or `wasi:sockets/*` imports when `allow_network=False`, require `WasiConfig.inherit_network` for `wasi:sockets/*`, and require `Linker.add_wasip2` / `Store.set_wasi` for `wasi:*` imports (plus `Linker.add_wasi_http` / `Store.set_wasi_http` when `allow_network=True`). Python `exports` callables run outside any WASI sandbox, so `exports_mode=True` rejects every widening field with `ImproperConfigurationError`. Wasmtime mode rejects a custom `epoch_timeout_ms != 500` unless `Config.epoch_interruption`, `Engine.increment_epoch`, and `Store.set_epoch_deadline` exist. `register_module` enables epoch interruption with the same `_has_runtime_attr` predicate, so validation and configuration agree.

| Field | Class | Exports mode | Wasmtime mode |
|---|---|---|---|
| `allow_network=True` | Widening | Rejected | Core preview1: `WasiConfig.inherit_network`, `Linker.define_wasi`, `Store.set_wasi`. Component: `Linker.add_wasi_http`, `Store.set_wasi_http` (plus `WasiConfig.inherit_network` when importing `wasi:sockets/*`) |
| `allowed_preopen_dirs` | Widening | Rejected | Mounted at `/preopen/{index}`, read-only by default (`allow_preopen_write=False`); needs `WasiConfig.preopen_dir`, `Store.set_wasi`, and `Linker.define_wasi` (core) or `Linker.add_wasip2` (component) |
| `allow_preopen_write` | Widening | Rejected | Enables writable preopened directories when explicitly opted in (`True`) |
| `env_vars` | Widening | Rejected | Needs the `WasiConfig.env` setter, `Store.set_wasi`, and `Linker.define_wasi` (core) or `Linker.add_wasip2` (component); the guest sees only these variables |
| `epoch_timeout_ms` | Resource bound | Post-return deadline via `_invoke_host_export` | Epoch interruption; `set_epoch_deadline(ceil(T / 10) + 1)` per store |
| `max_fuel` | Resource bound | `fuel_cost` checked before the call | `Store.set_fuel` |
| `max_memory_bytes` / `max_table_elements` | Resource bound | Encoded payload size checked in `call_json` and `call_msgpack` | `Store.set_limits(..., table_elements=max_table_elements)` |

## 2. TypeScript Client Loader (`@vertebra/client/wasm`)

- **[`WASMClient`](../../../../../src/ts/vertebra-client/src/wasm.ts) & [`WASM_MAGIC_BYTES`](../../../../../src/ts/vertebra-client/src/wasm.ts)**: Validates the 8-byte `0x00 0x61 0x73 0x6d 0x01 0x00 0x00 0x00` header via `WASMClient.isValidBinary(bytes)`, tracks `memoryLimitBytes` (`maxMemoryPages * 65536`, default `256` pages = `16 MiB`), and instantiates validated modules via `instantiateBytes(bytes)` with configured `WebAssembly.Imports`.
- **Packaging Note**: `WASMClient` and `WASM_MAGIC_BYTES` are re-exported from the `@vertebra/client` root entrypoint (`src/ts/vertebra-client/src/index.ts`) as well as `src/ts/vertebra-client/src/wasm.ts`.

## 3. Browser example

The [browser calculator](../../../../../docs/examples/wasm_in_browser.py) serves
its guest module through a native `application/wasm` route. The browser loads and
executes the import-free `add` export. The [SDK guide](../../../../../docs/usage/typescript-sdk.md#webassembly)
loads the same module using `WASMClient.instantiateBytes()`.

Provenance sources: [^src-tests-wasm-test-ts].

## Scoped cross-origin isolation and WASM

`CrossOriginIsolationPolicy` defaults to `off`. The `require-corp` and `credentialless` modes scope COOP and COEP to frontend documents, COEP to selected workers, and CORP to private assets. API routes and separate mounts retain their response policies. Shared asset prefixes use the serving origin’s own CORS or CORP policy. The Vite dev proxy and native static delivery preserve `application/wasm` for identity and precompressed WASM. `WASMClient.instantiateStreaming()` uses the streaming API for an eligible response and falls back to consuming the same response as bytes when streaming is unavailable or MIME is ineligible. [HTML embedder policy](https://html.spec.whatwg.org/multipage/browsers.html#embedder-policy-checks) · [WebAssembly Web API](https://www.w3.org/TR/wasm-web-api-2/)

`src/py/vertebra/framework/app/core.py`, `src/rs/vertebra-http/src/assets/mod.rs`, `src/rs/vertebra-http/src/dev_proxy.rs`, and `src/ts/vertebra-client/src/wasm.ts` define the serving and SDK boundaries. Chrome for Testing on macOS verifies both isolation modes through Vite-backed `vtb dev` and native `vtb run`. An isolated page and worker update the same WASM memory, and the API outside the frontend scope stays non-isolated. Tauri’s bundled asset protocol owns its headers through `app.security.headers`. Each target WebView needs independent measurement of its origin, secure context, and isolation. WebGPU capability depends separately on adapter and device availability. [Tauri response headers](https://v2.tauri.app/reference/config/#headers-1) · [WebGPU](https://www.w3.org/TR/webgpu/)

[^src-wasm-init-py]: `src/py/vertebra/wasm/__init__.py` — Python implementation module (src/py/vertebra/wasm/__init__.py).
[^src-src-wasm-ts]: `src/ts/vertebra-client/src/wasm.ts` — TypeScript client module (src/ts/vertebra-client/src/wasm.ts).
[^src-tests-wasm-test-ts]: `src/ts/vertebra-client/tests/wasm.test.ts` — TypeScript client module (src/ts/vertebra-client/tests/wasm.test.ts).
[^src-pyproject-toml]: `pyproject.toml` — Optional `[wasmtime]` dependency declaration in `pyproject.toml`.
