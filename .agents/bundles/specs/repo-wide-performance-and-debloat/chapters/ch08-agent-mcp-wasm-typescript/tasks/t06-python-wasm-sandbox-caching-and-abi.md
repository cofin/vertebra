---
type: Task
id: "ch08:t06"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "Python WASM sandbox hardening, Engine/InstancePre caching, and core owned-v1 ABI"
description: "Fix generic return_type isinstance crash, freeze WASMSandboxPolicy.env_vars with msgspec-compatible FrozenDict, enforce max_table_elements including _widened_fields, default WASI preopens read-only with virtual guest paths and opt-in writable knob, lock registries, share Engine and InstancePre/Linker (~1.8x), bound _EpochTicker idle grace (<= 200 ms) with explicit close(), add owned-v1 core ABI parity, and dedup call_json/call_msgpack."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/wasm/__init__.py
  - src/py/vertebra/utils/validation.py
  - src/py/tests/unit/wasm/test_wasm.py
files:
  - src/py/vertebra/wasm/__init__.py
tests:
  - src/py/tests/unit/wasm/test_wasm.py
estimated_loc: 260
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch08-spec
    resource: ../spec.md
    title: "Chapter 08 specification"
  - id: py-wasm
    resource: repo:src/py/vertebra/wasm/__init__.py
    title: "Python Wasmtime plugin host and sandbox policy"
  - id: ts-wasm
    resource: repo:src/ts/vertebra-client/src/wasm.ts
    title: "TypeScript WASMClient owned-v1 linear-memory ABI reference"
tags:
  - wasm
  - wasmtime
  - security
  - performance
  - concurrency
---

# ch08:t06: Python WASM sandbox hardening, Engine/InstancePre caching, and core owned-v1 ABI

## Objective & Scope Boundary

Implement R8.6 in `src/py/vertebra/wasm/__init__.py` covering sandbox security fixes, generic return-type decoding, `3.14t` locking, ~1.8x cached instantiation, `owned-v1` linear-memory core ABI parity with TypeScript `WASMClient`, and `call_json`/`call_msgpack` deduplication[^ch08-spec][^py-wasm][^ts-wasm]. Do not edit Rust HTTP/bundler WASM serving or TypeScript `wasm.ts` (owned by `ch08:t07`).

## Bounded Read Manifest

- `src/py/vertebra/wasm/__init__.py` — `WASMSandboxPolicy`, `WASMPluginHost`, `_EpochTicker`, `_build_wasi_config`, `_widened_fields`, `call_json`, `call_msgpack`[^py-wasm].
- `src/py/vertebra/utils/validation.py` — `FrozenDict` read-only `dict` subclass preserving native `msgspec.json.encode` serialization.
- `src/py/tests/unit/wasm/test_wasm.py` — `test_wasm_host_enforces_wasi_limits_and_epoch_ticker_idle_exit`, component preopen tests, and `thread.join(timeout=1.0)` ticker exit assertions.
- `src/ts/vertebra-client/src/wasm.ts` — `owned-v1` ABI layout (`alloc`, `free`, packed-i64 `ptr << 32 | len`)[^ts-wasm].

## Contracts & Edge Cases

- **Generic `return_type` validation**: Replace raw `isinstance(raw_out, return_type)` checks (`call_json`, `call_msgpack`) with `msgspec.convert(raw_out, type=return_type)` or generic-origin-safe checks so `list[int]`, `dict[str, Any]`, and PEP 604 unions never raise `TypeError`[^py-wasm].
- **Immutable policy & strict resource ceilings**:
  - Copy and freeze `WASMSandboxPolicy.env_vars` via `vertebra.utils.validation.FrozenDict` (a read-only `dict[str, str]` subclass rather than `types.MappingProxyType`) during `__post_init__` so post-init mutations raise `TypeError`, `_widened_fields()` ceilings cannot be bypassed, and `msgspec.json.encode(policy)` continues to serialize natively without custom hooks[^py-wasm].
  - Add `max_table_elements: int` (with a safe default) on `WASMSandboxPolicy`, enforce it in `Store.set_limits(memory_size=..., table_elements=policy.max_table_elements)` to block `table.grow` memory exhaustion, and check `max_table_elements` in `_widened_fields(policy, ceiling)` so module policies cannot exceed the host ceiling[^py-wasm].
  - **Intentional security `behavior_change` (WASI preopen defaults)**: Default WASI `preopen_dir` to read-only (`DirPerms.READ` / `FilePerms.READ`, `allow_preopen_write: bool = False`) mapped to sanitized virtual guest paths (for example `/preopen/0`, `/preopen/1`, ...) instead of exposing raw host paths read-write, keeping `Path.resolve(strict=True)` symlink-escape validation. Provide an explicit opt-in writable knob (`allow_preopen_write: bool = False`, also checked in `_widened_fields(policy, ceiling)` so a read-only host ceiling rejects `allow_preopen_write=True`). Update existing `src/py/tests/unit/wasm/test_wasm.py` assertions (`test_wasm_host_enforces_wasi_limits_and_epoch_ticker_idle_exit` and component preopen tests expecting `("preopen_dir", (resolved_dir, resolved_dir))` and 2-arg fake `preopen_dir` signatures) to match the read-only virtual-path contract and add explicit tests for opt-in writable preopens and ceiling rejection[^py-wasm].
- **3.14t host lock, deadline order & bounded idle-grace `_EpochTicker`**:
  - Guard all `WASMPluginHost` plugin/cache registry reads and mutations with a `threading.Lock`[^py-wasm].
  - Order execution as `_build_wasi_config()` -> `store.set_epoch_deadline()` -> `ticker.acquire()` so WASI setup time never consumes execution budget or leaks ticker refcounts on config error[^py-wasm].
  - Bound `_EpochTicker` idle grace period to `<= 200 ms` (e.g., 100–200 ms) using a wakeable `threading.Event`/`Condition` and expose an explicit `close()` shutdown method (invoked on host teardown/unregistration) so burst traffic reuses one ticker thread without OS thread churn while remaining strictly compatible with `src/py/tests/unit/wasm/test_wasm.py`'s `thread.join(timeout=1.0)` idle-exit assertions[^py-wasm].
- **Shared `Engine` & cached `InstancePre` / `component.Linker` (~1.8x)**:
  - Share one Wasmtime `Engine` per `(epoch_interruption, consume_fuel, component_model, ...)` feature-set key instead of compiling a new `Engine` per plugin[^py-wasm].
  - Cache `Linker.instantiate_pre(module)` for core modules and a pre-configured `component.Linker` for component modules (`wasmtime 51.0.0` `component.Linker` lacks `instantiate_pre`)[^py-wasm].
- **Core `owned-v1` ABI parity & call dedup**: Support linear-memory `owned-v1` core modules (`alloc(len) -> ptr`, `export(in_ptr, in_len) -> packed_i64`, nested `try/finally` `free(out_ptr, out_len)` and `free(in_ptr, in_len)`) matching `WASMClient`[^ts-wasm]. Deduplicate `call_json` and `call_msgpack` through a shared codec helper (~45 LOC saved)[^py-wasm].

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| Generic `return_type`, frozen `env_vars` & `msgspec.json.encode` | `test_wasm.py` | `return_type=list[int]` and `dict[str, int] | None` succeed; mutating `policy.env_vars["X"] = "1"` raises `TypeError`; `msgspec.json.encode(policy)` succeeds without custom hooks. |
| `max_table_elements`, `_widened_fields`, & WASI RO `behavior_change` | `test_wasm.py` | Core module calling `table.grow` beyond `max_table_elements` traps; `_widened_fields` flags widened `max_table_elements` and `allow_preopen_write`; default preopen maps virtual guest paths read-only (updated existing preopen assertions) and opt-in `allow_preopen_write=True` enables writes when ceiling permits. |
| Cached `Engine`/`InstancePre`, bounded `_EpochTicker` & 3.14t lock | `test_wasm.py` | Repeated calls reuse `Engine`/`InstancePre` (~1.8x faster); back-to-back calls reuse ticker thread; idle thread exits within `<= 200 ms` grace (`thread.join(timeout=1.0)` passes) and `ticker.close()` terminates immediately; concurrent host registrations succeed without race. |
| Core `owned-v1` linear-memory round-trip | `test_wasm.py` | Core module exporting `alloc`/`free` round-trips JSON and MsgPack payloads and frees both input and output buffers on error. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/wasm/__init__.py
uv run --no-sync mypy src/py/vertebra/wasm/__init__.py
uv run --no-sync pytest src/py/tests/unit/wasm/test_wasm.py -q --tb=short
```

## Acceptance Criteria

- Generic `return_type`, `FrozenDict` `env_vars` (`msgspec.json.encode`-compatible), `max_table_elements` (checked in `_widened_fields()`), intentional read-only WASI preopen `behavior_change` with opt-in writable knob and updated `test_wasm.py` assertions, bounded `<= 200 ms` `_EpochTicker` grace with explicit `close()`, and `owned-v1` core ABI all pass unit tests.
- Repeated WASM plugin instantiation achieves ~1.8x speedup via shared `Engine` plus cached `InstancePre`/configured `component.Linker` without OS thread churn.
- `call_json` and `call_msgpack` share one codec helper (~45 LOC trimmed) and pass ruff, mypy, and `test_wasm.py`.

[^ch08-spec]: `../spec.md`
[^py-wasm]: `src/py/vertebra/wasm/__init__.py`
[^ts-wasm]: `src/ts/vertebra-client/src/wasm.ts`
