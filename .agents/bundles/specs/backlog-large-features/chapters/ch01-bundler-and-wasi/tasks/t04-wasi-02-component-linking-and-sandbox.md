---
type: Task
id: "ch01:t04"
chapter_id: ch01-bundler-and-wasi
title: "Issue #398: Link WASI 0.2 Component Model guests under WASMSandboxPolicy"
description: "Detect Component Model binaries (\x00asm\x0d\x00\x01\x00), link WASI Preview 2 and WASI HTTP via wasmtime.component while enforcing WASMSandboxPolicy fail-closed checks, and preserve core preview1 modules."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/wasm/__init__.py:22-37"
  - "src/py/vertebra/wasm/__init__.py:112-147"
  - "src/py/vertebra/wasm/__init__.py:257-315"
  - "src/py/vertebra/wasm/__init__.py:407-452"
  - "src/py/vertebra/wasm/__init__.py:675-794"
  - "src/py/tests/unit/wasm/test_wasm.py:154-225"
  - "src/py/tests/unit/wasm/test_wasm.py:233-332"
  - "src/py/tests/unit/wasm/test_wasm.py:491-560"
files:
  - src/py/vertebra/wasm/__init__.py
tests:
  - src/py/tests/unit/wasm/test_wasm.py
estimated_loc: 225
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b606452c4
sources:
  - id: wasm-host
    resource: "repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost"
    title: "Capability-scoped WASI plugin host and policy validators"
  - id: wasm-tests
    resource: "repo:src/py/tests/unit/wasm/test_wasm.py"
    title: "WASM sandbox and Wasmtime integration test suite"
tags:
  - wasm
  - wasi-preview2
  - sandbox
completed_at: 2026-12-17T14:59:37Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#398` in `src/py/vertebra/wasm/__init__.py` and `src/py/tests/unit/wasm/test_wasm.py`. Enable `WASMPluginHost` and `WASMModuleConfig` to validate, compile, link, and execute WASI 0.2 WebAssembly Component Model binaries alongside existing `wasi_snapshot_preview1` core modules while preserving every `WASMSandboxPolicy` fail-closed capability and resource bound.

## Bounded Read Manifest

- `src/py/vertebra/wasm/__init__.py:22-37` — `__all__`, `WASM_MAGIC_HEADER`, `_WASI_IMPORT_MODULE`, and `_wasmtime`.
- `src/py/vertebra/wasm/__init__.py:112-147` — `WASMModuleConfig.validate_binary` and `load_and_validate`.
- `src/py/vertebra/wasm/__init__.py:257-315` — `WASMPluginHost.register_module` and `_compiled_modules` storage.
- `src/py/vertebra/wasm/__init__.py:407-452` — `WASMPluginHost.call_export` store/WASI/linker execution path.
- `src/py/vertebra/wasm/__init__.py:675-794` — `_has_wasi_runtime`, `_require_wasi_support`, and `_validate_policy_support`.
- `src/py/tests/unit/wasm/test_wasm.py:154-225` — `_make_minimal_wasmtime` helper lacking `wasmtime.component`.
- `src/py/tests/unit/wasm/test_wasm.py:233-332` — fail-closed policy validation tests.
- `src/py/tests/unit/wasm/test_wasm.py:491-560` — Wasmtime core module and WASI `env_vars` execution tests.

## Symbol & Signature Contracts

- **`src/py/vertebra/wasm/__init__.py`**:
  - Export `WASM_COMPONENT_MAGIC_HEADER: bytes = b"\x00asm\x0d\x00\x01\x00"` in `__all__`.
  - Keep `WASM_MAGIC_HEADER: bytes = b"\x00asm\x01\x00\x00\x00"` unchanged for backward compatibility.
  - `WASMModuleConfig.is_component(wasm_bytes: bytes) -> bool`: `@staticmethod` returning `len(wasm_bytes) >= 8 and wasm_bytes[:8] == WASM_COMPONENT_MAGIC_HEADER`.
  - `WASMModuleConfig.validate_binary(wasm_bytes: bytes) -> bool`: return `True` for either `WASM_MAGIC_HEADER` or `WASM_COMPONENT_MAGIC_HEADER`.
  - `_has_component_runtime() -> bool`: verify `component_mod = getattr(_wasmtime, "component", None)` is not `None` and exposes `Component` and `Linker` (with `instantiate`).
  - `_has_component_wasi_runtime() -> bool`: verify `_has_component_runtime()`, `component.Linker.add_wasip2`, `wasmtime.WasiConfig`, and `wasmtime.Store.set_wasi`.
  - `_has_component_http_runtime() -> bool`: verify `_has_component_wasi_runtime()`, `component.Linker.add_wasi_http`, and `Store.set_wasi_http`.
  - `_require_wasi_support(policy: WASMSandboxPolicy) -> None`:
    - `allow_network=True` requires (`_has_wasi_runtime()` and `WasiConfig.inherit_network`) OR `_has_component_http_runtime()`.
    - `allowed_preopen_dirs` requires (`_has_wasi_runtime()` or `_has_component_wasi_runtime()`) and `WasiConfig.preopen_dir`.
    - `env_vars` requires (`_has_wasi_runtime()` or `_has_component_wasi_runtime()`) and `WasiConfig.env`.
  - `_validate_policy_support(policy: WASMSandboxPolicy, *, exports_mode: bool = False, is_component: bool = False) -> None`:
    - `exports_mode=True` preserves existing widening rejection.
    - `is_component=False` preserves existing core preview1 checks (`WasiConfig.inherit_network` required for `allow_network=True`).
    - `is_component=True` requires `_has_component_runtime()` first (raising `ImproperConfigurationError` whenever `wasmtime.component` with `Component` and `Linker.instantiate` is unavailable, even under default `WASMSandboxPolicy()`), checks `_has_component_http_runtime()` for `allow_network=True`, checks `(_has_component_wasi_runtime()` + `WasiConfig.preopen_dir`/`env`) for preopens and `env_vars`, and enforces existing `epoch_timeout_ms != 500` checks.
  - `_CompiledArtifact` (or expanded tuple in `_compiled_modules`): store `(engine, artifact, ticker, link_wasi, is_component, link_http)`.
  - `WASMPluginHost.register_module`:
    - Detect `is_component = WASMModuleConfig.is_component(raw)` and pass `is_component=is_component` to `_validate_policy_support`.
    - When `is_component`: compile `_wasmtime.component.Component(engine, raw)`, inspect `component.type.imports(engine)` keys (when present), classify `wasi:` / `wasi:http/` / `wasi:sockets/` imports, reject `wasi:http/` or `wasi:sockets/` with `ImproperConfigurationError` if `not policy.allow_network`, reject `wasi:sockets/` with `ImproperConfigurationError` if `policy.allow_network` and `WasiConfig.inherit_network` is unavailable (as in `wasmtime==51.0.0`), and require `_has_component_wasi_runtime()` if `imports_wasi`.
  - `WASMPluginHost.call_export`:
    - Configure `store.set_fuel`, `store.set_limits`, and `store.set_epoch_deadline` identically for modules and components.
    - For `is_component`: build `linker = _wasmtime.component.Linker(engine)`. When `link_wasi`: build isolated `WasiConfig` (explicit `env_vars`, verified `_check_preopen_dir` preopens, zero host env/stdio/args), call `store.set_wasi(wasi_cfg)` and `linker.add_wasip2()`; when `link_http` (`policy.allow_network` and `_has_component_http_runtime()`): call `store.set_wasi_http()` and `linker.add_wasi_http()`.
    - Instantiate `instance = linker.instantiate(store, component)` and resolve export via `_resolve_component_export(instance, store, module_name, export_name)` supporting both top-level `instance.get_func(store, export_name)` and `"iface#func"` interface exports via `instance.get_export_index(...)` -> `instance.get_func(store, idx)`, raising `WASMExecutionError` if missing.

## Edge Cases & Error Semantics

- **Fail-closed missing `wasmtime.component` runtime**: When registering any Component Model binary (`\x00asm\x0d\x00\x01\x00`) with a default `WASMSandboxPolicy()` against a runtime lacking `wasmtime.component` (such as `_make_minimal_wasmtime()`), `_validate_policy_support(..., is_component=True)` raises `ImproperConfigurationError` before calling `_wasmtime.component.Component` rather than failing with `AttributeError` or `WASMExecutionError`.
- **Fail-closed `wasi:http` and `wasi:sockets` under `allow_network=False`**: In `wasmtime==51.0.0`, `component.Linker.add_wasip2()` registers `wasi:sockets/*` on the linker while `WasiConfig` defaults network off and omits Python `inherit_network`. Checking `component.type.imports(engine)` at registration guarantees components importing `wasi:http/*` or `wasi:sockets/*` are rejected immediately with `ImproperConfigurationError` when `allow_network=False` (and `wasi:sockets/*` is rejected if `WasiConfig.inherit_network` is absent even when `allow_network=True`).
- **Preopen symlink verification**: Component guests call `_check_preopen_dir(module_name, preopen_dir)` before `wasi_cfg.preopen_dir(preopen_dir, preopen_dir)` identically to preview1 core modules.
- **Core preview1 backward compatibility**: A core module (`\x00asm\x01\x00\x00\x00`) with `allow_network=True` on `wasmtime==51.0.0` (which lacks `WasiConfig.inherit_network`) still raises `ImproperConfigurationError` at registration.
- **Python Style**: Omit `from __future__ import annotations`, use PEP 585/604 types, Google docstrings, and zero inline `#` comments.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/wasm/test_wasm.py`:
  - `test_wasm_component_binary_validation_and_execution`: compile a real component WAT (`\x00asm\x0d\x00\x01\x00`) via `wasmtime.wat2wasm` (`@_requires_wasmtime`), verify `WASMModuleConfig.validate_binary` and `is_component`, register on `WASMPluginHost`, and execute both top-level and `iface#func` exports while checking fuel and memory enforcement.
  - `test_wasm_component_missing_component_runtime_fails_closed`: monkeypatch `_wasmtime` to `_make_minimal_wasmtime()` (no `component` submodule) and verify registering a component binary with default `WASMSandboxPolicy()` raises `ImproperConfigurationError`.
  - `test_wasm_component_wasi_p2_env_and_preopen_isolation`: compile a WASI 0.2 component importing `wasi:cli/environment@0.2.0` (`@_requires_wasmtime`), verify it receives only `WASMSandboxPolicy.env_vars` (none of `os.environ`) and rejects preopen symlink swaps (`WASMExecutionError`).
  - `test_wasm_component_network_capability_fail_closed`: compile components importing `wasi:http/outgoing-handler@0.2.0` and `wasi:sockets/ip-name-lookup@0.2.0` (`@_requires_wasmtime`), verify `allow_network=False` raises `ImproperConfigurationError`, and verify via fake component runtime (and real `wasmtime.component` `add_wasi_http` + `set_wasi_http`) that `allow_network=True` wires `add_wasi_http` + `set_wasi_http` when enabled while preview1 core modules still reject `allow_network=True` when `WasiConfig.inherit_network` is absent.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py && uv run --no-sync ruff format --check src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py && uv run --no-sync mypy src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py && uv run --no-sync pytest src/py/tests/unit/wasm/test_wasm.py -q --tb=short
```

## Acceptance Criteria

- [x] `WASMPluginHost` validates, links, and executes WASI 0.2 Component Model guests alongside `wasi_snapshot_preview1` core modules.
- [x] Missing `wasmtime.component` runtime support fails closed with `ImproperConfigurationError` even under default `WASMSandboxPolicy()`.
- [x] `WASMSandboxPolicy` enforces `env_vars`, `allowed_preopen_dirs`, `allow_network`, `max_fuel`, `max_memory_bytes`, and `epoch_timeout_ms` fail-closed for components and core modules alike.
- [x] `test_wasm.py` passes with zero Ruff/Mypy errors and zero inline comments.

## Notes & Discoveries

- Verified against installed `wasmtime==51.0.0`: `wasmtime.wat2wasm` compiles `(component ...)` WAT directly to `b"\x00asm\r\x00\x01\x00"`, `wasmtime.component.Linker` provides `add_wasip2()` and `add_wasi_http()`, and `wasmtime.Store` provides `set_wasi()` and `set_wasi_http()`.
- `import wasmtime` does not eagerly attach `wasmtime.component`; `src/py/vertebra/wasm/__init__.py` eagerly calls `import_optional("wasmtime.component")` when `_wasmtime is not None` while still checking `getattr(_wasmtime, "component", None)` so monkeypatched minimal runtimes fail closed.
- In `wasmtime==51.0.0`, `WasiConfig` omits `inherit_network`, so `wasi:sockets/*` components and core `wasi_snapshot_preview1` modules with `allow_network=True` reject fail-closed with `ImproperConfigurationError`, while `wasi:http/*` components link via `Store.set_wasi_http()` and `Linker.add_wasi_http()`.
- Component execution calls `export_fn.post_return(store)` when present after lifting results, and `call_export` guards `wasi_cfg.inherit_network(True)` with `_has_runtime_attr(wasi_cfg, "inherit_network")` so `allow_network=True` HTTP components work on `wasmtime==51.0.0`.
- Shared OKF knowledge and limitation chapters were intentionally left untouched per `ch01-bundler-and-wasi` spec (`ch07` updates them after `ch01` lands).
