---
type: Task
id: "ch01:t05"
chapter_id: ch01-fixtures-and-test-doubles
title: "Build tests/_support/wasm.py and consolidate Wasmtime inline fake stacks"
description: "Create configurable Wasmtime and Component Model test doubles in src/py/tests/_support/wasm.py and replace the 5 duplicated inline fake Wasmtime stacks in src/py/tests/unit/wasm/test_wasm.py."
status: stable
state: completed
priority: medium
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/tests/unit/wasm/test_wasm.py
files:
  - src/py/tests/_support/wasm.py
tests:
  - src/py/tests/unit/wasm/test_wasm.py
estimated_loc: 380
plan_revision: 3
plan_commit: f9db7db3
commit: df0ec91a
last_verified_at: "2026-12-20T00:32:30Z"
last_verified_commit: df0ec91a
verification_evidence: "ruff check/format, mypy _support/wasm.py, pytest test_wasm.py 111 passed"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: wasm-tests
    resource: repo:src/py/tests/unit/wasm/test_wasm.py
    title: "WASM unit suite containing 5 repeated inline Wasmtime fake class stacks"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Primary-source audit specifying tests/_support/wasm.py consolidation"
tags:
  - testing
  - wasm
  - test-doubles
---

# ch01:t05 — Build tests/_support/wasm.py and consolidate Wasmtime inline fake stacks

## Objective & Scope Boundary

Create `src/py/tests/_support/wasm.py` with one configurable Wasmtime and Component Model double stack[^test-audit] and migrate `src/py/tests/unit/wasm/test_wasm.py`[^wasm-tests] to remove its 5 repeated inline definitions of `_Minimal*` / `_FakeConfig` / `_FakeEngine` / `_FakeModule` / `_FakeWasiConfig` / `_FakeStore` / `_FakeInstance` / `_FakeLinker` / `_FakeComponent*`.

Preserve every sandbox fuel, memory limit, epoch interruption, WASI preopen/network, WASI-HTTP, and component export assertion in `test_wasm.py`.

## Bounded Read Manifest

- `src/py/tests/unit/wasm/test_wasm.py` (all 5 inline `_Minimal*` / `_Fake*` Wasmtime and Component Model stacks)[^wasm-tests]

## Contracts & Edge Cases

- **Configurable fake stack**: `FakeWasmConfig`, `FakeWasmEngine`, `FakeWasmModule`, `FakeWasiConfig`, `FakeWasmStore`, `FakeWasmInstance`, `FakeWasmLinker`, `FakeComponentType`, `FakeComponent`, `FakeComponentInstance`, and `FakeComponentLinker` accept feature flags (`epoch_interruption: bool`, `wasi: bool`, `wasi_http: bool`, `exports_factory`, `imports_spec`, `component_funcs`) and record every configuration call (`fuel`, `limits`, `epoch_deadline`, `preopened_dirs`, `inherited_env`, `inherited_network`, `defined_wasi`, `added_wasip2`, `added_wasi_http`).
- **Module namespace builder**: `build_fake_wasmtime_module(...) -> SimpleNamespace` constructs a drop-in fake `wasmtime` (and optional `wasmtime.component`) module namespace for `monkeypatch.setitem(sys.modules, ...)` without repeating boilerplate classes in each test.
- **Negative-path capability toggling**: Support disabling `epoch_interruption` (`_MinimalEngine` / `_MinimalStore` behavior where `increment_epoch` or `set_epoch_deadline` is absent) and missing `wasi_http` / export indices so negative capability tests exercise the exact same branches as before[^wasm-tests].
- **Keep domain structs local**: Leave test-specific payload models (`MyStruct`, `_FailingThread`, `_PassthroughPlan`) inside `test_wasm.py`.

## Test Matrix

| Scenario | Observable Assertion |
|---|---|
| Core module execution, fuel, memory limits, and epoch deadlines | Configured `FakeWasmStore` records exact fuel/memory limits and epoch deadline or handles missing epoch support |
| WASI and WASI-HTTP sandbox configuration | `FakeWasiConfig` and `FakeComponentLinker` record exact preopen directories, env/network isolation, and HTTP host capability wiring |
| Component Model export/import resolution | `FakeComponentType`, `FakeComponentInstance`, and `FakeComponentLinker` preserve export lookup and missing-export error paths |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/_support/wasm.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync pytest src/py/tests/unit/wasm/test_wasm.py -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/_support/wasm.py` provides the unified Wasmtime and Component Model doubles with clean Ruff and type annotations.
- [ ] All 5 duplicated inline Wasmtime fake stacks in `src/py/tests/unit/wasm/test_wasm.py` are replaced with imports from `tests._support.wasm`.
- [ ] `pytest src/py/tests/unit/wasm/test_wasm.py` passes with identical test count and assertion coverage.

[^wasm-tests]: `src/py/tests/unit/wasm/test_wasm.py`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
