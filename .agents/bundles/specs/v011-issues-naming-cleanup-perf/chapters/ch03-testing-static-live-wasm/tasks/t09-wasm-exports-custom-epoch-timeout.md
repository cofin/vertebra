---
type: Task
id: "ch03-testing-static-live-wasm:t09"
chapter_id: ch03-testing-static-live-wasm
title: "Allow custom positive epoch_timeout_ms in WASMPluginHost exports_mode"
description: "Allow custom positive WASMSandboxPolicy.epoch_timeout_ms values when registering host-exported WASM modules while keeping security-widening fields and wasmtime checks fail-closed."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/wasm/__init__.py:55-75"
  - "src/py/vertebra/wasm/__init__.py:112-163"
  - "src/py/vertebra/wasm/__init__.py:336-383"
  - "src/py/tests/unit/wasm/test_wasm.py:107-164"
files:
  - src/py/vertebra/wasm/__init__.py
tests:
  - src/py/tests/unit/wasm/test_wasm.py
estimated_loc: 55
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-wasm
    resource: src/py/vertebra/wasm/__init__.py
    title: "WASMPluginHost and _validate_policy_support"
  - id: src-wasm-tests
    resource: src/py/tests/unit/wasm/test_wasm.py
    title: "WASM sandbox policy unit tests"
tags:
  - wasm
  - security
  - regression
completed_at: 2026-12-09T22:20:56Z
blocked_reason: null
---

# Task t09 — Custom `epoch_timeout_ms` in `WASMPluginHost` `exports_mode`

## Objective & Scope Boundary

Fix `_validate_policy_support` in `src/py/vertebra/wasm/__init__.py` [^src-wasm] so positive custom `epoch_timeout_ms` values work when registering modules with `exports=` (`exports_mode=True`). Preserve fail-closed rejection for security-widening fields (`allow_network=True`, `allowed_preopen_dirs`, `env_vars`) and preserve `wasmtime` epoch validation when `exports_mode=False`.

Out of scope for this task: browser WASM loader changes and `ch01` `TypeCodecRegistry` rename.

## Bounded Read Manifest

- `src/py/vertebra/wasm/__init__.py:55-75` — `WASMSandboxPolicy` validation enforcing `epoch_timeout_ms > 0`.
- `src/py/vertebra/wasm/__init__.py:112-163` — `WASMPluginHost.__init__` and `register_module` (`exports_mode=True` vs `False`).
- `src/py/vertebra/wasm/__init__.py:336-383` — `_has_runtime_attr` and `_validate_policy_support`.
- `src/py/tests/unit/wasm/test_wasm.py:107-164` — current fail-closed policy test [^src-wasm-tests].

## Contracts & Edge Cases

1. **`src/py/vertebra/wasm/__init__.py::_validate_policy_support`**:
   - Guard the `epoch_timeout_ms != 500` check with `not exports_mode`:
     ```python
     if (
         not exports_mode
         and policy.epoch_timeout_ms != 500
         and (
             not _has_runtime_attr(config_cls, "epoch_interruption", instantiate_if_missing=True)
             or not _has_runtime_attr(engine_cls, "increment_epoch")
             or not _has_runtime_attr(store_cls, "set_epoch_deadline")
         )
     ):
         msg = "Active WASM runtime cannot enforce custom WASMSandboxPolicy.epoch_timeout_ms"
         raise ImproperConfigurationError(msg)
     ```
2. **Invariants & edge cases**:
   - `WASMSandboxPolicy(epoch_timeout_ms=0)` and negative values continue raising `ValueError("epoch_timeout_ms must be > 0")`.
   - In `exports_mode=True`, `allow_network=True`, non-empty `allowed_preopen_dirs`, and non-empty `env_vars` continue raising `ImproperConfigurationError` regardless of `_wasmtime`.
   - In `exports_mode=False` (both `WASMPluginHost(policy=...)` when `_wasmtime is not None` and `register_module(cfg)` without `exports`), a minimal `_wasmtime` missing epoch hooks still raises `ImproperConfigurationError` for `epoch_timeout_ms != 500`.
   - In `exports_mode=True`, `epoch_timeout_ms=250` registers and executes `call_export` whether `_wasmtime` is `None`, minimal, or full.

## Test Matrix

Update `src/py/tests/unit/wasm/test_wasm.py`:

1. Keep fail-closed assertions on `exports_mode=False` (host init and `register_module(cfg)`) for all four policies (`allow_network=True`, `allowed_preopen_dirs=("/tmp",)`, `env_vars={"API_KEY": "..."}`, `epoch_timeout_ms=250`) under `_MinimalWasmtime`.
2. Keep fail-closed assertions on `exports_mode=True` for the three security-widening policies (`allow_network=True`, `allowed_preopen_dirs`, `env_vars`).
3. Add regression test verifying `exports_mode=True` accepts `WASMSandboxPolicy(epoch_timeout_ms=250)` under both `_wasmtime=None` and `_MinimalWasmtime`, matching `wasmtime` parity, while `call_export` executes and returns the expected result.

## Verification

Run WASM tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/wasm/test_wasm.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync mypy src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [ ] `WASMPluginHost.register_module(..., exports=...)` accepts positive custom `epoch_timeout_ms` values such as `250`.
- [ ] Security-widening fields (`allow_network`, `allowed_preopen_dirs`, `env_vars`) stay fail-closed in `exports_mode=True`.
- [ ] Real `wasmtime` epoch capability checks stay intact when `exports_mode=False`.
- [ ] All verification commands exit `0` with zero inline `#` comments.

[^src-wasm]: `src/py/vertebra/wasm/__init__.py` — WASMPluginHost and _validate_policy_support.
[^src-wasm-tests]: `src/py/tests/unit/wasm/test_wasm.py` — WASM sandbox policy unit tests.
