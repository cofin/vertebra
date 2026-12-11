---
type: Task
id: wasm-exports-policy-parity:t01
chapter_id: null
title: Enforce exports-mode deadline, enable Wasmtime epoch interruption with a per-module ticker, add parity tests
description: Add a post-return epoch_timeout_ms deadline to exports-mode calls, fix the write-only Config.epoch_interruption guard, replace the per-call epoch Timer with a per-module ticker, and test both modes from one policy constant.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/wasm-exports-policy-parity/spec.md
  - src/py/vertebra/wasm/__init__.py
  - src/py/tests/unit/wasm/test_wasm.py
  - src/py/tests/unit/extensions/grpc/test_routes.py
files: [src/py/vertebra/wasm/__init__.py]
tests: [src/py/tests/unit/wasm/test_wasm.py]
estimated_loc: 240
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wasm-host
    resource: repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost
    title: Plugin host registration and export dispatch
  - id: wasm-validate
    resource: repo:src/py/vertebra/wasm/__init__.py::_validate_policy_support
    title: Fail-closed policy support validator
  - id: wasm-tests
    resource: repo:src/py/tests/unit/wasm/test_wasm.py::test_wasm_security_widening_policy_fails_closed_on_exports
    title: Canonical WASM unit tests
  - id: grpc-wasm-test
    resource: repo:src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency
    title: Source of the add-module bytes
tags: [wasm, sandbox, policy, tdd]
---

# t01 — Exports-Mode Deadline and Wasmtime Epoch Parity

## Objective & Scope Boundary

Implement spec R1 through R5 (including R3a) and the docstring half of R6 in `src/py/vertebra/wasm/__init__.py`[^wasm-host], with tests in `src/py/tests/unit/wasm/test_wasm.py`[^wasm-tests].

In scope:

- Add `WASMPluginHost._invoke_host_export` (signature and docstring in spec section 2.3).
- Route the exports-mode branches of `call_export`, `call_json`, and `call_msgpack` through it. Delete the three inline fuel checks it replaces. `dispatch_http` is covered through `call_msgpack`.
- Enable epoch interruption in `register_module` with `_has_runtime_attr(_wasmtime.Config, "epoch_interruption", instantiate_if_missing=True)`, the predicate `_validate_policy_support`[^wasm-validate] already uses.
- Add `_EPOCH_TICK_MS` and `_EpochTicker` (spec section 2.3, "Epoch ticker"). `register_module` stores one ticker per module in `_compiled_modules` as `(engine, module, ticker)`. `call_export` sets `store.set_epoch_deadline(_EpochTicker.deadline_ticks(policy.epoch_timeout_ms))` and then calls `acquire()` immediately before a dedicated `try`/`finally` around instantiation and the guest call; that `finally` calls `release()`. `release()` must never sit in the outer `finally` that also covers `Store()`, `set_fuel`, and `set_limits`. Delete the per-call `threading.Timer` and its `finally` cancel.
- Rewrite the `WASMSandboxPolicy` and `_validate_policy_support` docstrings in present tense to match spec section 2.2. Neither may say the timeout is ignored in exports mode.
- Add `import math` and `import time` at module top.

Out of scope: the knowledge chapters and `docs/**` pages (t02), plus every item in spec section 2.8.

## Bounded Read Manifest

- Spec sections 2.2, 2.3 (including "Epoch ticker"), 2.5, 2.6, and 2.9.
- `src/py/vertebra/wasm/__init__.py`: `WASMSandboxPolicy`, `WASMPluginHost.register_module`, `call_export`, `call_json`, `call_msgpack`, `_has_runtime_attr`, `_validate_policy_support`.
- `src/py/tests/unit/wasm/test_wasm.py`: `_make_minimal_wasmtime`, `test_wasm_security_widening_policy_fails_closed_on_exports`, `test_wasm_exports_mode_accepts_custom_epoch_timeout_ms`, `test_wasm_host_enforces_wasi_limits_and_epoch_timer_cancellation`.
- `src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency`[^grpc-wasm-test] for the `add` module hex bytes.

## Contracts & Edge Cases

- Time only `fn(*args)` with `time.monotonic_ns()`. The fuel check runs before the clock starts, and decoding runs after the deadline check.
- Raise only when `elapsed_ns > policy.epoch_timeout_ms * 1_000_000`. Use the deadline message format from spec section 2.3.
- If `fn` raises, let the exception propagate unchanged. Do not run the deadline check on that path.
- Keep the fuel error text unchanged. `test_routes.py` matches `exceeded max_fuel`.
- `_FakeConfig` in `test_wasm_host_enforces_wasi_limits_and_epoch_timer_cancellation` sets `epoch_interruption` as an instance attribute. The `instantiate_if_missing=True` probe must keep reporting it, so `("engine_init", (True, True))` still holds.
- `_EpochTicker` changes `_active` and `_thread` only under `_lock`. The thread checks `_active == 0` and clears `_thread` in the same critical section, and `acquire` tests `_thread is None` under that lock. That ordering is what rules out a lost start.
- `acquire` calls `Thread.start()` before it assigns `_thread` or increments `_active`. If `start()` raises, no state changes and the exception propagates, so `_active` can never go negative or count a call with no ticker.
- The ticker thread is a daemon named `vertebra-wasm-epoch-<module name>`. It calls `engine.increment_epoch()` outside the lock.
- Engines that lack `set_epoch_deadline` or `increment_epoch` get no ticker. `call_export` keeps the current `hasattr` gate for them.
- Add no inline `#` comments. Use Google docstrings and PEP 604 types, and do not add new `from __future__` imports.

## Test Matrix

Add these module-level names to `test_wasm.py`:

- `_ADD_WASM = bytes.fromhex("0061736d0100000001070160027f7f017f030201000707010361646400000a09010700200020016a0b")`: exports `add(i32, i32) -> i32`.
- `_SPIN_WASM = bytes.fromhex("0061736d0100000001040160000003020100070801047370696e00000a0901070003400c000b0b000d046e616d65030601000100016c")`: exports `spin()`, an endless loop.
- `_PRODUCTION_POLICY = WASMSandboxPolicy(max_memory_bytes=16_777_216, max_fuel=1_000_000, epoch_timeout_ms=250, allow_network=False)`.
- `_requires_wasmtime = pytest.mark.skipif(wasm_mod._wasmtime is None, reason="wasmtime extra is not installed")`.

| Test | Parameters | Assertion |
| --- | --- | --- |
| `test_wasm_production_policy_parity_across_modes` | `mode` in `pytest.param("wasmtime", marks=_requires_wasmtime)`, `"exports"` | Register `_ADD_WASM` under `_PRODUCTION_POLICY`. Use no `exports` for wasmtime and `exports={"add": lambda a, b: a + b}` for exports. `call_export(name, "add", 20, 22) == 42`. |
| `test_wasm_epoch_deadline_parity_across_modes` | Same `mode` parameters | Wasmtime: `_SPIN_WASM` with `WASMSandboxPolicy(max_fuel=2_000_000_000, epoch_timeout_ms=50)` raises `WASMExecutionError` matching `interrupt`. Exports: `exports={"spin": lambda: time.sleep(0.1)}` with `epoch_timeout_ms=20` raises `WASMExecutionError` matching `epoch_timeout_ms`. |
| `test_wasm_exports_deadline_applies_to_all_call_paths` | `call_json`, `call_msgpack`, `dispatch_http` | The export sleeps `0.1` s, then returns a valid encoded payload, under `epoch_timeout_ms=20`. Each path raises `WASMExecutionError` matching `epoch_timeout_ms`. |
| `test_wasm_register_enables_write_only_epoch_interruption` | none | Uses a local fake wasmtime namespace (or `_make_minimal_wasmtime` extended with a parameter) with four classes. `Config` sets `consume_fuel` in `__init__` and declares `epoch_interruption` as a setter-only `property` that records the value. `Engine` stores its config and defines `increment_epoch`. `Module(engine, raw)` is a no-op. `Store` defines `set_fuel`, `set_limits`, and `set_epoch_deadline`. `_validate_policy_support` needs `Engine.increment_epoch` and `Store.set_epoch_deadline` for `epoch_timeout_ms=250`; without them `register_module` raises `ImproperConfigurationError` before the Engine is built. After `register_module`, the recorded value is `True`. |
| `test_wasm_concurrent_calls_keep_their_own_epoch_budget` | `_requires_wasmtime` | Register `_SPIN_WASM` once with `WASMSandboxPolicy(max_fuel=10_000_000_000, epoch_timeout_ms=250)`. Two threads wait on `threading.Barrier(2)`. Thread A calls `spin` at once, and thread B sleeps `0.1` s first. Each thread records `time.perf_counter()` immediately before `call_export` and stores elapsed time and exception text when `WASMExecutionError` is raised. Join both threads, then assert both texts contain `interrupt` and both elapsed values are `>= 0.25`. The 10 billion fuel budget (about 4 s) keeps fuel exhaustion out of range. |
| `test_wasm_host_enforces_wasi_limits_and_epoch_timer_cancellation` (existing, renamed `test_wasm_host_enforces_wasi_limits_and_epoch_ticker_idle_exit`) | none | Delete `_FakeTimer`, the `threading.Timer` monkeypatch, and the `timers` assertions. Assert `("set_epoch_deadline", 16) in events` (`ceil(150 / 10) + 1`). Make the fake `run` export record whether a thread named `vertebra-wasm-epoch-wasi_mod` appears in `threading.enumerate()` during the call. Assert that it does, which proves the ticker started. After both calls return, join every `threading.enumerate()` thread named `vertebra-wasm-epoch-wasi_mod` with a `1.0` s timeout. Assert none is still alive. Keep the WASI, fuel, limits, and `engine_init` assertions. |
| `test_wasm_exports_mode_accepts_custom_epoch_timeout_ms` (existing) | `use_minimal_wasmtime` | Swap its inline policy for `_PRODUCTION_POLICY`. It still returns `"pong"`. |
| `test_wasm_security_widening_policy_fails_closed_on_exports` (existing) | unchanged | Still raises `ImproperConfigurationError` (R4). |

Red-phase notes:

- Before the fix, the Wasmtime case of `test_wasm_epoch_deadline_parity_across_modes` fails in about 1 s with `all fuel consumed`. It does not hang, because the 2 billion fuel budget is a finite backstop.
- With epoch interruption enabled and the per-call `Timer` still in place, `test_wasm_concurrent_calls_keep_their_own_epoch_budget` fails. Call B traps after about 0.15 s.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync ruff format --check src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync mypy src/py/vertebra/wasm/__init__.py
uv run --no-sync pytest src/py/tests/unit/wasm/test_wasm.py "src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency" -q --tb=short
```

## Acceptance Criteria

- Every test in the matrix passes with wasmtime installed. With `wasm_mod._wasmtime is None`, the Wasmtime cases report as skipped and the rest pass.
- `call_export`, `call_json`, and `call_msgpack` contain no inline fuel check. Exports-mode dispatch goes through `_invoke_host_export`.
- `register_module` uses the validator's epoch-support predicate.
- `call_export` contains no `threading.Timer`. Wasmtime calls go through `_EpochTicker`, and no `vertebra-wasm-epoch-*` thread survives once its module is idle.
- The two docstrings describe the exports-mode deadline and the widening-versus-bound split in present tense.
- The verification commands exit `0` in under 60 s.

[^wasm-host]: repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost
[^wasm-validate]: repo:src/py/vertebra/wasm/__init__.py::_validate_policy_support
[^wasm-tests]: repo:src/py/tests/unit/wasm/test_wasm.py::test_wasm_security_widening_policy_fails_closed_on_exports
[^grpc-wasm-test]: repo:src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency
