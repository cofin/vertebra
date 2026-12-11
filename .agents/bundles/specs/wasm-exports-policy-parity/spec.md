---
type: Spec
flow_id: wasm-exports-policy-parity
title: WASM Exports-Mode Policy Parity
description: Exports mode enforces epoch_timeout_ms as a post-return deadline, Wasmtime mode enables epoch interruption on current wasmtime, and widening policy fields keep failing closed.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: wasm-exports-policy-parity:t01
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: wasm-host
    resource: repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost
    title: Plugin host registration and export dispatch
  - id: wasm-policy
    resource: repo:src/py/vertebra/wasm/__init__.py::WASMSandboxPolicy
    title: Sandbox policy value object and its epoch_timeout_ms docstring
  - id: wasm-validate
    resource: repo:src/py/vertebra/wasm/__init__.py::_validate_policy_support
    title: Fail-closed policy support validator
  - id: wasm-runtime-attr
    resource: repo:src/py/vertebra/wasm/__init__.py::_has_runtime_attr
    title: Runtime capability probe shared by validation and configuration
  - id: wasm-tests
    resource: repo:src/py/tests/unit/wasm/test_wasm.py::test_wasm_exports_mode_accepts_custom_epoch_timeout_ms
    title: Canonical WASM unit tests, including the 0.12.0 exports-mode timeout test
  - id: grpc-wasm-test
    resource: repo:src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency
    title: Second WASM host test that ships the add-module bytes
  - id: wasm-chapter
    resource: repo:.agents/bundles/knowledge/domains/frontend/wasm.md
    title: WASM Plugin Host and Browser Bridge knowledge chapter
  - id: limits-chapter
    resource: repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
    title: Client, bundler, WASM, and packaging limitations chapter
  - id: issue-311
    resource: https://github.com/cofin/vertebra/issues/311
    title: "fix(wasm): allow custom epoch_timeout_ms in WASMPluginHost exports_mode mock testing"
  - id: wasmtime-config
    resource: https://docs.wasmtime.dev/api/wasmtime/struct.Config.html#method.epoch_interruption
    title: Wasmtime Config.epoch_interruption semantics
tags: [wasm, sandbox, policy, testing, python]
---

# WASM Exports-Mode Policy Parity

<!-- truth: start -->
- One `WASMSandboxPolicy` constant works in both registration modes: Wasmtime guest modules and `register_module(..., exports=...)` Python callables.
- Exports mode accepts any positive `epoch_timeout_ms` and enforces it as a post-return deadline.
- An exports-mode call that runs past the deadline raises `WASMExecutionError` after the callable returns. The callable is never interrupted.
- The deadline applies to `call_export`, `call_json`, `call_msgpack`, and `dispatch_http`. Payload encoding and result decoding are outside the timed region.
- Wasmtime mode turns on epoch interruption whenever the validator reports it available. This includes wasmtime 51, where `Config.epoch_interruption` is a write-only property.
- A spinning Wasmtime guest traps with `interrupt` near `epoch_timeout_ms` instead of running until fuel runs out.
- Each compiled module owns one `_EpochTicker`. It advances the module's engine epoch every 10 ms (`_EPOCH_TICK_MS`) while at least one call is in flight, and its thread exits once the module is idle.
- Each Wasmtime call sets `set_epoch_deadline(ceil(epoch_timeout_ms / 10) + 1)` on its own store. A call traps no earlier than its own budget and at most two ticks after it, whatever other calls share the engine.
- Security-widening fields (`allow_network=True`, non-empty `allowed_preopen_dirs`, non-empty `env_vars`) fail closed in exports mode with `ImproperConfigurationError`, with or without wasmtime installed.
- `max_fuel`, `max_memory_bytes`, and `epoch_timeout_ms` are resource bounds. They never grant privilege, so neither mode rejects them for being stricter.
- Parity tests drive both modes from the same policy constant. The Wasmtime cases skip cleanly when the `wasmtime` extra is absent.
- No public signature changes. The fast path for callers that do not use `vertebra.wasm` is untouched.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue #311[^issue-311] asks that a production policy with a stricter `epoch_timeout_ms` work in exports-mode unit tests. Security-widening options must keep failing closed.

The objectives are:

- Exports mode applies `epoch_timeout_ms` instead of only tolerating it.
- Wasmtime mode really enforces `epoch_timeout_ms` on the wasmtime release the project installs.
- The spec records which policy fields widen privilege and which only bound resources.
- Tests prove both modes behave the same for the same policy constant.

### 1.2 Upstream Execution Baseline

The issue was filed against `0.11.0`. The current code differs in three ways.

- **Acceptance already landed.** In `0.12.0`, `_validate_policy_support`[^wasm-validate] skips the custom-timeout rule when `exports_mode=True`. The test `test_wasm_exports_mode_accepts_custom_epoch_timeout_ms`[^wasm-tests] covers it, and the `0.12.0` changelog lists it.
- **Exports mode ignores the timeout.** The `WASMSandboxPolicy`[^wasm-policy] docstring says `epoch_timeout_ms` does not apply to Python callables. The value is accepted and never used.
- **Wasmtime mode does not enforce the timeout either.** `WASMPluginHost.register_module`[^wasm-host] guards `wt_cfg.epoch_interruption = True` with `hasattr(wt_cfg, "epoch_interruption")`. In wasmtime 51 that attribute is a setter-only property, so `hasattr` on an instance is `False` and interruption stays off.

The validator probes the class through `_has_runtime_attr`[^wasm-runtime-attr], so it reports epoch support as available. Validation and configuration disagree, and the policy fails open.

A local probe on wasmtime 51 shows the effect. A spinning guest with `max_fuel=2_000_000_000` and `epoch_timeout_ms=50` ran 0.87 s and died of fuel exhaustion. With interruption enabled, the same call trapped with `interrupt` after 0.05 s.

Enabling interruption makes a second defect live. `call_export` starts a `threading.Timer(epoch_timeout_ms, engine.increment_epoch)` for each call and sets `set_epoch_deadline(1)`. All calls on a module share one engine, and the epoch is engine-wide. One call's timer therefore traps every concurrent call on that module.

An independent probe on wasmtime 51 used one engine and a 250 ms budget per call. Call A trapped at 0.250 s. Call B started 0.2 s later and trapped after only 0.050 s.

A prototype of the per-module ticker in section 2.3 gave call A 0.263 s and call B 0.253 s. Its thread had exited 50 ms after both calls finished.

The same probe shows how real wasmtime 51 handles widening fields today:

| Field | wasmtime 51 result | Reason |
| --- | --- | --- |
| `allow_network=True` | `ImproperConfigurationError` | `WasiConfig` has no `inherit_network`. |
| `allowed_preopen_dirs` | Accepted | `WasiConfig.preopen_dir`, `Linker.define_wasi`, and `Store.set_wasi` exist. |
| `env_vars` | `ImproperConfigurationError` | `WasiConfig` exposes `env`, not `set_env`. |

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined (path::Symbol) | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Policy value object | `src/py/vertebra/wasm/__init__.py::WASMSandboxPolicy` | Public frozen struct; docstring renders in the API reference | `wasm.md`, `docs/reference/build-and-wasm.md` (docstring only) |
| Host registration | `src/py/vertebra/wasm/__init__.py::WASMPluginHost.register_module` | Public method; wasmtime is an external boundary loaded through `import_optional` | `wasm.md` |
| Export dispatch | `src/py/vertebra/wasm/__init__.py::WASMPluginHost.call_export`, `call_json`, `call_msgpack`, `dispatch_http` | Public methods; exports callables are in-process | `wasm.md` |
| Policy validation | `src/py/vertebra/wasm/__init__.py::_validate_policy_support`, `_has_runtime_attr` | Private module helpers | `client-and-packaging-limitations.md` |
| Tests | `src/py/tests/unit/wasm/test_wasm.py`, `src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency`[^grpc-wasm-test] | Canonical unit test modules; fake wasmtime namespaces stand in for the external runtime | None |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [WASM Plugin Host & Browser Bridge](../../knowledge/domains/frontend/wasm.md)[^wasm-chapter] describes the fail-closed rules and the `0.12.0` exports-mode acceptance.
- [Client, Bundler, WASM, and Packaging Limitations](../../knowledge/domains/frontend/client-and-packaging-limitations.md)[^limits-chapter] records the `allow_network=True` rejection.
- `.agents/skills/python-framework/SKILL.md` sets the module layout, Google docstrings, and the no-inline-comment rule.
- Wasmtime documents that epoch interruption must be enabled on `Config` before any deadline applies[^wasmtime-config].

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1 — Production policy parity.** `WASMSandboxPolicy(max_memory_bytes=16_777_216, max_fuel=1_000_000, epoch_timeout_ms=250, allow_network=False)` registers and runs in Wasmtime mode and in exports mode. Exports mode works with and without wasmtime installed.
- **R2 — Exports-mode deadline.** Exports-mode calls measure the callable's wall-clock time with `time.monotonic_ns()`. A call that exceeds `epoch_timeout_ms` raises `WASMExecutionError` after the callable returns. This holds in `call_export`, `call_json`, `call_msgpack`, and `dispatch_http`.
- **R3 — Wasmtime epoch interruption.** `register_module` enables `Config.epoch_interruption` using the same predicate `_validate_policy_support` uses. A write-only property counts as available.
- **R3a — Per-call deadlines on a shared engine.** Concurrent Wasmtime calls on one module each get their full `epoch_timeout_ms`. One call's deadline never traps another call early. `_EpochTicker` (section 2.3) replaces the per-call `threading.Timer`.
- **R4 — Widening fields fail closed.** `allow_network=True`, non-empty `allowed_preopen_dirs`, and non-empty `env_vars` raise `ImproperConfigurationError` from exports-mode `register_module`, whatever runtime is loaded.
- **R5 — Parity tests.** Tests drive both modes from one policy constant. Wasmtime cases use a `skipif` mark on `wasm_mod._wasmtime is None`.
- **R6 — Present-tense docs.** Docstrings, the two knowledge chapters, the usage guide, and the changelog describe the field classification and both enforcement paths.

### 2.2 Policy Field Classification

Every rule in `_validate_policy_support`, plus the two bounds it does not check:

| Field | Class | Exports mode | Wasmtime mode | Rule source |
| --- | --- | --- | --- | --- |
| `allow_network=True` | Widening: grants guest socket access | Always rejected | Rejected unless `WasiConfig.inherit_network`, `Linker.define_wasi`, and `Store.set_wasi` exist | `_validate_policy_support` |
| `allowed_preopen_dirs` non-empty | Widening: grants host filesystem access | Always rejected | Rejected unless `WasiConfig.preopen_dir`, `Linker.define_wasi`, and `Store.set_wasi` exist | `_validate_policy_support` |
| `env_vars` non-empty | Widening: exposes host values to the guest | Always rejected | Rejected unless `WasiConfig.set_env`, `Linker.define_wasi`, and `Store.set_wasi` exist | `_validate_policy_support` |
| `epoch_timeout_ms` | Resource bound; smaller is stricter | Any positive value; post-return deadline (R2) | Non-default value rejected unless `Config.epoch_interruption`, `Engine.increment_epoch`, and `Store.set_epoch_deadline` exist | `_validate_policy_support` |
| `max_fuel` | Resource bound | `fuel_cost` checked against `max_fuel` before the call | `Store.set_fuel` | Not validated; always applied |
| `max_memory_bytes` | Resource bound | Encoded payload size checked in `call_json` and `call_msgpack` | `Store.set_limits` | Not validated; always applied |

Exports mode has no WASI sandbox, so it rejects every widening field. A resource bound never grants privilege, so neither mode rejects a bound for being stricter.

### 2.3 Concrete Contracts

No public signature changes. `WASMPluginHost` gains one private static method. `call_export`, `call_json`, and `call_msgpack` call it instead of repeating the inline fuel check:

```python
@staticmethod
def _invoke_host_export(
    policy: WASMSandboxPolicy,
    module_name: str,
    export_name: str,
    fn: Callable[..., Any],
    *args: Any,
    fuel_cost: int,
) -> Any:
    """Run a Python host-export callable under the module's fuel and deadline budget.

    The callable is never interrupted. The deadline is checked when it returns,
    which matches how Wasmtime handles time spent inside host functions.

    Args:
        policy: Sandbox policy of the registered module.
        module_name: Registered module name, used in error messages.
        export_name: Export name, used in error messages.
        fn: Python callable registered through ``exports``.
        *args: Positional arguments forwarded to ``fn``.
        fuel_cost: Declared fuel cost of the call.

    Returns:
        The callable's return value.

    Raises:
        WASMExecutionError: If ``fuel_cost`` exceeds ``policy.max_fuel`` or the
            call runs longer than ``policy.epoch_timeout_ms``.
    """
```

Error message formats:

- Fuel (unchanged text): `Wasm module {module_name!r} exceeded max_fuel budget ({fuel_cost} > {max_fuel})`
- Deadline (new): `Wasm module {module_name!r} export {export_name!r} exceeded epoch_timeout_ms ({elapsed_ms:.1f} ms > {epoch_timeout_ms} ms)`

`register_module` replaces `hasattr(wt_cfg, "epoch_interruption")` with `_has_runtime_attr(_wasmtime.Config, "epoch_interruption", instantiate_if_missing=True)`. That is the expression `_validate_policy_support` already evaluates, so validation and configuration agree by construction.

#### Epoch ticker

A private module-level class replaces the per-call `threading.Timer` in `call_export`:

```python
_EPOCH_TICK_MS: int = 10


class _EpochTicker:
    """Advance one Wasmtime engine's epoch at a fixed tick while calls are in flight.

    The ticker thread starts on the first in-flight call and exits on the first
    tick that finds no call in flight, so idle modules hold no thread.
    """

    __slots__ = ("_active", "_engine", "_lock", "_name", "_thread")

    def __init__(self, engine: Any, name: str) -> None:
        """Bind the ticker to one engine.

        Args:
            engine: Wasmtime engine compiled with epoch interruption enabled.
            name: Thread name, ``vertebra-wasm-epoch-<module name>``.
        """

    def acquire(self) -> None:
        """Register an in-flight call and start the ticker thread if none is running."""

    def release(self) -> None:
        """Unregister an in-flight call."""

    @staticmethod
    def deadline_ticks(epoch_timeout_ms: int) -> int:
        """Return the epoch deadline that never traps before ``epoch_timeout_ms``.

        Args:
            epoch_timeout_ms: Per-call wall-clock budget in milliseconds.

        Returns:
            ``ceil(epoch_timeout_ms / _EPOCH_TICK_MS) + 1``.
        """
```

The contract has five parts.

- **Ownership.** `register_module` builds one ticker per compiled module and stores it with the engine and module in `_compiled_modules`. Re-registering a name replaces the entry. The old ticker's thread exits after its last in-flight call.
- **Lifecycle.** `acquire` takes `_lock`. When `_thread is None`, it builds a daemon `threading.Thread` named `vertebra-wasm-epoch-<module>` and calls `start()`. It assigns `_thread` and increments `_active` only after `start()` returns. If `start()` raises, `acquire` changes no state and the exception propagates. The thread loops: sleep one tick, take `_lock`, and either clear `_thread` and return when `_active == 0` or call `engine.increment_epoch()`. Because the idle check and the start check share `_lock`, a call never races a thread that is exiting. `WASMPluginHost` has no close method, and none is added. A module with no call in flight holds no thread, so nothing needs closing.
- **Call path.** `call_export` creates the store, sets fuel and limits, and calls `store.set_epoch_deadline(_EpochTicker.deadline_ticks(policy.epoch_timeout_ms))`. It then calls `acquire()` immediately before a dedicated `try`/`finally` around instantiation and the guest call, and that `finally` calls `release()`. `release()` runs only after a successful `acquire()`. It never sits in the outer `finally` that also covers `Store()`, `set_fuel`, and `set_limits`. Engines that lack `set_epoch_deadline` or `increment_epoch` get no ticker, as they get no timer today.
- **Granularity.** The first increment after a call starts lands within one tick. With `n = ceil(T / tick) + 1` ticks, the trap lands after `T` and at most two ticks (20 ms) after it, plus thread scheduling delay. Sleep drift only makes traps later, never earlier.
- **Cost.** There is at most one thread per module, and only while calls run. It wakes 100 times per second, and each wake is one lock round trip and one `increment_epoch`. A burst of calls starts one thread, where the per-call `Timer` started one thread per call.

The `WASMSandboxPolicy` docstring describes both enforcement paths. The `_validate_policy_support` docstring describes the widening-versus-bound split. Neither claims the timeout is ignored in exports mode.

### 2.4 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| Application or unit test | `WASMPluginHost.register_module(config, exports=...)` | `_validate_policy_support(policy, exports_mode=True)` |
| Application | `WASMPluginHost.register_module(config)` | `_validate_policy_support(policy, exports_mode=False)`, `_has_runtime_attr`, `wasmtime.Config` / `Engine` / `Module` |
| Application or unit test | `call_export`, `call_json`, `call_msgpack`, `dispatch_http` (exports mode) | `WASMPluginHost._invoke_host_export` -> registered Python callable, `time.monotonic_ns` |
| Application | `call_export` (Wasmtime mode) | `wasmtime.Store.set_epoch_deadline`, `_EpochTicker.acquire` / `release` -> ticker thread -> `Engine.increment_epoch` |

### 2.5 Edge-Case & Failure-Mode Matrix

| Case | Mode | Result |
| --- | --- | --- |
| Fast callable under the production policy | Exports | Returns the callable's value. |
| Callable runs longer than `epoch_timeout_ms` | Exports | `WASMExecutionError` after it returns; side effects stay. |
| Callable raises before the deadline check | Exports | The callable's exception propagates unchanged. |
| `fuel_cost > max_fuel` | Exports | `WASMExecutionError` before the callable runs (unchanged). |
| Slow callable via `call_json`, `call_msgpack`, `dispatch_http` | Exports | `WASMExecutionError`; encode and decode time are excluded. |
| Callable never returns | Exports | The call blocks. This is a documented limitation (Non-Goals). |
| Widening field set | Exports, wasmtime present or absent | `ImproperConfigurationError` at `register_module` (unchanged). |
| Write-only `Config.epoch_interruption` (wasmtime 51) | Wasmtime | Interruption enabled; a spinning guest traps with `interrupt`. |
| Two concurrent calls on one module, call B starts later | Wasmtime | Each traps at or after its own `epoch_timeout_ms`; B is never cut short by A's deadline. |
| Calls with different budgets on one engine | Wasmtime | Each store's deadline counts from its own start epoch, so each call keeps its own budget. |
| Last in-flight call returns | Wasmtime | The ticker thread exits on its next tick. |
| New call arrives while the ticker is exiting | Wasmtime | `_lock` orders the two. Either the thread sees `_active > 0` and keeps ticking, or it has cleared `_thread` and `acquire` starts a new one. |
| Module re-registered under the same name | Wasmtime | New calls use the new ticker. The old ticker exits after its last in-flight call. |
| Guest traps or raises | Wasmtime | `release()` runs in the dedicated `finally`, so `_active` never leaks. |
| `Store()`, `set_fuel`, `set_limits`, or `set_epoch_deadline` raises | Wasmtime | Raised before `acquire()`, so `release()` does not run and `_active` never drops below zero. The error surfaces as `WASMExecutionError`. |
| `Thread.start()` raises inside `acquire()` | Wasmtime | `_active` and `_thread` stay unchanged, no `release()` runs, and the error surfaces as `WASMExecutionError`. |
| Runtime lacks epoch hooks, custom timeout | Wasmtime | `ImproperConfigurationError` (unchanged). |
| Runtime lacks epoch hooks, default `500` | Wasmtime | Registers with no wall-clock bound; fuel still bounds the guest (unchanged). |
| wasmtime absent, no `exports` | Wasmtime | `MissingDependencyError` with the `wasmtime` extra (unchanged). |

### 2.6 Acceptance Scenarios

1. **Given** the production policy and the `add` module, **when** it registers without `exports` under real wasmtime and `call_export(..., 20, 22)` runs, **then** the result is `42`.
2. **Given** the same policy constant, **when** it registers with `exports={"add": ...}`, **then** `call_export(..., 20, 22)` returns `42`, with or without wasmtime installed.
3. **Given** `epoch_timeout_ms=20` and an export that sleeps `0.1` s, **when** any of the four call methods runs it, **then** `WASMExecutionError` matching `epoch_timeout_ms` is raised.
4. **Given** real wasmtime, the spin module, `max_fuel=2_000_000_000`, and `epoch_timeout_ms=50`, **when** `call_export(..., "spin")` runs, **then** `WASMExecutionError` matching `interrupt` is raised.
5. **Given** a fake wasmtime whose `Config.epoch_interruption` is setter-only, **when** a module registers, **then** the engine sees epoch interruption enabled.
6. **Given** any widening field, **when** it registers with `exports`, **then** `ImproperConfigurationError` is raised.
7. **Given** real wasmtime and the spin module under a 250 ms budget, **when** two threads leave a `threading.Barrier` and call B starts 0.1 s after call A, **then** both trap with `interrupt` and each measured elapsed time is at least 0.25 s.

### 2.7 Alternatives Considered

| Option | Verdict | Reason |
| --- | --- | --- |
| Accept-only (current `0.12.0` behavior) | Rejected | The policy is silently ignored, and tests cannot observe timeout behavior. |
| Post-return deadline check | **Chosen** | It costs two clock reads, is deterministic to test, and matches Wasmtime: epoch interruption cannot preempt a host function either. |
| Worker thread with `Future.result(timeout=...)` | Rejected | It leaks the still-running thread and breaks thread-local, context-variable, and event-loop affinity. It adds per-call thread cost and races under free-threaded Python. |
| `signal.setitimer` / `SIGALRM` | Rejected | It works only on the main thread and on POSIX, and it conflicts with other signal users. |
| Keep the per-call `threading.Timer` with `set_epoch_deadline(1)` | Rejected | The epoch is engine-wide, so one call's timer traps every concurrent call on the module (section 1.2). |
| A new engine per call | Rejected | It recompiles the module on every call, and Wasmtime ties a `Module` to the engine that compiled it. |
| One ticker thread per host for all engines | Rejected | Fewer threads, but the host needs a weak registry of engines and a shutdown path. The per-module ticker exits on idle and needs neither. |
| `ceil(T / tick)` deadline ticks without the extra tick | Rejected | The first increment can land almost at once, so a call could trap up to one tick before its budget. |
| `register_module(..., enforce_runtime_policy=...)` flag from the issue | Rejected | It adds public surface. A switch that turns policy off is a footgun, and widening fields must fail closed regardless. |

### 2.8 Non-Goals / Out-of-Scope

- Preempting a Python callable that never returns.
- Wrapping exceptions raised by exports-mode callables in `WASMExecutionError`.
- Supporting wasmtime 51's `WasiConfig.env` so that `env_vars` works in Wasmtime mode. It keeps failing closed.
- Applying `WASMPluginHost(policy=...)` as a default for modules registered without an explicit policy.
- Checking `max_memory_bytes` against `call_export` arguments in exports mode.
- Making the default `epoch_timeout_ms=500` fail closed on runtimes without epoch hooks.

### 2.9 Failure Modes / Invariants

- Validation and configuration use the same epoch-support predicate, so a policy the validator accepts is the policy the engine applies.
- Exports mode never accepts a widening field.
- A deadline overrun always surfaces as `WASMExecutionError`, never as a silently returned value.
- The timed region covers only the callable, so slow decoding cannot trip the deadline.
- `_invoke_host_export` holds no shared state, so concurrent calls under free-threaded Python stay independent.
- A Wasmtime call never traps before its own `epoch_timeout_ms`, whatever other calls run on the same engine.
- `_EpochTicker._active` equals the number of in-flight calls and is never negative. `release` runs only after `acquire` returned, and `acquire` commits state only after the thread started.
- `_EpochTicker` state changes only under `_lock`, so it is safe on free-threaded 3.14t and 3.15t.
- At most one ticker thread runs per compiled module, and none runs while the module is idle.
- Code paths that do not use `vertebra.wasm` are unchanged.

## 3. Documentation & OKF Knowledge Plan

`[0/5 files documented]`

- [ ] `.agents/bundles/knowledge/domains/frontend/wasm.md` — Rewrite truth bullet 2 and the fail-closed paragraph around the section 2.2 classification. Describe the exports-mode post-return deadline and Wasmtime epoch interruption on write-only `Config` properties. In the `WASMPluginHost` table row, replace "`threading.Timer` epoch deadlines" with the per-module epoch ticker (10 ms tick, idle exit, deadline never before the budget).
- [ ] `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md` — Add the non-preemptive exports-mode deadline and the wasmtime 51 `env_vars` rejection (no `WasiConfig.set_env`) next to the existing `allow_network=True` entry.
- [ ] `docs/usage/packaging-and-deployment.md` — Under "WebAssembly Plugin Sandboxes", add a short paragraph: the same policy works with `exports=` in tests, the deadline is checked when a Python export returns, and widening fields raise `ImproperConfigurationError`.
- [ ] `docs/changelog/index.md` — In the `0.12.0` section, rewrite the #311 Added line to cover deadline enforcement. Add a Fixed line for Wasmtime epoch interruption on write-only `Config.epoch_interruption`. Both bullets carry the #311 link.
- [ ] `CHANGELOG.md` — Repeat the two `0.12.0` edits. Nothing syncs this hand-maintained root copy with `docs/changelog/index.md`, so the #311 bullets must be identical in both files. The t02 `diff` check enforces this.

`docs/reference/build-and-wasm.md` renders the `WASMSandboxPolicy` and `WASMPluginHost` docstrings, so task t01's docstring edits update it with no page edit.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Evidence |
| --- | --- | --- |
| R1 | `wasm-exports-policy-parity:t01` | `test_wasm_production_policy_parity_across_modes` |
| R2 | `wasm-exports-policy-parity:t01` | `test_wasm_epoch_deadline_parity_across_modes`, `test_wasm_exports_deadline_applies_to_all_call_paths` |
| R3 | `wasm-exports-policy-parity:t01` | `test_wasm_register_enables_write_only_epoch_interruption`, Wasmtime case of `test_wasm_epoch_deadline_parity_across_modes` |
| R3a | `wasm-exports-policy-parity:t01` | `test_wasm_concurrent_calls_keep_their_own_epoch_budget`, `test_wasm_host_enforces_wasi_limits_and_epoch_ticker_idle_exit` |
| R4 | `wasm-exports-policy-parity:t01` | Existing `test_wasm_security_widening_policy_fails_closed_on_exports` stays green |
| R5 | `wasm-exports-policy-parity:t01` | `skipif` mark on the Wasmtime parameter cases |
| R6 | `wasm-exports-policy-parity:t01` (docstrings), `wasm-exports-policy-parity:t02` (pages) | Section 3 checklist |

## 5. Implementation Plan

- [ ] wasm-exports-policy-parity:t01 — Enforce the exports-mode deadline, enable Wasmtime epoch interruption with a per-module epoch ticker, and add parity and concurrency tests (tasks/t01-exports-deadline-and-epoch-parity.md)
- [ ] wasm-exports-policy-parity:t02 — Sync WASM knowledge chapters, usage guide, and changelog (tasks/t02-wasm-policy-docs-sync.md)

t02 depends on t01 because the pages describe t01's behavior and error text. No Rust or TypeScript changes, so no `make dev` rebuild is needed.

### Chapter / Phase Recovery Checkpoint (`< 60s`)

```bash
uv run --no-sync ruff check src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync ruff format --check src/py/vertebra/wasm/__init__.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync mypy src/py/vertebra/wasm/__init__.py
uv run --no-sync pytest src/py/tests/unit/wasm/test_wasm.py "src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency" -q --tb=short
flow okf validate .agents/bundles
```

The targeted pytest run takes about 1 s today. The new tests add about 1.5 s of sleeps and traps; the two-thread test accounts for 0.4 s of that.

## 6. Current State & Remaining Plan Snapshot

- **State:** planned; no task has started.
- **Next:** `wasm-exports-policy-parity:t01`.
- **Remaining:** t01 (exports deadline, epoch ticker, docstrings, tests), then t02 (five documentation files).
- **Open decisions:** listed in `planner-notes.md` under Open Questions.

[^wasm-host]: repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost
[^wasm-policy]: repo:src/py/vertebra/wasm/__init__.py::WASMSandboxPolicy
[^wasm-validate]: repo:src/py/vertebra/wasm/__init__.py::_validate_policy_support
[^wasm-runtime-attr]: repo:src/py/vertebra/wasm/__init__.py::_has_runtime_attr
[^wasm-tests]: repo:src/py/tests/unit/wasm/test_wasm.py::test_wasm_exports_mode_accepts_custom_epoch_timeout_ms
[^grpc-wasm-test]: repo:src/py/tests/unit/extensions/grpc/test_routes.py::test_wasm_plugin_host_execution_and_missing_dependency
[^wasm-chapter]: repo:.agents/bundles/knowledge/domains/frontend/wasm.md
[^limits-chapter]: repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
[^issue-311]: https://github.com/cofin/vertebra/issues/311
[^wasmtime-config]: https://docs.wasmtime.dev/api/wasmtime/struct.Config.html#method.epoch_interruption
