# Planner Notes: wasm-exports-policy-parity

## Files Written

- `spec.md`
- `tasks/t01-exports-deadline-and-epoch-parity.md`
- `tasks/t02-wasm-policy-docs-sync.md`
- `planner-notes.md`

## Task Summaries

- `wasm-exports-policy-parity:t01` adds a post-return `epoch_timeout_ms` deadline to exports-mode calls through `WASMPluginHost._invoke_host_export`. It aligns the `register_module` epoch-interruption guard with the validator predicate and replaces the per-call epoch `Timer` with a per-module `_EpochTicker`. It also rewrites two docstrings and adds Wasmtime/exports parity tests plus a two-thread `Barrier` test. Estimated at 240 LOC; no dependencies.
- `wasm-exports-policy-parity:t02` updates `wasm.md`, `client-and-packaging-limitations.md`, the WASM section of the packaging usage guide, and the `0.12.0` section of both `docs/changelog/index.md` and the root `CHANGELOG.md`, with a `diff` check that the #311 bullets match. Estimated at 35 LOC; depends on t01.

## Root Spec Issues

- The issue is partly stale. `0.12.0` already accepts any positive `epoch_timeout_ms` in exports mode. The remaining gap is that the value is ignored there.
- The parity audit found a fail-open bug in Wasmtime mode. On wasmtime 51, `Config.epoch_interruption` is setter-only, so `register_module` never enables it, and `epoch_timeout_ms` is never enforced for guest modules. The spec folds this fix into t01 because the parity tests cannot pass without it.
- Enabling interruption exposes a concurrency defect. The per-call `threading.Timer` advances the engine-wide epoch, so one call's deadline traps every concurrent call on the module. t01 replaces it with a per-module `_EpochTicker`. The ticker uses a 10 ms tick, starts on demand, exits when the module is idle, and sets deadlines to `ceil(T / tick) + 1` ticks, so no call traps before its own budget. A scratch prototype on wasmtime 51 gave 0.263 s and 0.253 s for two staggered 250 ms calls.

## Open Questions

- **Exports-mode enforcement is a behavior change.** Exports-mode callables that take longer than the default 500 ms now raise `WASMExecutionError`. Only tests use `exports=` in this repository, and `0.12.0` is not tagged yet. Confirm that enforcing the deadline is preferred over accept-only. Recommendation: enforce.
- **Deadline tick count.** The ticker uses `ceil(T / tick) + 1` deadline ticks, not `ceil(T / tick)`. The extra tick guarantees a call never traps before its budget. The cost is a trap window of up to 20 ms after the budget, instead of up to 10 ms either side.
- **Classification wording.** The spec treats a larger-than-default `epoch_timeout_ms` as a resource bound, not a widening field. Both modes accept and enforce any positive value. Confirm that no policy should reject timeouts above the default.
- **Separate follow-ups, out of scope:** wasmtime 51's `WasiConfig.env` could support `env_vars` in Wasmtime mode, which rejects them today. `WASMPluginHost(policy=...)` is validated but never applied to modules as a default.
