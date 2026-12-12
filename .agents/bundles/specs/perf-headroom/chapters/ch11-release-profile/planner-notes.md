# Planner Notes: ch11-release-profile

## Files Written

- `spec.md`
- `tasks/t01-measure-release-profiles.md`
- `tasks/t02-apply-measured-profile.md`

## Task Summaries

- t01 — Builds thin and full variants in two detached worktrees under `$LTO_ROOT` (own `.venv`, refused when it is a symlink, own `CARGO_TARGET_DIR`, `VERTEBRA_SERVER_BINARY`, `CARGO_PROFILE_*` overrides, paths from `git rev-parse --show-toplevel`), records `make build` wall time, CPU time, and memory peak, runs at least five kept interleaved pairs of `tools.benchmarks run -t vtb -s default` and eight Criterion bench targets (inside chapter 1's embedded-interpreter subshell) under chapter 1's Quiet-Host Rule, checks runner limits, proves the shared `.venv` untouched, and writes `research/release-profile-lto.md` with the decision.
- t02 — Reads the note's Decision section. Outcome A: `[profile.release]` and the workflow chapter bullet get `lto = true`, `codegen-units = 1`; PERF-09 already agrees. Outcome B: PERF-09 states `lto = "thin"`, `codegen-units = 4` and points its check at the workflow chapter; `Cargo.toml` and `workflow.md` stay. `files:` lists all three, so the commit touches a declared file under either branch.

## Root Spec Issues

- `8853cac0c` (#152) changed `lto = true`, `codegen-units = 1` to `lto = "thin"`, `codegen-units = 4`; PERF-09 still states the old values and `workflow.md` the new ones. The pull request names build speed as its only motive and no runner limit.
- The benchmark workflow runs `make build` under `timeout-minutes: 90`, the tightest concrete limit on Outcome A. `release.yaml` `build_wheels` sets no timeout.
- `make bench-ft`, `make build-pgo`, and every `cargo bench` also read `[profile.release]` (the `bench` profile inherits it).
- `packaging-and-pgo.md` says "The release profile uses LTO, one codegen unit" in its Tauri sidecar section. That describes the launcher's own manifest and is correct; t02 leaves it.
- `CHANGELOG.md` and `docs/changelog/index.md` mention the thin values as a past release entry; they stay.
- Once t01 writes `research/release-profile-lto.md`, the root `research:` list gains it.

## Open Questions

- The measurement needs several quiet hours on the host: two clean release builds plus at least ten interleaved benchmark and Criterion runs.
