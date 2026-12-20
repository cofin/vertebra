---
type: Task
id: "ch04:t09"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Add hypothesis/proptest equivalence tests and SQLSpec microbenchmark gate"
description: "Add hypothesis to pyproject.toml [dependency-groups].test-core (composed into test) + uv.lock, add Python/Rust property-based equivalence tests, and add a deterministic SQLSpec microbenchmark CLI and unit contract test."
status: stable
state: completed
priority: medium
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/extensions/sqlspec
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/lib.rs
  - pyproject.toml
  - uv.lock
files:
  - pyproject.toml
  - uv.lock
  - src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/wire_proptests.rs
  - tools/benchmarks/sqlspec_micro.py
  - src/py/tests/unit/extensions/sqlspec/test_microbench_contract.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py
  - src/rs/vertebra-core/src/wire_proptests.rs
  - src/py/tests/unit/extensions/sqlspec/test_microbench_contract.py
estimated_loc: 560
plan_revision: 3
plan_commit: f9db7db3
commit: 6f61ecd5
last_verified_at: "2026-12-20T02:02:00Z"
last_verified_commit: 6f61ecd5
verification_evidence: "ruff/mypy/pyright clean, pytest 12 passed, sqlspec_micro --check PASS, cargo clippy -D warnings clean, wire_proptests 8 passed"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: pyproject-cov
    resource: repo:pyproject.toml
    title: "Python pytest and typing configuration"
  - id: makefile
    resource: repo:Makefile
    title: "Existing bench-micro and Hypothesis cleanup rules"
tags:
  - hypothesis
  - proptest
  - benchmarks
  - sqlspec
  - rust
---

# ch04:t09 — Add hypothesis/proptest equivalence tests and SQLSpec microbenchmark gate

## Objective & Scope Boundary

Deliver property-based equivalence testing and a deterministic SQLSpec microbenchmark harness (`C4-R8`)[^ch04-spec][^test-audit]:

1. `pyproject.toml::[dependency-groups].test-core` (composed into `[dependency-groups].test` and `dev`) + `uv.lock`: add `"hypothesis"`, relock `uv.lock`, and sync `hypothesis` into the dev environment before running `test_property_equivalence.py` (leaving `[tool.coverage.*]` untouched for `ch04:t10`, which depends on `ch04:t09`)[^pyproject-cov].
2. `test_property_equivalence.py`: `hypothesis` strategies testing SQL parameter rebinding across parameter styles, identifier quoting/escaping round-trips, and Rust wire encoding vs `msgspec` round-trip equivalence.
3. `src/rs/vertebra-core/src/wire_proptests.rs`: inline `#[cfg(test)]` Rust `proptest` module registered in `src/rs/vertebra-core/src/lib.rs` (reusing `proptest = { workspace = true }` already declared in `src/rs/vertebra-core/Cargo.toml` `[dev-dependencies]`, with zero edits to `Cargo.toml` and zero new Cargo integration binaries, preserving `ch03`'s 17-binary cap).
4. `tools/benchmarks/sqlspec_micro.py` + `test_microbench_contract.py`: deterministic microbenchmark gate measuring `provide_session()`, `select_one(Struct)`, `execute(return_format="json_bytes")`, and `SQLSpecPlugin` request overhead.

Do not edit `.github/workflows/ci.yml`, `Makefile` (`ch04:t10` wires the CI gate)[^makefile], or `src/rs/vertebra-core/Cargo.toml`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/` — Parameter rebinding, identifier quoting, session/driver execution, and `SQLSpecPlugin` entry points.
- `src/rs/vertebra-core/Cargo.toml` (`[dev-dependencies]` verifying existing `proptest = { workspace = true }`) and `src/rs/vertebra-core/src/lib.rs` — Wire framing modules and unit test registration.
- `pyproject.toml` — `[dependency-groups].test-core` / `[dependency-groups].test` and `[tool.mypy]` / `[tool.pyright]` settings covering `tools/benchmarks` and `src/py/tests/unit`[^pyproject-cov].

## Contracts & Edge Cases

Follow the **SQLSpec Microbenchmark Gate Contract** in Chapter 04 `spec.md` Section 2[^ch04-spec]:

- Add `"hypothesis"` to `pyproject.toml::[dependency-groups].test-core` (which feeds `[dependency-groups].test` and `dev`) and relock `uv.lock` cleanly; do not edit `[tool.coverage.*]` in this task (`ch04:t10` serializes after `ch04:t09`).
- Keep `hypothesis` test profiles bounded (`max_examples=50`, `deadline=None`) so `pytest -n auto` finishes cleanly without CI timeout flakes; reject SQL injection / delimiter breakouts in identifier quoting strategies.
- Wire `wire_proptests.rs` behind `#[cfg(test)] mod wire_proptests;` inside `src/rs/vertebra-core/src/lib.rs`, reusing the existing `proptest = { workspace = true }` dev-dependency in `src/rs/vertebra-core/Cargo.toml` with zero Cargo manifest edits.
- `tools/benchmarks/sqlspec_micro.py` uses in-memory SQLite (`:memory:`) or deterministic in-process fixtures with zero external Docker dependencies, emits structured JSON metrics (`median_us`, `p95_us`, `ops_per_sec`) via `--json-out`, and exits non-zero under `--check` only when a benchmark breaches its configured upper-bound ceiling or fails correctness verification.
- `test_microbench_contract.py` validates both happy-path `--check` exit `0` / JSON schema and failure exit `1` when given a tightened impossible budget.

## Test Matrix

| Verification Target | Property / Workload | Invariant Checked |
|---|---|---|
| `test_property_equivalence.py` | Parameter rebinding (`qmark`, `numeric`, `named_colon`, `named_at`) | Placeholder count, order, and escaped literals match bound parameter list |
| `test_property_equivalence.py` | Identifier quoting & escaping | Quoted identifiers preserve arbitrary valid characters and reject null bytes/unbalanced escapes |
| `test_property_equivalence.py` | Rust wire codec vs `msgspec` | Decoded Python payloads match for nested structs, ints, floats, bytes, unicode, and nulls |
| `wire_proptests.rs` | Rust frame encode/decode round-trip | Round-trip identity and fail-loud rejection of truncated or corrupted frames |
| `sqlspec_micro.py` + `test_microbench_contract.py` | `provide_session`, `select_one_struct`, `execute_json_bytes`, `sqlspec_plugin_request` | Correctness + JSON telemetry schema + non-zero exit on budget breach |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py src/py/tests/unit/extensions/sqlspec/test_microbench_contract.py tools/benchmarks/sqlspec_micro.py \
  && uv run --no-sync mypy src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py src/py/tests/unit/extensions/sqlspec/test_microbench_contract.py tools/benchmarks/sqlspec_micro.py \
  && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py src/py/tests/unit/extensions/sqlspec/test_microbench_contract.py -q --tb=short \
  && uv run --no-sync python -m tools.benchmarks.sqlspec_micro --check \
  && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib wire_proptests --quiet
```

## Acceptance Criteria

- `hypothesis` is declared in `pyproject.toml::[dependency-groups].test-core` (composed into `test`) and locked in `uv.lock`; `src/rs/vertebra-core/Cargo.toml` remains untouched.
- `hypothesis` equivalence tests and `wire_proptests` pass deterministically with zero new Cargo integration binaries added.
- `python -m tools.benchmarks.sqlspec_micro --check` runs all four SQLSpec workloads offline in `< 10s` and passes `test_microbench_contract.py`.
- All touched Python and Rust files pass `ruff`, `mypy`, `pyright`, and `cargo clippy` checks.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^pyproject-cov]: `pyproject.toml`
[^makefile]: `Makefile`
