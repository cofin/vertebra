---
type: Task
id: "ch02:t09"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Optimize msgspec_bridge.rs with Identity permutation skip, SmallPyArgs, and hydration dedup"
description: "Skip Vec allocation on identity column order in build_column_permutation_plan, unify duplicated <= 32 stack-vs-heap vectorcall buffers into SmallPyArgs, and consolidate row-hydration boilerplate in msgspec_bridge.rs."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-py/src/msgspec_bridge.rs
files:
  - src/rs/vertebra-py/src/msgspec_bridge.rs
tests:
  - src/rs/vertebra-py/src/msgspec_bridge.rs
estimated_loc: 1400
plan_revision: 3
plan_commit: f9db7db3
commit: 5619a72d
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 02 specification and R2.9 msgspec_bridge requirements"
  - id: rs-py-msgspec
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge.rs
    title: "build_column_permutation_plan, OwnedPtrs, vectorcall helpers, and hydration loops"
tags:
  - performance
  - debloat
  - rust
  - pyo3
  - msgspec
---

# Task ch02:t09 — Optimize msgspec_bridge.rs with Identity permutation skip, SmallPyArgs, and hydration dedup

## Objective & Scope Boundary

Eliminate per-batch `Vec<usize>` allocations on identity column permutations, unify all duplicated `<= 32` stack-vs-heap `PyObject_Vectorcall` buffer blocks into `SmallPyArgs`, and collapse duplicated row-hydration boilerplate in the 6,884-line `msgspec_bridge.rs` file without changing any public PyO3 export or weakref-cache safety invariant[^ch-spec].

Scope stays strictly inside `src/rs/vertebra-py/src/msgspec_bridge.rs` (including its inline unit test suite).

## Bounded Read Manifest

- `../spec.md` — R2.9 requirements and free-threaded safety invariants[^ch-spec].
- `src/rs/vertebra-py/src/msgspec_bridge.rs` — Inspect `build_column_permutation_plan`, `OwnedPtrs`, `call_vectorcall_*`, `hydrate_rows_vectorcall` row-kind branches, and ORM projection helpers[^rs-py-msgspec].

## Contracts & Edge Cases

- **`Identity` permutation fast path**: In `build_column_permutation_plan`, run an O(N) zero-allocation identity check first: for each `col_idx` in `0..col_count`, compare `kwnames[col_idx]` against `struct_fields[col_idx]` (fast pointer equality first, UTF-8 string equality fallback). If all `col_count` columns match in order, immediately return `ColumnPermutationPlan::Identity(col_count)` without allocating `Vec<usize>`. Allocate `perm: Vec<usize>` ONLY on the first mismatched column index, pre-populating `0..first_mismatch` as identity and resolving the remainder[^rs-py-msgspec].
- **Unified `SmallPyArgs`**: Replace every ad-hoc `if len <= 32 { let mut buf: [*mut ffi::PyObject; 33] = ... } else { let mut heap_buf: Vec<...> = ... }` site (`call_vectorcall_permuted_borrowed`, `call_vectorcall_slice_from_tuple`, `call_vectorcall_indices_from_tuple`, dict subset vectorcalls, and ORM projection calls) with a single `SmallPyArgs` type (`Stack([*mut ffi::PyObject; 33]) | Heap(Vec<*mut ffi::PyObject>)`) reserving slot 0 for `PY_VECTORCALL_ARGUMENTS_OFFSET` and exposing `invoke(callable_ptr, n_pos, kwnames_ptr) -> *mut ffi::PyObject`. Keep `OwnedPtrs` as a thin RAII decref wrapper over `SmallPyArgs`[^rs-py-msgspec].
- **Row-hydration deduplication**: Consolidate repeated tuple/list/SQLAlchemy-Row/dict/mapping/generator vectorcall dispatch loops into shared internal helpers parameterized by row-accessor closures, cutting ~1,200–1,800 duplicated prod lines while keeping zero-overhead monomorphization on tuple and dict fast paths.
- **Safety & ABA/3.14t invariants**: Preserve L1/L2 weakref caches, `UNWEAKREFABLE_LRU` lock release before `PyObject_RichCompareBool`, `PyDict_GetItemRef` on Python 3.13+, and exact exception propagation on missing/duplicate/invalid fields.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Identity, permuted, trailing-default, wide (>32 cols), and duplicate columns | `msgspec_bridge.rs` tests | `build_column_permutation_plan` returns exact `Identity`/`Permuted`/`Keywords` variants for Struct, `@dataclass`, and `attrs` |
| `SmallPyArgs` stack (`<= 32` args) and heap (`> 32` args) vectorcalls | `msgspec_bridge.rs` tests | Positional and keyword calls produce identical instances and decref owned pointers cleanly on error |
| Dict, tuple, list, SQLAlchemy Row, Pydantic, ORM, and generator hydration | `msgspec_bridge.rs` tests | Every existing `hydrate_rows_vectorcall` and ORM projection test passes unchanged |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --lib -- msgspec_bridge --quiet
```

## Acceptance Criteria

- [ ] `build_column_permutation_plan` allocates zero `Vec`s when columns match `__struct_fields__` in order.
- [ ] All duplicated `<= 32` stack-vs-heap vectorcall buffers in `msgspec_bridge.rs` route through `SmallPyArgs`.
- [ ] Consolidated hydration helpers eliminate duplicated prod loops without regressing wide-schema (>32 fields), Pydantic, dataclass, attrs, or ORM tests.
- [ ] Scoped `cargo clippy` and `cargo test --lib -- msgspec_bridge` exit 0.

[^ch-spec]: `../spec.md`
[^rs-py-msgspec]: `src/rs/vertebra-py/src/msgspec_bridge.rs`
