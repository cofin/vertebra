---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t10"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Replace production expect calls in vertebra-databricks arrow_rows"
description: "Eliminate all 51 production expect calls in arrow_rows.rs using infallible UNIX_EPOCH and a typed generic Arrow array downcast helper."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-databricks/src/arrow_rows.rs:20-40"
  - "src/rs/vertebra-databricks/src/arrow_rows.rs:516-752"
  - "src/rs/vertebra-databricks/src/arrow_rows.rs:754-959"
  - "src/rs/vertebra-databricks/src/arrow_rows.rs:1056-1155"
files:
  - src/rs/vertebra-databricks/src/arrow_rows.rs
tests: []
estimated_loc: 120
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-databricks-arrow
    resource: src/rs/vertebra-databricks/src/arrow_rows.rs
    title: "Databricks Arrow-to-JSON and Arrow-to-value row decoder"
tags:
  - deslop
  - rust
  - databricks
  - error-handling
completed_at: 2026-12-09T23:36:42Z
blocked_reason: null
---

# Task t10: Replace Production Expect Calls in Databricks Arrow Rows

## Objective & Scope Boundary

Eliminate all 51 production `.expect()` calls in `src/rs/vertebra-databricks/src/arrow_rows.rs` [^src-databricks-arrow] under `REQ-14` without altering valid Arrow decoding results. Leave test-only `.expect()` and `.unwrap()` assertions inside `#[cfg(test)]` (lines 1056+) intact.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/arrow_rows.rs:20-40` — `chrono` imports and `unix_epoch_date` `.expect()` (line 37).
- `src/rs/vertebra-databricks/src/arrow_rows.rs:516-752` — `arrow_cell_to_json` downcast `.expect()` sites (26 calls, lines 525–732).
- `src/rs/vertebra-databricks/src/arrow_rows.rs:754-959` — `arrow_cell_to_value` downcast `.expect()` sites (24 calls, lines 767–938).
- `src/rs/vertebra-databricks/src/arrow_rows.rs:1056-1155` — existing unit tests for Arrow decoding.

## Contracts & Edge Cases

- Replace `unix_epoch_date()` (lines 36–38) with infallible `UNIX_EPOCH` on `DateTime` via `.date_naive()` (supported by workspace `chrono = 0.4.45`) with zero `.expect()`.
- Add a private typed helper:

  ```rust
  fn downcast_array<'a, T: Array + 'static>(
      array: &'a dyn Array,
      expected: &str,
  ) -> Result<&'a T, DatabricksError> {
      array.as_any().downcast_ref::<T>().ok_or_else(|| {
          DatabricksError::Codec(format!(
              "Arrow array type mismatch: expected {expected} for data type {}",
              array.data_type()
          ))
      })
  }
  ```

- Replace all 26 `.expect("...Array")` sites in `arrow_cell_to_json` (lines 525–732) and all 24 `.expect("...Array")` sites in `arrow_cell_to_value` (lines 767–938) with calls to `downcast_array` using the matching concrete Arrow array type and `?`.
- Add a unit test inside `#[cfg(test)]` in `arrow_rows.rs` verifying that `downcast_array` returns a `DatabricksError` `Codec` error with a descriptive mismatch message when the concrete array type disagrees with the requested target type. Also assert `unix_epoch_date()` equals `1970-01-01`.

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| Type-mismatch downcast error | `cargo test -p vertebra-databricks arrow_rows` | Calling `downcast_array` for `Int64Array` on a `StringArray` returns a `DatabricksError` `Codec` error containing `"expected Int64Array"`. |
| Epoch date and full Arrow round-trip | `cargo test -p vertebra-databricks arrow_rows` | `unix_epoch_date()` equals `1970-01-01` and all inline/stream Arrow decoding tests pass unchanged. |
| Zero production `unwrap`/`expect` | `arrow_rows.rs` lines 1–1055 | No `.expect(` or `.unwrap(` remains outside `#[cfg(test)]`. |

## Verification

Run Databricks Rust tests, Clippy, and extension rebuild check:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-databricks --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] Zero `.expect()` or `.unwrap()` calls remain outside `#[cfg(test)]` in `arrow_rows.rs`.
- [ ] `downcast_array` returns a typed `DatabricksError` codec error on mismatch, verified by a new unit test.
- [ ] `cargo test -p vertebra-databricks` and `cargo clippy -p vertebra-databricks --all-targets -- -D warnings` pass.

[^src-databricks-arrow]: `src/rs/vertebra-databricks/src/arrow_rows.rs` — Databricks Arrow-to-JSON and Arrow-to-value row decoder.
