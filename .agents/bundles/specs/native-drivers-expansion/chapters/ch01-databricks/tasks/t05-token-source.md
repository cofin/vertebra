---
type: Task
id: "ch01-databricks:t05"
chapter_id: ch01-databricks
title: "Implement TokenSource callback bridge"
description: "Add TokenSource supporting static bearer tokens and Python refresh callbacks run off the Tokio worker threads."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t04"
read_set:
  - "src/rs/vertebra-databricks/src/errors.rs:1-60"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/token.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/token.rs
estimated_loc: 170
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md
    title: "Rust crate layout and failure modes"
tags:
  - databricks
  - auth
  - rust
---

# Implement TokenSource callback bridge

## Objective & Scope Boundary

Add `src/token.rs` with `TokenSource`, which returns a bearer token from a static value or a Python callback (`REQ-13`).

Add `pub mod token;` to `src/lib.rs`. Do not add HTTP code.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/errors.rs:1-60` — `DatabricksError::Auth` and `sanitize_secret_text`.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module declarations.

## Contracts & Edge Cases

- `#[derive(Clone)] pub enum TokenSource { Static(Arc<str>), Callback(Arc<Py<PyAny>>), Custom(Arc<dyn Fn(bool) -> Result<String, DatabricksError> + Send + Sync>) }`. `Custom` serves pure-Rust loopback tests.
- `pub fn from_static(token: String) -> Result<Self, DatabricksError>` rejects blank tokens.
- `pub fn from_py_callback(callback: Py<PyAny>) -> Self`.
- `pub fn is_refreshable(&self) -> bool` is `false` only for `Static`.
- `pub async fn get_token(&self, force_refresh: bool) -> Result<String, DatabricksError>`:
  - `Static` returns the trimmed token; callers check `is_refreshable()` before a `401` retry.
  - `Callback` runs `tokio::task::spawn_blocking`, attaches with `Python::attach`, calls `callback.call1(py, (force_refresh,))`, and extracts `String`.
  - Python exceptions become `DatabricksError::Auth(sanitize_secret_text(&err.to_string()))`.
- Every variant rejects empty tokens and tokens containing `\r` or `\n` with `DatabricksError::Auth`.
- Manual `Debug` prints `TokenSource::Static([REDACTED])`, `TokenSource::Callback`, or `TokenSource::Custom`.
- No Rust lock is held while Python runs.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `from_static("  ")` | `Auth` error |
| Static token with `\n` | `Auth` error from `get_token` |
| `format!("{:?}", source)` | Contains `[REDACTED]`, never the token |
| Python lambda called with `false` then `true` from a multi-thread runtime | Returns tokens, no deadlock |
| Callback returning `""` | `Auth` error |
| Callback raising `RuntimeError("Bearer abc")` | `Auth` error with `Bearer [REDACTED]` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib token:: --quiet
```

## Acceptance Criteria

- Python callbacks run inside `spawn_blocking` under `Python::attach`.
- CRLF header injection is rejected for every variant.
- `token::` tests pass.

[^chapter-spec]: `.agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md` — Crate layout and failure modes.
