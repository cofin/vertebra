---
type: Task
id: "ch01-databricks:t05"
chapter_id: ch01-databricks
title: "Implement TokenSource callback bridge with Rust cache"
description: "Add TokenSource supporting static bearer tokens and Python refresh callbacks cached in Rust so spawn_blocking + Python::attach runs only on miss, near-expiry, or force_refresh."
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
estimated_loc: 210
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md
    title: "Rust crate layout, Rust token cache, and failure modes"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "PA-22 mutex poison recovery policy"
tags:
  - databricks
  - auth
  - rust
---

# Implement TokenSource callback bridge with Rust cache

## Objective & Scope Boundary

Add `src/token.rs` with `TokenSource`, which returns a bearer token from a static value or a Python callback backed by a Rust-side `(token, expires_at)` cache (`REQ-13`) [^chapter-spec].

Add `pub mod token;` to `src/lib.rs`. Do not add HTTP code.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/errors.rs:1-60` — `DatabricksError::Auth` and `sanitize_secret_text`.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module declarations.

## Contracts & Edge Cases

- `pub const DEFAULT_CALLBACK_CACHE_TTL: Duration = Duration::from_secs(60);` and `pub const DEFAULT_CALLBACK_EXPIRY_MARGIN: Duration = Duration::from_secs(10);`.
- `struct CachedToken { token: Arc<str>, expires_at: Instant }`.
- `struct CallbackTokenSource { callback: Arc<Py<PyAny>>, cache: Mutex<Option<CachedToken>>, ttl: Duration, margin: Duration }`.
- `#[derive(Clone)] pub enum TokenSource { Static(Arc<str>), Callback(Arc<CallbackTokenSource>), Custom(Arc<dyn Fn(bool) -> Result<String, DatabricksError> + Send + Sync>) }`. `Custom` serves pure-Rust loopback tests.
- `pub fn from_static(token: String) -> Result<Self, DatabricksError>` rejects blank tokens.
- `pub fn from_py_callback(callback: Py<PyAny>) -> Self` uses `DEFAULT_CALLBACK_CACHE_TTL` and `DEFAULT_CALLBACK_EXPIRY_MARGIN`; `pub(crate) fn from_py_callback_with_ttl(callback: Py<PyAny>, ttl: Duration, margin: Duration) -> Self` supports deterministic expiry tests.
- `pub fn is_refreshable(&self) -> bool` is `false` only for `Static`.
- `pub async fn get_token(&self, force_refresh: bool) -> Result<String, DatabricksError>`:
  - `Static` returns the trimmed token; callers check `is_refreshable()` before a `401` retry.
  - `Callback` first checks `cache.lock().unwrap_or_else(PoisonError::into_inner)` [^cleanup-spec]: when `!force_refresh` and a cached entry exists with `Instant::now() + margin < entry.expires_at`, return `entry.token.to_string()` directly in Rust without invoking `spawn_blocking` or `Python::attach`.
  - Only on cache miss, near-expiry, or `force_refresh == true` does `Callback` run `tokio::task::spawn_blocking`, attach with `Python::attach`, call `callback.call1(py, (force_refresh,))`, extract and validate `String`, and store `(Arc::from(token), Instant::now() + ttl)` in `cache` under `.unwrap_or_else(PoisonError::into_inner)`.
  - Python exceptions become `DatabricksError::Auth(sanitize_secret_text(&err.to_string()))`.
- Every variant rejects empty tokens and tokens containing `\r` or `\n` with `DatabricksError::Auth`.
- Manual `Debug` prints `TokenSource::Static([REDACTED])`, `TokenSource::Callback`, or `TokenSource::Custom`.
- Never hold the cache `Mutex` across `spawn_blocking` or while Python executes.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `from_static("  ")` | `Auth` error |
| Static token with `\n` | `Auth` error from `get_token` |
| `format!("{:?}", source)` | Contains `[REDACTED]`, never the token |
| Callback called twice with `force_refresh = false` within TTL | Python callback invoked once; second call served from Rust cache |
| Callback called with `force_refresh = true` or after TTL minus margin | Python callback invoked again with updated token cached |
| Callback from a multi-thread Tokio runtime | Returns tokens with no deadlock |
| Callback returning `""` | `Auth` error |
| Callback raising `RuntimeError("Bearer abc")` | `Auth` error with `Bearer [REDACTED]` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib token:: --quiet
```

## Acceptance Criteria

- Steady-state `Callback` hits return from Rust memory without calling `spawn_blocking` or `Python::attach`.
- Cache miss, near-expiry, and `force_refresh = true` invoke the Python callback under `spawn_blocking` + `Python::attach` with no lock held across the call.
- Cache mutex locks recover poison via `.unwrap_or_else(PoisonError::into_inner)`.
- CRLF header injection is rejected for every variant, and `token::` tests pass.

[^chapter-spec]: `.agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md` — Crate layout, Rust token cache, and failure modes.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — PA-22 mutex poison recovery policy.
