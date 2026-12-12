---
type: Task
id: static-files-plugin:t03
chapter_id: null
title: Align the Rust static MIME table with Python
description: Extend vertebra-http mime_for_path to the spec's extension table with case-insensitive matching and no allocation, keeping HTML as text/html.
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-http/src/assets.rs
files:
  - src/rs/vertebra-http/src/assets.rs
tests:
  - src/rs/vertebra-http/src/assets.rs
estimated_loc: 60
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: rust-mime
    resource: repo:src/rs/vertebra-http/src/assets.rs::mime_for_path
    title: "Rust static asset MIME table"
  - id: rust-isolation
    resource: repo:src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy
    title: "Cross-origin isolation policy that compares the MIME string to text/html"
tags: [static-files, rust, mime, parity]
---

# t03 — Rust MIME Table Alignment

## Objective & Scope Boundary

Make `mime_for_path` [^rust-mime] return the Rust column of the spec's extension table, matching extensions case-insensitively (spec R5).
Change only `src/rs/vertebra-http/src/assets.rs`. Leave `dev_proxy.rs`, response building, and HTML charset handling unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/assets.rs` — `mime_for_path`, its two callers (index build and live resolve), `CrossOriginIsolationPolicy::apply` [^rust-isolation], and `mod tests::test_mime_types`.
- Spec section 2 "Extension Table".

## Contracts & Edge Cases

- Keep the signature `fn mime_for_path(path: &Path) -> &'static str`.
- HTML (`html`, `htm`) returns exactly `"text/html"`. `CrossOriginIsolationPolicy::apply` compares the MIME string to `"text/html"`.
- `txt` returns `"text/plain; charset=utf-8"`.
- Match case-insensitively without heap allocation. Compare arms with `eq_ignore_ascii_case`, or lowercase into a small stack buffer and fall back to `application/octet-stream` for extensions longer than the buffer.
- `br`, `gz`, `zst`, missing extensions, and non-UTF-8 extensions return `application/octet-stream`.
- Do not change sidecar selection. It already uses the logical path's MIME.

## Test Matrix

Extend `test_mime_types`:

| Input | Expected |
| --- | --- |
| Each extension in the spec table | The Rust column value |
| `APP.JS`, `Index.HTML` | `application/javascript`, `text/html` |
| `app.js.br`, `app.js.gz`, `app.js.zst` | `application/octet-stream` |
| `README` (no extension), `data.bin` | `application/octet-stream` |

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --features tls,compression --all-targets -- -D warnings)
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,compression --lib assets::tests
```

The `tls,compression` features match `make rs-test`, so the gate reuses its build cache. Run `make dev` before `/flow:finish` so `_vertebra` links the updated crate for the full Python suites.

## Acceptance Criteria

- Every row in the test matrix passes.
- Existing `assets::tests` and cross-origin isolation tests pass unchanged.
- Clippy reports no warnings for `vertebra-http`.

[^rust-mime]: repo:src/rs/vertebra-http/src/assets.rs::mime_for_path
[^rust-isolation]: repo:src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy
