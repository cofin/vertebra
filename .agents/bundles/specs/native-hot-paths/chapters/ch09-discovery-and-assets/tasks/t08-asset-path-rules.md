---
type: Task
id: native-hot-paths:ch09:t08
chapter_id: ch09-discovery-and-assets
title: Asset path rules and header constants
description: Reject traversal per segment, take fingerprint status from the build manifest, use HeaderName constants, and resolve live requests in one blocking hop against a root canonicalized once.
status: draft
state: pending
priority: high
verification_strategy: unit-test
worksheet_format: compact
depends_on: ["native-hot-paths:ch09:t01"]
read_set:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/dev_proxy.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - .agents/skills/http-ingress
files:
  - src/rs/vertebra-http/src/assets.rs
tests:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 items 4, 7, and 8
tags: [assets, http-ingress, correctness]
---
# t08 — Asset path rules and header constants

## Objective & Scope Boundary

This task fixes the correctness items and the per-request filesystem hops in `assets.rs` for directories served live. [^research] It keeps the public signatures of `AssetManager`. The startup index is t09 and body streaming is t10.

## Bounded Read Manifest

- `assets.rs`: `CrossOriginIsolationPolicy::apply`, `AssetManager::with_config`, `load_manifest`, `serve_static_representation`, `resolve_precompressed_sidecar`, `is_fingerprinted_filename`, `ManifestEntry`.
- `response.rs`: the two call sites of `serve_static_representation`.

## Contracts & Edge Cases

Header constants at module scope:

```rust
const CROSS_ORIGIN_RESOURCE_POLICY: HeaderName = HeaderName::from_static("cross-origin-resource-policy");
const CROSS_ORIGIN_OPENER_POLICY: HeaderName = HeaderName::from_static("cross-origin-opener-policy");
const CROSS_ORIGIN_EMBEDDER_POLICY: HeaderName = HeaderName::from_static("cross-origin-embedder-policy");
const SEC_FETCH_DEST: HeaderName = HeaderName::from_static("sec-fetch-dest");
```

`apply` uses them for every insert, remove, and get. The response builders in `serve_static_representation` use `http::header` constants (`ETAG`, `CACHE_CONTROL`, `VARY`, `CONTENT_TYPE`, `ACCEPT_RANGES`, `CONTENT_RANGE`, `CONTENT_LENGTH`, `CONTENT_ENCODING`, `LINK`) and `HeaderValue::from_static` for fixed values.

Traversal: replace `clean.contains("..")` with a private `has_parent_segment(clean: &str) -> bool` that splits on `/` and `\` and returns true when any segment equals `..`.

Fingerprint status:

- `ManifestEntry` gains `assets: Option<Vec<String>>`.
- `AssetManager` gains `fingerprinted: HashSet<String>`, built once from every entry's `file`, `css`, and `assets`.
- A request is fingerprinted when its clean relative path is in that set. When the manager has no manifest, `is_fingerprinted_filename` decides and keeps its digit requirement.

Preload links: move the manifest walk into `fn preload_links(manifest: &Manifest) -> Vec<HeaderValue>` and call it once in `with_config`. `AssetManager` stores the result as `index_links`. The response path appends the stored values.

Canonical root: `AssetManager` gains `canonical_root: OnceLock<Option<PathBuf>>`. `with_config` fills it when the directory exists. A directory that appears later is canonicalized on first use.

One blocking hop: add

```rust
struct ResolvedAsset {
    effective: PathBuf,
    read_path: PathBuf,
    len: u64,
    mtime_secs: u64,
    sidecar: Option<(PathBuf, &'static str)>,
    spa_fallback: bool,
}
fn resolve_live(root: &Path, canonical_root: Option<&Path>, clean: &str, allow_spa_fallback: bool, confine: bool, accept_encoding: &str, want_sidecar: bool) -> Option<ResolvedAsset>;
```

`serve_static_representation` calls it through `tokio::task::spawn_blocking` once per request. It performs the existence check, SPA fallback choice, canonicalize of the target and sidecar when `confine` is true, the prefix check against `canonical_root`, and the metadata read. No `Path::exists`, `is_file`, or `canonicalize` call remains on the async path.

| Case | Behavior |
| --- | --- |
| `chunk..abc.js` | Served |
| `../secret`, `a/../b`, `a\..\b` | `None` |
| `index-AbCdEfGh.js` listed in the manifest | `immutable` cache policy |
| `index-B_x-9aQz.js` listed in the manifest | `immutable` cache policy |
| `jquery.plugin.js`, no manifest | Not `immutable` |
| `app.a1b2c3d4.js`, no manifest | `immutable` |
| Symlink leaving the root, `confine` true | `None` |
| Static directory missing at startup and created later | Served; the root is canonicalized once on first use |
| `confine` false | No canonicalize call at all, as today |

## Test Matrix

Unit tests in `assets.rs`:

| Test | Expectation |
| --- | --- |
| `serves_names_with_double_dots` | 200 for `/chunk..abc.js` |
| `rejects_parent_segments` | `None` for the three traversal forms |
| `manifest_marks_letter_only_hash_immutable` | `cache-control` holds `immutable` |
| `manifest_marks_hash_with_separator_immutable` | Same for `index-B_x-9aQz.js` |
| `heuristic_keeps_digit_rule_without_manifest` | `jquery.plugin.js` is not immutable; `app.a1b2c3d4.js` is |
| `preload_links_are_built_once_and_deduplicated` | `preload_links` returns the entry script, its CSS, and each import once |
| `confined_symlink_escape_is_refused` (unix) | `None` |
| `isolation_headers_use_constants` | `apply` output equals the current header set for document, worker, and script |

`tests/it/assets_and_observability.rs` passes unchanged.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib -- assets response::tests::scoped_cross_origin response::tests::static_mount
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it assets_and_observability
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench static_serving -- --warm-up-time 1 --measurement-time 3 asset_ spa_ frontend_
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
```

## Acceptance Criteria

- All listed tests pass and the existing isolation tests in `response.rs` pass.
- `asset_fingerprinted_200` and `asset_not_modified` medians are at most 70 percent of the t01 baseline, from four blocking hops down to one.
- `spa_navigation` median is at most 80 percent of the t01 baseline.

| Scenario id | t01 baseline | After t08 |
| --- | --- | --- |
| `asset_fingerprinted_200` | from t01 | recorded at execution |
| `asset_not_modified` | from t01 | recorded at execution |
| `spa_navigation` | from t01 | recorded at execution |
| `frontend_miss` | from t01 | recorded at execution |

## Notes & Discoveries

Done in `src/rs/vertebra-http/src/assets.rs`: the four `HeaderName` constants, `http::header` constants in the response path, `has_parent_segment`, `ManifestEntry.assets`, the `fingerprinted` set, `preload_links` and `index_links`, `canonical_root`, `ResolvedAsset`, and `resolve_live` behind one `spawn_blocking` hop. The eight tests in the Test Matrix exist, plus `confined_root_created_after_startup_is_served`.

Verified: the `--lib` command passes (19 passed, 0 failed). `rustfmt --check` is clean on `assets.rs`. `cargo clippy -p vertebra-http --lib --bins --benches --features tls,http3,compression -- -D warnings` is clean; the lib-test target was not re-linted after the last test-only edit.

Not verified:

- `cargo test ... --test it assets_and_observability` and `clippy --all-targets` do not compile because `tests/it/server.rs:713` still passes a `HashMap` for `ServerConfig.discovery` (t02, in progress). No `assets.rs` error is reported.
- `cargo fmt --all -- --check` reports diffs only in `vertebra-http/src/realtime.rs` and `tests/it/pubsub_broker.rs`, which belong to other tasks.
- No after-t08 measurement exists. The acceptance table stays empty and the 70 and 80 percent criteria are unchecked.

Facts the plan did not state:

- The Verification bench command fails with `unexpected argument found`: Criterion takes one filter. Use `'asset_|spa_|frontend_'`.
- `frontend_miss` moves from two inline `stat` calls to one blocking hop, so it is expected to be slower until t09 indexes the directory.
- `canonical_root` holds `Some(None)` when the directory exists and cannot be canonicalized; confined requests are then refused. An absent directory leaves the lock unset.
- `resolve_live` reuses the metadata of the requested path for length and mtime under `confine`, instead of a second `metadata` call on the canonical path.
- A `Link` value that is not a valid header value is skipped; before, it made the response builder panic.
- With a manifest present, a file missing from it is not `immutable` even when its name passes the filename heuristic.

Next step: once t02 compiles, run the `--test it` and `clippy --all-targets` commands, then the bench with the regex filter on a quiet machine, and fill the table.

After-chapter numbers (t08 through t10 together; no separate after-t08 run exists), load average 46 and 26:

| Scenario id | t01 baseline | After t10, run 1 | After t10, run 2 |
| --- | --- | --- | --- |
| `asset_fingerprinted_200` | 159.09 / 183.56 µs | 1.5490 µs | 2.2613 µs |
| `asset_not_modified` | 365.48 / 129.80 µs | 1.3618 µs | 1.4084 µs |
| `spa_navigation` | 155.28 / 126.48 µs | 34.559 µs | 37.112 µs |
| `frontend_miss` | 3.7536 / 2.3561 µs | 894.80 ns | 947.01 ns |

- Resolved: `--test it assets_and_observability` compiles and passes. The `tests/it/server.rs` blocker is fixed.
- `cargo fmt --all -- --check` still reports diffs in ch08 files (`response.rs` realtime imports and call, `realtime.rs`). `rustfmt --edition 2024 --check` is clean on `assets.rs` and `dev_proxy.rs`, and on every ch09 hunk of `response.rs`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
