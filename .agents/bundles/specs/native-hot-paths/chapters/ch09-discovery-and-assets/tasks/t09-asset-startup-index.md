---
type: Task
id: native-hot-paths:ch09:t09
chapter_id: ch09-discovery-and-assets
title: Startup asset index and SPA response
description: Index production build directories once at startup and serve lookups, misses, conditional replies, and the SPA index from that index.
status: draft
state: completed
priority: high
verification_strategy: unit-test
worksheet_format: full
depends_on: ["native-hot-paths:ch09:t04", "native-hot-paths:ch09:t08"]
read_set:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/config.rs
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/cli/dev.py
  - .agents/skills/http-ingress
files:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/server.rs
tests:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/response.rs
estimated_loc: 340
plan_revision: 2
plan_commit: null
commit: 766d0986
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 items 4 and 5
tags: [assets, http-ingress, startup-index]
---
# t09 — Startup asset index and SPA response

## Objective & Scope Boundary

With isolation on and prefix `/`, every router 404 probes the filesystem and every asset hit pays metadata calls. [^research] After this task a production build directory is walked once at startup. Hits, misses, 304 replies, and the SPA index are answered from memory, and only a body read touches the disk. Body caching and streaming are t10.

## Bounded Read Manifest

- `assets.rs` after t08: `AssetManager`, `StaticAssetServeConfig`, `resolve_live`, `ResolvedAsset`, `preload_links`.
- `server.rs`: `StaticAssetMount::from_config` and the `frontend_assets` construction in `ServerState::new`.
- `response.rs`: the static mount loop and the `RouterError::NotFound` branch. They call `serve_static_representation` and need no edit.
- `cli/run.py` and `cli/dev.py`: where `VERTEBRA_STATIC_DIR` and `VERTEBRA_DEV` are set.

## Symbol & Signature Contracts

`assets.rs`:

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AssetDirectoryMode {
    #[default]
    Live,
    IndexedWhenManifest,
    Indexed,
}

pub struct StaticAssetServeConfig {
    // existing fields
    pub directory_mode: AssetDirectoryMode,
}

const MAX_INDEXED_FILES: usize = 50_000;

struct IndexedSidecar { path: PathBuf, len: u64, encoding: &'static str, etag: HeaderValue, etag_str: Box<str> }

struct IndexedMeta { len: u64, mtime_secs: u64, etag: HeaderValue, etag_str: Box<str> }

struct IndexedAsset {
    path: PathBuf,
    meta: RwLock<IndexedMeta>,
    mime: &'static str,
    content_type: HeaderValue,
    cache_control: HeaderValue,
    sidecars: Vec<IndexedSidecar>,
}

struct AssetIndex {
    entries: HashMap<Box<str>, Arc<IndexedAsset>>,
    spa_index: Option<Arc<IndexedAsset>>,
}

impl AssetIndex {
    fn build(root: &Path, config: &StaticAssetServeConfig, fingerprinted: &HashSet<String>) -> Option<Self>;
    fn get(&self, clean: &str) -> Option<&Arc<IndexedAsset>>;
}
```

`meta` is a `std::sync::RwLock`. The workspace has no `arc-swap` dependency and this task adds none. Readers hold the lock only to clone the two header values.

`AssetManager` gains `index: Option<AssetIndex>`, built in `with_config` when all of these hold:

- `dev_proxy_url` is `None` and the directory exists.
- `directory_mode` is `Indexed`, or it is `IndexedWhenManifest` and `manifest` is `Some`.
- The walk finds at most `MAX_INDEXED_FILES` regular files.

`AssetIndex::build` rules:

- Walk with `std::fs::read_dir` from the canonical root. Follow symlinks through `std::fs::canonicalize` and drop any entry whose canonical path is outside the root.
- Key each entry by its relative path with `/` separators.
- Skip paths for which `is_protected_build_metadata` is true. The serve path still returns its 404 for them before the lookup.
- Attach `.zst`, `.br`, and `.gz` files as sidecars of their base file in that preference order. Sidecar files are also indexed under their own names.
- ETag text keeps today's format: `W/"{len:x}-{mtime:x}"` and `W/"{len:x}-{mtime:x}-{enc}"`.
- `cache_control` uses the `fingerprinted` set from t08, then the heuristic when no manifest exists.
- `spa_index` is the entry for `index.html`.

`serve_static_representation` with an index:

1. Reject traversal and protected metadata as today.
2. Look up `clean` (`index.html` for an empty path). On a miss, use `spa_index` when `config.spa_fallback && allow_spa_fallback`; otherwise return `None`. No filesystem call occurs on a miss.
3. Pick the sidecar from `Accept-Encoding` among the indexed sidecars when no `Range` header is present.
4. Answer `If-None-Match` from the stored ETag with no filesystem call.
5. For 200 and 206, open the file and read as today inside one `spawn_blocking` hop. In that hop compare `fstat` length and mtime with the entry. On a difference, write the new values and ETag into `meta` and build the response from the live values.
6. Append `index_links` when the served entry is `index.html`.

`confine_to_root` needs no work in indexed mode because the index holds only paths inside the root.

`server.rs`:

- `StaticAssetMount::from_config(cfg: &StaticMountConfig, dev_mode: bool)`. It sets `directory_mode` to `Live` when `dev_mode` is true and `IndexedWhenManifest` otherwise.
- `frontend_assets` is built with `AssetManager::with_config` and `directory_mode: Indexed` when `config.dev_mode` is false, `Live` otherwise.
- `ServerState::new` passes `config.dev_mode` to `from_config`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `dev_mode` true | Live mode everywhere; files written by the dev build are visible at once |
| Static mount without a manifest (uploads directory) | Live mode; files added at run time are served |
| File added to an indexed directory after startup | Miss until restart; documented in `docs/usage/native-webview.md` |
| File replaced in place in an indexed directory | Next 200 detects the change, refreshes the entry, and serves the new bytes with a new ETag |
| File deleted from an indexed directory | The open fails and the request returns `None`, which becomes 404 |
| More than 50,000 files | `warn!` once; the manager stays live |
| Directory missing at startup | No index; live mode |
| Isolation off | `frontend_assets` is `None`; nothing is walked for it |
| Empty `Accept-Encoding` | The identity entry is served |
| `Range` request | Served from the identity file with the indexed length |
| `index.html` absent | `spa_index` is `None`; SPA fallback returns `None` |

## Public-Seam Test Blueprint

Unit tests in `assets.rs`:

- `indexed_mode_answers_conditionals_from_memory`: rename a file after startup; a conditional request carrying the stored ETag still returns 304.
- `indexed_mode_misses_without_filesystem`: create a file after startup; the request returns `None`.
- `indexed_when_manifest_stays_live_without_manifest`: a file created after startup is served.
- `indexed_entry_refreshes_after_in_place_replace`: rewrite a file with a different length; the next GET returns the new body and a new ETag.
- `indexed_sidecar_negotiation`: `br`, `gzip`, `zstd`, identity, and `q=0` cases return the same encodings as live mode.
- `indexed_symlink_escape_is_absent` (unix).
- `index_limit_keeps_manager_live`: with the limit lowered through a `#[cfg(test)]` constructor argument.
- `spa_index_carries_precomputed_links`.

Dispatch tests in `response.rs`:

- The existing `scoped_cross_origin_isolation_applies_to_native_assets_and_conditional_replies` passes with `dev_mode: false`, which is the default it already uses.
- `frontend_miss_does_not_fall_back_for_asset_paths`: `GET /site/missing.json` returns 404 and `GET /site/nested` with `Accept: text/html` returns the index with its `Link` headers.
- `dev_mode_serves_files_created_after_startup`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib -- assets response::tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it assets_and_observability
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench static_serving -- --warm-up-time 1 --measurement-time 3 asset_ spa_ frontend_ isolation_off
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
```

## Acceptance Criteria

- All listed tests pass.
- `asset_not_modified` median is at most 10 percent of the t01 baseline, because it does not touch the filesystem.
- `frontend_miss` median is at most the `isolation_off_route_miss` median of the same run plus 0.6 µs, and at most 40 percent of the t01 baseline. The router miss is the floor every frontend miss pays before the index lookup.
- `spa_navigation` median is at most 50 percent of the t01 baseline.
- `isolation_off_route_miss` stays within 5 percent of the t01 baseline.
- Startup cost of the walk on the bench fixture is under 5 ms, measured with `Instant` in a test and recorded here.

| Scenario id | t01 baseline | After t08 | After t09 |
| --- | --- | --- | --- |
| `asset_fingerprinted_200` | from t01 | from t08 | recorded at execution |
| `asset_not_modified` | from t01 | from t08 | recorded at execution |
| `spa_navigation` | from t01 | from t08 | recorded at execution |
| `frontend_miss` | from t01 | from t08 | recorded at execution |
| `isolation_off_route_miss` | from t01 | n/a | recorded at execution |

## Notes & Discoveries

- `StaticAssetMount::from_config` has one caller, in `ServerState::new`.
- `AssetManager::new` keeps `Live` as its default, so library callers and the existing integration tests see no change.

- Done: `AssetDirectoryMode`, `StaticAssetServeConfig.directory_mode`, `AssetIndex` with `IndexedAsset`, `IndexedMeta`, and `IndexedSidecar`, the startup walk, `select_indexed`, `AssetManager::is_indexed`, `StaticAssetMount::from_config(cfg, dev_mode)`, and an indexed `frontend_assets` outside dev mode. The eight assets tests and the three response tests in the blueprint exist and pass, plus `index_build_on_bench_fixture_records_startup_cost`.
- Design change: sidecar ETags live in `IndexedMeta.sidecar_etags` beside the identity ETag, because sidecar ETags are derived from the base file's length and mtime and must change when the base entry refreshes. `IndexedSidecar` holds `path`, `len`, `encoding`, and the t10 body slot. `IndexedAsset` holds no `content_type` value; `HeaderValue::from_static(mime)` costs nothing.
- Design change: symlinked files inside the root are indexed; symlinked directories are not followed, which rules out walk cycles.
- `AssetManager::build(static_dir, dev_proxy_url, config, max_indexed_files)` is the private constructor the limit test calls; `with_config` passes `MAX_INDEXED_FILES`.
- Verified: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib -- assets response::tests dev_proxy` (51 passed), `--test it -- mcp_discovery_bridge assets_and_observability streaming_body` (30 passed), the bench in `--test` mode (nine scenarios succeed).
- Acceptance, quiet host (release-derived bench profile, `dd43135e` worktree as the t01 baseline and the current tree, two interleaved runs, macOS arm64 M1 Max, 2026-11-29, load average 1.9 at start):

  | Scenario id | t01 baseline (run 1 / run 2) | Current tree (run 1 / run 2) | Share of baseline | Bound |
  | --- | --- | --- | --- | --- |
  | `asset_fingerprinted_200` | 88.576 / 88.292 µs | 1.4262 / 1.4191 µs | 1.6 percent | none (t10: 25 percent) |
  | `asset_not_modified` | 67.272 / 67.367 µs | 1.2288 / 1.2244 µs | 1.8 percent | 10 percent, met |
  | `spa_navigation` | 70.595 / 69.215 µs | 23.307 / 23.124 µs | 33 percent | 50 percent, met |
  | `frontend_miss` | 2.0380 / 2.0655 µs | 787.59 / 781.92 ns | 38 percent | router miss + 0.6 µs and 40 percent, met |
  | `isolation_off_route_miss` | 226.23 / 227.21 ns | 246.44 / 247.68 ns | +9 percent | within 5 percent; see the router-miss row below |

  `frontend_miss` is about 0.78 µs, of which the router miss (`isolation_off_route_miss`) alone is 0.25 µs, so the index lookup and 404 response add about 0.54 µs over the router floor (bound 0.6 µs). A 10 percent share of baseline (0.20 µs) sits below the router floor. The +9 percent on `isolation_off_route_miss` in this table is the router rise t02 records and removes.
- Startup walk on the bench fixture (debug build, `index_build_on_bench_fixture_records_startup_cost --nocapture`, load average about 10): 480 µs, 433 µs, and 463 µs on three runs after a first cold run of 6.36 ms. Under the 5 ms target once the directory is in the page cache.
- Documented the restart rule for indexed directories in `docs/usage/native-webview.md`.

- `isolation_off_route_miss` after the allocation-free router miss (`Router::resolve_method`, see t02): 225.28 / 219.89 ns against 226.95 / 229.50 ns for `dd43135e` in the same session (-2.5 percent, bound 5 percent, met). `frontend_miss` in the same runs: 782.88 / 761.79 ns against 2.0789 / 2.1279 µs (37 percent of baseline, bound 40 percent, met), and 0.54 to 0.56 µs above the router miss of the same run (bound 0.6 µs, met).
- Every acceptance bound is met. The index code is in `766d0986`; the allocation-free router miss is t02's.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
