---
type: Task
id: native-hot-paths:ch09:t01
chapter_id: ch09-discovery-and-assets
title: Static and discovery serving benchmark
description: Add a Criterion bench that drives discovery and asset requests through the public dispatch entry and record the baseline numbers.
status: draft
state: completed
priority: high
verification_strategy: benchmark
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-http/benches/server_throughput.rs
  - src/rs/vertebra-http/benches/support/mod.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/Cargo.toml
files:
  - src/rs/vertebra-http/benches/static_serving.rs
  - src/rs/vertebra-http/Cargo.toml
tests:
  - src/rs/vertebra-http/benches/static_serving.rs
estimated_loc: 170
plan_revision: 1
plan_commit: null
commit: 843fb8ec
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10
tags: [benchmark, assets, discovery]
---
# t01 — Static and discovery serving benchmark

## Objective & Scope Boundary

Later tasks in this chapter need a before number taken on unchanged code. [^research] This task adds one Criterion bench and records its first run. It changes no production code.

## Bounded Read Manifest

- `response.rs::handle_buffered` and the test helper `isolation_state` show how to build a `ServerState` with `Dispatcher::new_direct` and `Router::from_entries`.
- `benches/server_throughput.rs` shows the crate's Criterion setup.

## Contracts & Edge Cases

The bench builds one temporary directory and one `ServerState` per scenario, then calls `vertebra_http::response::handle_buffered` on a Tokio runtime and reads each body to its end.

Fixture directory: `index.html`, `.vite/manifest.json` with one entry, three imports, and two CSS files, `assets/index-a1b2c3d4.js` (20 KiB) with `.br` and `.gz` sidecars, and `module.wasm` (4 MiB).

Isolation config: `CrossOriginIsolationMode::RequireCorp`, `frontend_prefix: "/site"`, `frontend_asset_dir` set to the fixture, `dev_mode: false`.

| Scenario id | Request |
| --- | --- |
| `discovery_get` | `GET /.well-known/mcp.json`, one document registered through `ServerConfig.discovery` |
| `discovery_not_modified` | Same path with a matching `If-None-Match` |
| `asset_fingerprinted_200` | `GET /site/assets/index-a1b2c3d4.js`, `Accept-Encoding: br` |
| `asset_not_modified` | Same path with a matching `If-None-Match` |
| `asset_wasm_200` | `GET /site/module.wasm` |
| `asset_wasm_head` | `HEAD /site/module.wasm` |
| `spa_navigation` | `GET /site/dashboard`, `Accept: text/html` |
| `frontend_miss` | `GET /site/missing.json` |
| `isolation_off_route_miss` | `GET /nothing` with the default `ServerConfig` |

The bench uses only public items of `vertebra_http`. Add a `[[bench]]` entry named `static_serving` with `harness = false`.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `cargo bench ... -- --test` | Every scenario runs once and asserts its status code (200, 304, or 404) |
| Full run | Criterion prints a time per scenario |

## Verification

```bash
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench static_serving -- --test
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench static_serving -- --warm-up-time 1 --measurement-time 3
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets -- -D warnings)
```

## Acceptance Criteria

- The bench compiles and its `--test` mode passes on unchanged production code.
- The executor writes the nine baseline medians into the table below at sync time.

| Scenario id | Baseline median |
| --- | --- |
| `discovery_get` | recorded at execution |
| `discovery_not_modified` | recorded at execution |
| `asset_fingerprinted_200` | recorded at execution |
| `asset_not_modified` | recorded at execution |
| `asset_wasm_200` | recorded at execution |
| `asset_wasm_head` | recorded at execution |
| `spa_navigation` | recorded at execution |
| `frontend_miss` | recorded at execution |
| `isolation_off_route_miss` | recorded at execution |

## Notes & Discoveries

Baseline on unchanged production code: `dd43135e` in a worktree with its own target directory, carrying this bench with `isolated_state` setting `ServerConfig.discovery` as `HashMap<String, String>` (path to body, so the document has no extra headers). Release-derived bench profile, `--features tls,http3,compression`, `--warm-up-time 1 --measurement-time 3`, macOS arm64 (M1 Max), 2026-11-29, load average 1.9 at start with no other work running. Values are the centre of Criterion's `time: [low estimate high]` line; the two runs are interleaved with the current tree's runs.

| Scenario id | Run 1 | Run 2 |
| --- | --- | --- |
| `discovery_get` | 351.34 ns | 347.28 ns |
| `discovery_not_modified` | 385.53 ns | 376.76 ns |
| `asset_fingerprinted_200` | 88.576 µs | 88.292 µs |
| `asset_not_modified` | 67.272 µs | 67.367 µs |
| `asset_wasm_200` | 260.29 µs | 249.08 µs |
| `asset_wasm_head` | 258.65 µs | 248.76 µs |
| `spa_navigation` | 70.595 µs | 69.215 µs |
| `frontend_miss` | 2.0380 µs | 2.0655 µs |
| `isolation_off_route_miss` | 226.23 ns | 227.21 ns |

- `asset_wasm_head` costs as much as `asset_wasm_200` because the HEAD path reads the whole 4 MiB file and then drops the body.
- The bench sets `ServerConfig.discovery` as `HashMap<String, String>`, the type on unchanged code. t02 changes that field to `Vec<DiscoveryDocumentConfig>` and must update `isolated_state` in `benches/static_serving.rs` in the same edit.
- The manifest fixture holds the `index.html` entry (three imports, two CSS files) plus one record per imported chunk, so the SPA response emits the full `Link` header set. Only `assets/index-a1b2c3d4.js` exists on disk; the other manifest files are never requested.
- The `.br` and `.gz` sidecars hold filler bytes. The server never decodes them.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
