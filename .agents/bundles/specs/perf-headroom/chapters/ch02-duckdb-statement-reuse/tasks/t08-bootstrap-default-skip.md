---
type: Task
id: "perf-headroom:ch02:t08"
chapter_id: ch02-duckdb-statement-reuse
title: Skip bootstrap statements that restate engine defaults
description: Leave out the parquet_metadata_cache and enable_http_metadata_cache SET statements when they set the verified engine default of false, prove final settings match the full bootstrap, correct the bootstrap property docstrings, and measure open time.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd_with_bench
worksheet_format: compact
depends_on: ["perf-headroom:ch02:t06", "perf-headroom:ch02:t07"]
read_set:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-db/src/duckdb/mod.rs
  - src/py/vertebra/_duckdb.pyi
  - src/py/vertebra/db/adapters/duckdb/_base.py
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/py/vertebra/_duckdb.pyi
  - src/py/vertebra/db/adapters/duckdb/_base.py
tests:
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_bootstrap_skip_keeps_final_settings
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_bootstrap_keeps_cache_settings_named_in_config
estimated_loc: 190
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Verified defaults, bootstrap skip contract, and measurement procedure"
  - id: open
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::open
    title: "Pool open and session bootstrap"
  - id: bootstrap
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::apply_session_bootstrap
    title: "Per-connection bootstrap runner"
  - id: db-config
    resource: repo:src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig::bootstrap_statements
    title: "Bootstrap SET statement text"
  - id: stub
    resource: repo:src/py/vertebra/_duckdb.pyi
    title: "bootstrap_statements property docstrings"
  - id: base
    resource: repo:src/py/vertebra/db/adapters/duckdb/_base.py::_DuckDBDriverBase.executed_bootstrap_statements
    title: "Driver property that reports the bootstrap list"
  - id: libduckdb
    resource: https://crates.io/crates/libduckdb-sys/1.20001.0
    title: "DuckDB v2.0.1 settings.hpp, parquet_extension.cpp, physical_set.cpp, extension_entries.hpp"
tags: [duckdb, bootstrap, performance]
---

# Skip bootstrap statements that restate engine defaults

## Goal

An open with `parquet_metadata_cache=False` does not load `parquet` just to set its option to the default. Final session settings stay identical to today's.[^chapter]

## Verified Defaults

- `parquet_metadata_cache` defaults to `false` (`extension/parquet/parquet_extension.cpp`, `AddExtensionOption`).[^libduckdb]
- `enable_http_metadata_cache` is a core setting with default `"false"` (`src/include/duckdb/main/settings.hpp`).
- `httpfs_connection_caching` is registered by `httpfs`, whose source is not bundled. Its statement always runs.
- `SET` of an option no loaded extension registers autoloads its owner (`physical_set.cpp` `SetVariable`).

## Changes

1. In `DuckDBInner::open`, build `session_stmts` from `bootstrap_stmts` without `SET parquet_metadata_cache = false` and `SET enable_http_metadata_cache = false`.[^open] Match the exact text `DuckdbConfig::bootstrap_statements` emits.[^db-config] Keep a statement when `custom_config` has a key equal to its setting name, trimmed and case-insensitive.
2. Pass `session_stmts` to `apply_session_bootstrap`.[^bootstrap] Store the full `bootstrap_stmts` in `bootstrap_statements` as today.
3. Change both `bootstrap_statements` stub docstrings to: "Return the session bootstrap `SET` statements; workers skip those that set an engine default."[^stub]
4. Change the `executed_bootstrap_statements` docstring in `_base.py` to: "Return the session bootstrap `SET` statements; workers skip those that set an engine default."[^base] ch02:t06 already removed the file's `from __future__ import annotations`.

## Tests

Both in `inner.rs` `mod tests`. `settings(conn)` runs `SELECT name, value FROM duckdb_settings() ORDER BY name`.

| Test | Steps | Asserts |
| --- | --- | --- |
| `test_bootstrap_skip_keeps_final_settings` | Pool A: `open(":memory:", false, 1, Some(256 MiB), Some(2), None, false, true, false, None, None, None)`. Reference B: `Connection::open_in_memory_with_flags(Config::default())`, then `apply_session_bootstrap(&mut b, &a.bootstrap_statements, None, None)`. On A, read `loaded` for `parquet` from `duckdb_extensions()`. Then on both, run `SELECT current_setting('parquet_metadata_cache')` and `SELECT current_setting('enable_http_metadata_cache')`, then `settings`. | A lists both skipped statements in `bootstrap_statements`. `parquet` is not loaded on A before the `current_setting` call. Each `current_setting` result is equal on A and B, compared with `.ok()`. `settings(A) == settings(B)`. |
| `test_bootstrap_keeps_cache_settings_named_in_config` | Pool A with `enable_http_metadata_cache=false` and `custom_config = {"enable_http_metadata_cache": "true"}`. Reference B: `Config::default().with("enable_http_metadata_cache", "true")`, then the full bootstrap. | `current_setting('enable_http_metadata_cache')` is `false` on both. |

Two exceptions are allowed, and each is recorded in the commit body:

- If loading `httpfs` also loads `parquet` on this build, drop the `loaded` assertion.
- If `settings(A)` and `settings(B)` differ, they may differ only in names from this closed set: the eight options `parquet_extension.cpp` registers (`binary_as_string`, `parquet_can_have_nan`, `disable_parquet_prefetching`, `prefetch_all_parquet_files`, `parquet_prefetch_column_gap`, `parquet_metadata_cache`, `parquet_use_page_index`, `enable_geoparquet_conversion`), and the 39 settings that `EXTENSION_SETTINGS` in `extension_entries.hpp` maps to `httpfs`.[^libduckdb] Write that set as a `const` array in the test and exclude only those names. Any other difference fails the test.

## Measurement

Follow the chapter's Measurement Procedure with `T=.tmp/bench/ch02-t08`. Each round runs the DuckDB capture from ch02:t03 section 7. The deciding case is `vertebra-duckdb-sync` `open_pool`; per-call cases are recorded to show no change.

The change stays only if the `open_pool` median improves by more than the spread, where spread is the larger of the two sides' (maximum minus minimum) across the five rounds. Otherwise revert `inner.rs`, the stub, and the `_base.py` docstring, keep both tests, and record the numbers in the commit body.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo test -p vertebra-duckdb -q -- bootstrap)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._duckdb
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Then run the chapter check.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^open]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::open
[^bootstrap]: repo:src/rs/vertebra-duckdb/src/inner.rs::apply_session_bootstrap
[^db-config]: repo:src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig::bootstrap_statements
[^stub]: repo:src/py/vertebra/_duckdb.pyi
[^base]: repo:src/py/vertebra/db/adapters/duckdb/_base.py::_DuckDBDriverBase.executed_bootstrap_statements
[^libduckdb]: https://crates.io/crates/libduckdb-sys/1.20001.0
