---
type: Task
id: "perf-headroom:ch06:t01"
chapter_id: ch06-http-ingress
title: Criterion micro groups for ingress hot paths
description: Add Criterion groups to server_throughput for compression offload, proxy header stripping, header and path-parameter encoding, response building, access-log capture, and the expiry sweep, and record before numbers.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-http/benches/server_throughput.rs
  - src/rs/vertebra-http/benches/static_serving.rs
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/src/tls.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
  - src/rs/vertebra-http/src/access_log.rs
  - tools/benchmarks/baseline.py
files:
  - src/rs/vertebra-http/benches/server_throughput.rs
tests:
  - src/rs/vertebra-http/benches/server_throughput.rs
estimated_loc: 240
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "Existing Criterion groups and harness style"
  - id: static-bench
    resource: repo:src/rs/vertebra-http/benches/static_serving.rs
    title: "In-process ServerState benchmark pattern"
  - id: buffered-entry
    resource: repo:src/rs/vertebra-http/src/response.rs::handle_buffered_with_peer
    title: "Production buffered request entry"
  - id: baseline-tool
    resource: repo:tools/benchmarks/baseline.py::find_criterion_estimates
    title: "Criterion estimate discovery"
tags: [benchmarks, criterion, http]
---

# ch06:t01 — Criterion Micro Groups for Ingress Hot Paths

## Objective & Scope Boundary

Give every R6.3–R6.8 change a benchmark id with a before number (R6.9). The groups go into the existing `server_throughput` target, which `make rs-bench` and `make bench-check` already run.[^benches]
`find_criterion_estimates` discovers new ids from `target/criterion`, so no tool change is needed.[^baseline-tool]
This task changes no production code.

## Bounded Read Manifest

- `benches/server_throughput.rs` — group style, runtime setup, `criterion_group!` list.
- `benches/static_serving.rs` — building a `ServerState` with `Dispatcher::new_direct` and driving a request in-process.[^static-bench]
- `response.rs::handle_buffered_with_peer` — the production entry for buffered requests.[^buffered-entry] Do not use `handle_buffered`; ch09 removes it.
- The public functions each group calls, named below.

## Contracts & Edge Cases

Add one `fn bench_<group>(c: &mut Criterion)` per group and append each to `criterion_group!`. Add one line per group to the module doc comment. Leave the existing `bridge_dispatch` doc line alone; ch09 corrects it.

| Group | Ids | What each iteration does |
| --- | --- | --- |
| `compression_offload` | `zstd_1k`, `zstd_16k`, `gzip_1k`, `gzip_16k`, `brotli_1k` | `CompressionOffloadConfig::compress_if_eligible` on a deterministic JSON-like body; fresh `HeaderMap` with `content-type: application/json` from `iter_batched` setup |
| `proxy_headers` | `default_config_browser_headers`, `trusted_cidrs_untrusted_peer`, `spoofed_identity_headers` | `tls::strip_untrusted_proxy_headers` on a 12-header browser map; the third id adds two identity names with duplicates and clones the map in setup |
| `header_encoding` | `request_headers_browser`, `request_headers_small`, `route_params_two` | `response::encode_header_map_compact` on 12 and 3 headers; `Router::resolve_method` on `/users/{id}/posts/{post}`, compiled once through `RouteTable::insert` and `Router::from_table`, then `RouteMatch::encoded_params` |
| `response_build` | `headers_1`, `headers_4`, `headers_12` | `response::build_response(PendingResponse::unary(200, hdrs, body))`; setup builds `hdrs` with `Bytes::copy_from_slice` of an `encode_headers_compact` buffer, as the worker does |
| `access_log_capture` | `livez_unlogged`, `livez_combined`, `livez_json` | `handle_buffered_with_peer` for `GET /livez` with `Host`, `Referer`, and `User-Agent`; logged ids set `state.access_logger` to a logger writing to `std::io::sink()` |
| `correlation_sweep` | `empty_8192`, `in_flight_64_of_8192` | `InFlightRequests::take_expired_with_worker(Duration::from_secs(30))` on a slab of 8,192 slots |

- Generate bodies with a fixed-seed generator in the bench file; no new dependency.
- Use `std::hint::black_box` on inputs and results.
- Use `BatchSize::SmallInput` for every `iter_batched` call.
- The browser header set: `host`, `user-agent` (about 120 bytes), `accept`, `accept-language`, `accept-encoding`, `cookie` (about 400 bytes), `referer`, `sec-fetch-mode`, `sec-fetch-site`, `sec-fetch-dest`, `connection`, `cache-control`.
- `livez_json` uses `AccessLogger::with_request_logging_writer` with `AccessLogFormat::Json` and request fields `method`, `path`, `query`, `host`, `client_ip`, `referer`, `user_agent`.
- If `/livez` is not answered in Rust by `try_intercept_health` under the bench config, use another path that `dispatch_request_inner` answers before admission, and record which.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `cargo test --bench server_throughput` with `tls,http3,compression` | Every new id runs once in Criterion test mode and exits 0 |
| Before numbers | Five runs per id recorded in the commit body |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-http --benches --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --bench server_throughput)
```

Then, on a quiet host (ch01 Quiet-Host Rule), inside the same environment:

```bash
(cd src/rs && for r in 1 2 3 4 5; do cargo bench -p vertebra-http --features tls --bench server_throughput -- 'compression_offload|proxy_headers|header_encoding|response_build|access_log_capture|correlation_sweep' --noplot; done)
```

Record the median and spread of the five runs per id in the commit body under `Before:`. They orient t04–t12; each of those tasks still decides from its own interleaved before and after runs.

## Acceptance Criteria

- All six groups exist, run in test mode, and have recorded before numbers.
- No file outside `benches/server_throughput.rs` changes.

[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
[^static-bench]: repo:src/rs/vertebra-http/benches/static_serving.rs
[^buffered-entry]: repo:src/rs/vertebra-http/src/response.rs::handle_buffered_with_peer
[^baseline-tool]: repo:tools/benchmarks/baseline.py::find_criterion_estimates
