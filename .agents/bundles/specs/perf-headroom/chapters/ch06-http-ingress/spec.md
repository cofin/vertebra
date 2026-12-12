---
type: Spec
parent_flow: perf-headroom
chapter_id: ch06-http-ingress
title: HTTP Ingress
description: Forward vectored writes through the idle-timeout wrapper, reuse zstd and gzip compressor state per thread, and cut per-request allocations and scans in header handling, response building, access-log capture, and the shared-memory reader, with byte-identical wire and log output.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch01-bench-baseline]
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Ranked non-breaking speed-ups with evidence levels"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
    title: "Connection wrapper and connection builders"
  - id: http-compression
    resource: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
    title: "Native compression offload"
  - id: http-tls
    resource: repo:src/rs/vertebra-http/src/tls.rs::strip_untrusted_proxy_headers
    title: "Proxy identity and forwarding header stripping"
  - id: http-response
    resource: repo:src/rs/vertebra-http/src/response.rs::build_response
    title: "Header encoding, response building, access-log capture, upgrade checks"
  - id: http-routing
    resource: repo:src/rs/vertebra-http/src/routing.rs::RouteMatch
    title: "Path parameter encoding for the worker transport"
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::encode_path_params
    title: "Compact path parameter encoder"
  - id: shm-reader
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
    title: "Shared-memory response reader"
  - id: correlation
    resource: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
    title: "Correlation slab and expiry scan"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "Criterion ingress benchmarks"
  - id: baseline-tool
    resource: repo:tools/benchmarks/baseline.py::find_criterion_estimates
    title: "Criterion estimate discovery for bench-baseline and bench-check"
  - id: bench-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment and Quiet-Host Rule"
  - id: server-binary
    resource: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
    title: "vtb honours VERTEBRA_SERVER_BINARY"
tags: [performance, http, ingress, compression, benchmarks]
---

# HTTP Ingress

<!-- truth: start -->
- `IdleTimeoutStream` forwards vectored writes when t03's decision rule keeps the change.
- If an HTTP/1.1 guard regresses, HTTP/1.1 is pinned to single-buffer writes with `writev(false)`.
- Vectored writes stay only if a primary id improves and no guard regresses, including h2c and TLS HTTP/2 cases.
- The compression offload reuses one zstd context per thread for bodies under 128 KiB and one deflate state per thread for gzip.
- Compressed output is byte-identical to `zstd::stream::encode_all` and to `flate2::write::GzEncoder` at the same level.
- Brotli keeps building a compressor per response, because `brotli` 7.0.0 has no reset.
- Proxy identity and forwarding headers are found in one pass over the header names; every listed name and every duplicate value is still removed.
- Compact header and path-parameter buffers are sized exactly before encoding.
- Response header values may share the worker's header buffer instead of copying; a benchmark decides.
- Access-log capture holds reference-counted request parts and formats at emit time; log lines stay byte-identical.
- The shared-memory reader reuses its per-wake vectors, clears leftover stream frames on shutdown, and, on Linux, reads its eventfd once per wake.
- The expiry sweep returns at once when a correlation shard holds no request.
- The duplicate `Upgrade` header lookup on HTTP/1.1 and HTTP/2 requests is removed.
- A change stays only if its median improves by more than the spread, the larger of both sides' maximum minus minimum.
- New Criterion groups in `server_throughput` record a before number for every change.
- Every build, test, and benchmark runs in ch01's isolated release environment, sourced from `.tmp/bench-env.sh`.
- Knowledge chapters describe mechanisms and name benchmark ids; numbers stay in commit bodies.
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter removes work the ingress does on every connection write, compressed response, and request, without changing a response byte or a log byte.[^headroom]
Each change is small and estimated, so each one is measured alone and reverted when the measurement shows no gain.

### 1.1 Verified Sources

Every lead below was checked at `plan_commit` against the code and the locked dependency sources.

| Lead | Source | Verdict |
| --- | --- | --- |
| `IdleTimeoutStream` hides vectored writes | `impl AsyncWrite for IdleTimeoutStream` defines only `poll_write`, `poll_flush`, `poll_shutdown`[^http-server] | Confirmed |
| Plain HTTP/1.1 copies bodies into the header buffer | `hyper` 1.13.1 `Buffered::new` picks `WriteStrategy::Flatten` when `is_write_vectored()` is false | Confirmed |
| HTTP/2 splits DATA frames of 1 KiB or more into two writes | `h2` 0.4.21 `CHAIN_THRESHOLD_WITHOUT_VECTORED_IO`; `tokio-util` 0.7.20 `poll_write_buf` | Confirmed |
| TLS HTTP/1.1 is unaffected | `configure_auto_builder(.., true)` sets `pipeline_flush(true)`, which forces Flatten after the `writev` setting | Confirmed |
| `hyper-util` and `TokioIo` forward vectored writes | `TokioIo`, `Rewind`, and `hyper` `Compat` forward both methods | Confirmed |
| HTTP/2 over TLS changes too | `tokio-rustls` 0.26.6 reports vectored support; `rustls` 0.23.48 `write_vectored` builds a `Vec<&[u8]>` per multi-buffer call | Confirmed; measured as a guard |
| A new compressor per compressed response | `compress_if_eligible` builds zstd, gzip, and brotli encoders per call[^http-compression] | Confirmed |
| zstd streams with no pledged size | `zstd` 0.14.5 `copy_encode` pledges the length for sources under 128 KiB | Wrong below 128 KiB |
| Five hashed removals per request | `strip_untrusted_proxy_headers` calls `remove_proxy_identity_headers` for any untrusted peer[^http-tls] | Confirmed |
| Inexact header buffer sizing | `encode_header_map_compact` guesses 32 bytes per header; `encode_path_params` starts at 32[^http-response][^core-transport] | Confirmed |
| Worker header buffer is a fresh `Bytes` | `Bytes::copy_from_slice` in `vertebra-py` response submit and in `drain_worker` | Confirmed; first slice promotes once |
| Seven `String`s per logged request | `capture_request_log_state` copies method, path, query, host, IP, referer, agent[^http-response] | Confirmed |
| Double eventfd read per wake | `run_worker_reader_async` loops `read` until `EAGAIN`[^shm-reader] | Confirmed on Linux; the loop is required for pipes |
| Full slab scan when idle | `take_expired_with_worker` walks every slot[^correlation] | Confirmed |
| Duplicate `Upgrade` lookup | `handle_with_peer_inner` and `needs_upgrade_interceptor` both call `contains_key(UPGRADE)` | Confirmed |
| `make bench --protocol http2` measures HTTP/2 bodies | `tools/benchmarks/targets.py` has no HTTP/2 `vtb` target for HTTP scenarios | Wrong; Criterion covers HTTP/2 |
| Accepted sockets inherit `TCP_NODELAY` | Kernel behaviour, not readable here; `run_with_listener` accepts caller-built listeners | Not confirmable; not planned |

### 1.2 Measurement Protocol

Every task uses this protocol and names its own benchmark ids.

**Environment.** Every block starts with `source .tmp/bench-env.sh` (ch01 Release Benchmark Environment) and then exports the embedded-interpreter variables once, because `vertebra-http`'s default `python` feature builds `vertebra-py` into every target.[^bench-env] No command builds into or tests against the worktree `.venv`, and nothing here runs `make dev`, `make build`, or `make install`.

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

Every measurement round also follows ch01's Quiet-Host Rule. Before any `cd`, set an absolute `$T` at the worktree root; every step below uses it unchanged, including from `src/rs`:

```bash
T="$PWD/.tmp/bench/ch06-<task>"
mkdir -p "$T/before" "$T/after"
```

**Criterion, interleaved.**

1. On the commit before the change, run `(cd src/rs && cargo bench -p vertebra-http --features tls --bench server_throughput --no-run)`. Copy the `server_throughput` executable it prints to `$T/before/`.[^benches] The `tls` feature compiles the two TLS ids in `ingress_bodies`.
2. Apply the change, build the same way, and copy the new executable to `$T/after/`.
3. From `src/rs`, run `"$T/before/server_throughput" --bench '<group>/' --noplot` and the `after` executable alternately, five times each.
4. Read the middle value of each `time: [low mid high]` line. Record the five `before` and five `after` values per benchmark id.

**End-to-end, bracketed.**

1. On the commit before the change, rebuild the server binary with `(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)` and copy `src/rs/target/release/vertebra-server` to `$T/before/`.
2. Apply the change, rebuild the same way, copy the binary to `$T/after/`, and run `sha256sum -c .tmp/bench/shared-venv-pth.sha256`.
3. Run the task's `make bench-run` line with `SIDE="$T/before"` five times, with `SIDE="$T/after"` five times, and with `before` five times again. `vtb run` takes the binary from `VERTEBRA_SERVER_BINARY`.[^server-binary] Pass `BENCH_ARGS="-o $T/<side>-<round>.jsonl"` so every run keeps its rows.
4. Discard the set when the two `before` medians differ by more than the measured gain.

**Keep rule.** Spread is the larger of the two sides' maximum minus minimum across the repetitions. A change stays only if the median of its primary benchmark improves by more than the spread and no guard benchmark's median worsens by more than its spread. Otherwise the task reverts the change, keeps the benchmark, and records the measured result in its commit body. A reverted change completes its requirement.

New Criterion ids are found by `find_criterion_estimates`, so `make bench-baseline` and `make bench-check` pick them up once a baseline records them.[^baseline-tool] Tasks record numbers in the commit body only; t13 describes mechanisms and names benchmark ids without numbers.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

| ID | Requirement | Size |
| --- | --- | --- |
| R6.1 | `IdleTimeoutStream` forwards vectored writes and still records write activity. | E |
| R6.2 | Small HTTP/1.1 responses do not regress; if they do, HTTP/1.1 keeps single-buffer writes and HTTP/2 keeps the gain. | |
| R6.3 | The compression offload reuses zstd and gzip compressor state per thread; output is byte-identical to today's. | E |
| R6.4 | Proxy identity headers are stripped in one pass that still removes all five names and every duplicate. | E |
| R6.5 | Compact header and path-parameter encoding allocate once at the exact size. | E |
| R6.6 | Response header values share the worker's header buffer when that measures faster. | E |
| R6.7 | Access-log capture holds reference-counted request parts; emitted lines are byte-identical. | E |
| R6.8 | Per-batch vectors that have one owner are reused, the shared-memory reader reads its eventfd once per wake on Linux, the idle sweeper returns early on an empty shard, and the duplicate `Upgrade` lookup is removed. | E |
| R6.9 | Criterion cases cover HTTP/2 and large bodies, compression offload, proxy header stripping, header encoding, and response building. | |

### Contracts

**Write path.** `IdleTimeoutStream::poll_write_vectored` forwards to the inner stream and sets `activity` when it writes one or more bytes. `is_write_vectored` returns the inner stream's answer. The HTTP/1.1 fallback is `http1::Builder::writev(false)` in `serve_plain` and `Http1Builder::writev(false)` in `configure_auto_builder`; neither touches HTTP/2.[^http-server]

**Compression.** For a zstd body under 128 KiB, the per-thread context replays `zstd::stream::copy_encode` call for call: session reset, pledged length, one `write_all`, `finish`. Bodies of 128 KiB or more keep calling `encode_all`. Gzip output is the ten-byte header `flate2` writes, the raw deflate stream from a reset `DeflateEncoder`, and the CRC-32 and length trailer from `flate2::Crc`.[^http-compression]

**Proxy headers.** One scan of `HeaderMap::keys` marks which listed names are present, using the name length as a prefilter. `HeaderMap::remove` then runs once per present name and drops every value. Trusted peers stay untouched, exactly as today.[^http-tls]

**Encoding.** `encode_header_map_compact` and `encode_path_params` sum `3 + clamped name length + clamped value length` first, so `Bytes::from(Vec)` takes its no-copy branch. `encode_path_params` gains a `Clone` bound on its argument; `RouteMatch::encoded_params` passes a copyable wrapper over `matchit::Params`.[^core-transport][^http-routing]

**Logging.** The captured request holds `Method`, the request `Uri`, and the `Host`, `Referer`, and `User-Agent` values as `Option<HeaderValue>`. Emit time applies today's fallbacks: `-` for a missing or non-visible-ASCII referer or agent, the URI authority and then the empty string for host.[^http-response]

**Features.** `gcp` is not a `vertebra-http` feature. Package-scoped Clippy and test commands use `--features tls,http3,compression`, which is the crate's share of the Makefile's feature list. Criterion measurement builds use `--features tls`, and the end-to-end server binary builds with `python,tls,compression,http3`.

### Architecture

No module gains a responsibility, and no public name, config key, or wire format changes. The changed symbols are listed here so ch09 can avoid them.

| File | Symbols this chapter changes |
| --- | --- |
| `vertebra-http/src/server.rs` | `IdleTimeoutStream` `AsyncWrite` impl; `serve_plain` and `configure_auto_builder` only if R6.2 pins HTTP/1.1; the `tests` module |
| `vertebra-http/src/compression.rs` | `CompressionOffloadConfig::compress_if_eligible`; new private per-thread encoder helpers; the `tests` module |
| `vertebra-http/src/tls.rs` | `remove_proxy_identity_headers`, `remove_proxy_forwarding_headers`, `strip_untrusted_proxy_headers`, `PROXY_IDENTITY_HEADERS`, `PROXY_FORWARDING_HEADERS`; new private `remove_listed_headers`; the `tests` module |
| `vertebra-http/src/response.rs` | `encode_header_map_compact`, `build_response_with_offloads`, `CapturedRequestLog`, `capture_request_log_state`, `emit_access_log`, `needs_upgrade_interceptor`, `dispatch_request_inner`; the `tests` module |
| `vertebra-http/src/routing.rs` | `RouteMatch::encoded_params`; new private `Copy` wrapper over `&matchit::Params`; the `tests` module |
| `vertebra-core/src/transport/mod.rs` | `encode_path_params` (new `Clone` bound); the `tests` module |
| `vertebra-http/src/dispatcher/shm_reader.rs` | `deliver_publications` (takes `&mut Vec<Bytes>`), `drain_worker`, `run_worker_reader_async`, `run_worker_reader_polling`; new private `DrainScratch`; new `tests` module |
| `vertebra-http/src/dispatcher/mod.rs`, `shm.rs` | `Dispatcher::complete_many`, `ShmDispatcher::complete_many`, new `complete_many_drain` on both; `shm.rs` tests |
| `vertebra-http/src/dispatcher/correlation.rs` | `InFlightRequests::take_expired_with_worker`, `InFlightRequests::take_for_worker`; the `tests` module |
| `vertebra-http/tests/it/dispatcher.rs` | New test `shm_reader_delivers_every_response_across_many_sleep_wake_cycles` (t11); ch09 t04, t11, and t12 also edit this file |
| `vertebra-http/benches/server_throughput.rs` | New groups `compression_offload`, `proxy_headers`, `header_encoding`, `response_build`, `access_log_capture`, `correlation_sweep`, `ingress_bodies`; module doc lines for them |

### Non-Goals / Out-of-Scope

| Item | Reason |
| --- | --- |
| Brotli compressor reuse | `brotli` 7.0.0 `CompressorWriter` has no reset. |
| zstd reuse for bodies of 128 KiB or more | `encode_all` streams those without a pledged size; a pledged size changes the frame bytes (root Non-Goal). |
| Removing the per-accept `set_nodelay` | Inheritance from the listener cannot be confirmed from source for every platform, and `run_with_listener` takes listeners this crate did not build. |
| Reusing `ready` in `complete_many` and `allocated_ids` in `dispatch_bridge_vec` | Neither has a per-caller owner; reuse needs shared or thread-local storage on the dispatcher. |
| Release profile, cache-line padding, dead code | Owned by ch11, ch12, and ch09. |
| `Router::lookup` text in `ingress-and-routing.md` step 11 | ch09 removes `lookup_method` and corrects that step. |
| HTTP/3, WebTransport, SSE, and WebSocket internals | Not audited (root Non-Goal). |

### Failure Modes / Invariants

- A vectored write of zero bytes does not count as activity; one of one or more bytes does.
- A reused zstd context starts each body with a session reset, so no state from the previous body reaches the next frame.
- A gzip level change on one thread rebuilds the cached deflate state; it never compresses at a stale level.
- A per-thread encoder that is already borrowed falls back to today's per-call encoder instead of panicking.
- The proxy scan compares full lowercase names; a same-length name that differs is kept with all its values.
- A shared header value keeps the worker's header buffer alive until the response is dropped; no value outlives its response.
- On Linux the reader clears readiness only after an 8-byte eventfd read; on other Unix systems it drains the pipe as today.
- On the shutdown early return the reader clears leftover stream frames from its reused vector, so the final drain loop does not stop early on stale frames.
- The two TLS ids in `ingress_bodies` compile only with the `tls` feature; `make rs-bench` runs the plaintext ids only.
- The expiry sweep early return depends only on `in_flight() == 0`, which the free list defines exactly.

## 3. Documentation & OKF Knowledge Plan

`[0/3 files documented]`

| File | Change | Task |
| --- | --- | --- |
| `knowledge/architecture/http/ingress-and-routing.md` | Vectored writes and the HTTP/1.1 write strategy; mechanisms of kept R6.4–R6.8 changes with their benchmark ids; TLS provider named correctly | t13 |
| `knowledge/architecture/http/protocol-and-offload-modules.md` | Per-thread zstd and gzip reuse; brotli per response; the `compression_offload` group | t13 |
| `knowledge/testing/benchmarks-and-free-threaded.md` | The `server_throughput` entry names the new groups; rebased on ch01 and ch02 text | t13 |

No knowledge file gains a results table, a measurements section, or a throughput figure.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R6.1 | ch06:t03 |
| R6.2 | ch06:t02, ch06:t03 |
| R6.3 | ch06:t01, ch06:t04 |
| R6.4 | ch06:t01, ch06:t05 |
| R6.5 | ch06:t01, ch06:t06 |
| R6.6 | ch06:t01, ch06:t07 |
| R6.7 | ch06:t01, ch06:t08 |
| R6.8 | ch06:t09, ch06:t10, ch06:t11, ch06:t12 |
| R6.9 | ch06:t01, ch06:t02 |
| Knowledge | ch06:t13 |

## 5. Implementation Plan

- [ ] **ch06:t01** — Criterion micro groups for offload, headers, responses, logging, and sweeps. ([t01-ingress-micro-benches.md](tasks/t01-ingress-micro-benches.md))
- [ ] **ch06:t02** — Criterion socket cases for HTTP/2, TLS HTTP/2, and large bodies. ([t02-ingress-body-benches.md](tasks/t02-ingress-body-benches.md))
- [ ] **ch06:t03** — Vectored writes through the idle-timeout wrapper. ([t03-vectored-writes.md](tasks/t03-vectored-writes.md))
- [ ] **ch06:t04** — Per-thread zstd and gzip compressor reuse. ([t04-compressor-reuse.md](tasks/t04-compressor-reuse.md))
- [ ] **ch06:t05** — Single-pass proxy header stripping. ([t05-proxy-header-single-pass.md](tasks/t05-proxy-header-single-pass.md))
- [ ] **ch06:t06** — Exact-size header and path-parameter encoding. ([t06-exact-size-encoding.md](tasks/t06-exact-size-encoding.md))
- [ ] **ch06:t07** — Shared response header values. ([t07-shared-header-values.md](tasks/t07-shared-header-values.md))
- [ ] **ch06:t08** — Reference-counted access-log capture. ([t08-access-log-capture.md](tasks/t08-access-log-capture.md))
- [ ] **ch06:t09** — One `Upgrade` lookup per request. ([t09-upgrade-lookup.md](tasks/t09-upgrade-lookup.md))
- [ ] **ch06:t10** — Reused shared-memory reader vectors. ([t10-reader-scratch-vectors.md](tasks/t10-reader-scratch-vectors.md))
- [ ] **ch06:t11** — One eventfd read per reader wake on Linux. ([t11-single-eventfd-read.md](tasks/t11-single-eventfd-read.md))
- [ ] **ch06:t12** — Early return from the expiry sweep. ([t12-sweep-early-return.md](tasks/t12-sweep-early-return.md))
- [ ] **ch06:t13** — Knowledge chapters describe the ingress changes. ([t13-knowledge-results.md](tasks/t13-knowledge-results.md))

t01 and t02 run first. t03, t04, t05, t06, t10, and t12 touch disjoint files and can run in any order after them. t07, t08, and t09 follow t06 in that order because they share `response.rs`; t11 follows t10. t13 runs last.

Chapter check:

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- server::tests compression::tests tls::tests response::tests routing::tests dispatcher::)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --bench server_throughput)
```

- The last line runs `server_throughput` in Criterion test mode under the dev profile, so it shares its build with the `--lib` tests. `cargo bench -- --test` would build the release profile, a separate artifact set.
- The second Clippy line covers t06, which changes the `encode_path_params` bound that `vertebra-py` calls.
- Cost: the check compiles three artifact sets in `src/rs/target`, namely Clippy metadata for `vertebra-http` with `tls,http3,compression`, Clippy metadata for `vertebra-core` and `vertebra-py` with their default features, and the dev-profile test build. A cold run (empty target directory, or the first run after a dependency or feature change) compiles all three dependency graphs and takes minutes; it is outside the budget. A warm run after an edit to one crate in this chapter recompiles that crate and its dependents in each set, which is the case the 60-second budget covers. Neither figure has been timed on this host.
- Benchmark runs and full suites are not part of this check. Each task names its own benchmark and its own wider tests.

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- Depends on ch01, which creates the release benchmark environment, points the router benchmark at `resolve_method`, and adds `static_serving` to `make rs-bench`.
- Stack position: after ch05 and before ch07, in the order ch01, ch02, ch03, ch05, ch06, ch07, ch08, ch09, ch11, ch12, ch04, ch10.
- t03, t04, t05, t06, t07, t08, t09, t10, t11, and t12 each end kept or reverted by the keep rule; both outcomes complete the task.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^http-server]: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
[^http-compression]: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
[^http-tls]: repo:src/rs/vertebra-http/src/tls.rs::strip_untrusted_proxy_headers
[^http-response]: repo:src/rs/vertebra-http/src/response.rs::build_response
[^http-routing]: repo:src/rs/vertebra-http/src/routing.rs::RouteMatch
[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs::encode_path_params
[^shm-reader]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
[^correlation]: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
[^baseline-tool]: repo:tools/benchmarks/baseline.py::find_criterion_estimates
[^bench-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
[^server-binary]: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
