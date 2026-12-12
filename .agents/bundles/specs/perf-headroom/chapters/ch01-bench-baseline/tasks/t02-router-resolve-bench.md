---
type: Task
id: "perf-headroom:ch01:t02"
chapter_id: ch01-bench-baseline
title: Router benchmark measures resolve_method
description: The router Criterion group times Router::resolve_method on a hit and a miss, and the server_throughput header describes each group accurately.
status: stable
state: pending
priority: P1
verification_strategy: static_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch01:t01"]
read_set:
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
  - src/rs/vertebra-http/benches/server_throughput.rs
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
files:
  - src/rs/vertebra-http/benches/server_throughput.rs
tests:
  - src/rs/vertebra-http/benches/server_throughput.rs
estimated_loc: 40
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: router
    resource: repo:src/rs/vertebra-http/src/routing.rs::Router
    title: "resolve_method and RouteResolution"
  - id: resolve-route
    resource: repo:src/rs/vertebra-http/src/response.rs::resolve_route
    title: "Production call site"
  - id: throughput-bench
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "Router and dispatch Criterion groups"
  - id: bridge-dispatch
    resource: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs
    title: "In-process batch submit used by bridge_dispatch"
tags: [benchmarks, criterion, routing]
---

# ch01:t02 — Router Benchmark Measures resolve_method

## Objective & Scope Boundary

Make the `router` Criterion group time `Router::resolve_method`, the lookup the ingress calls through `resolve_route` (R1.1).[^router][^resolve-route] Today `bench_router_lookup` calls `Router::lookup`, which no production path calls.[^throughput-bench]

In scope: the `router` group and the module doc comment in `server_throughput.rs`. Out of scope: `Router::lookup`, `lookup_method`, and `RouterError` stay (ch09 removes them); the dispatch groups keep their code.

## Bounded Read Manifest

- `src/rs/vertebra-http/benches/server_throughput.rs` — module doc comment, `bench_router_lookup`, and the `criterion_group!` list.
- `src/rs/vertebra-http/src/routing.rs` — `Router::from_table`, `Router::resolve_method`, the private `resolve` it shares with `lookup` and `lookup_method`, and `RouteResolution`.
- `src/rs/vertebra-http/src/response.rs` — `resolve_route`.
- `src/rs/vertebra-http/src/dispatcher/bridge.rs` — the `bridge.submit_inprocess_batch(inproc_reqs)` call.[^bridge-dispatch]

## Contracts & Edge Cases

- Rename `bench_router_lookup` to `bench_router_resolve` and update the `criterion_group!` entry.
- Build the same table: 100 `GET` routes `/api/v1/resource/{i}` through `RouteTable::insert` and `Router::from_table`, the only `Router` constructor. Drop the `Arc` wrapper; the closure borrows the router. The table has no mount, so both cases measure the parent-route path: a hit without a catch-all returns before any trailing-slash fold or mount work, and the miss finds no trailing slash to fold, then runs `allowed_methods`.
- Keep group name `router` and `Throughput::Elements(1)`.
- Add the two cases from the chapter spec's Router Benchmark Contract, `resolve_method_static_100_routes` and `resolve_method_miss_100_routes`.
- Pass `http::Method::GET` and the path through `std::hint::black_box`. Return the `RouteResolution` from the `b.iter` closure so Criterion consumes it.
- Before each `bench_function`, call `resolve_method` once and `assert!` the expected variant with `matches!`: `RouteResolution::Matched(_)` for the hit, `RouteResolution::NotFound` for the miss.
- Rewrite the module doc comment bullets:
  - `router`: `Router::resolve_method`, the lookup the ingress calls, on a hit and a miss across 100 routes.
  - `direct_dispatch`: direct Rust channel path with no bridge and no Python worker.
  - `bridge_dispatch`: in-process batch bridge path (`BatchBridge::submit_inprocess_batch`) with a mock Rust consumer and no Python worker.
- The old case id `router/lookup_static_100_routes` disappears. `tools/benchmarks/baselines/pre-refactor.json` still names it; leave that file unchanged.

## Test Matrix

No unit test file covers a benchmark. Criterion `--test` mode runs each case once and exercises both assertions.

| Check | Expected result |
| --- | --- |
| `cargo bench -p vertebra-http --bench server_throughput -- --test` | Prints `Success` for both `router/resolve_method_*` ids and for each dispatch group |
| `rg -n 'router\.lookup\(' src/rs/vertebra-http/benches` | No match |
| `rg -n 'resolve_method' src/rs/vertebra-http/benches/server_throughput.rs` | Matches in both cases |
| Existing `routing.rs` unit test `resolve_method_distinguishes_miss_and_wrong_method` | Passes unchanged |

## Verification

Run inside the release environment (ch01:t01). The subshell sets the embedded-interpreter variables as the chapter spec's section Cargo commands that link Python gives them, because `vertebra-http` links the interpreter through its default `python` feature.

```bash
source .tmp/bench-env.sh
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo fmt --all -- --check \
    && cargo clippy -p vertebra-http --all-targets -- -D warnings \
    && cargo bench -p vertebra-http --bench server_throughput -- --test \
    && cargo test -p vertebra-http --lib routing -q
)
```

## Acceptance Criteria

- Both `router` cases call `resolve_method` and assert their expected resolution before timing.
- The module doc comment names `resolve_method` and `submit_inprocess_batch`, and no longer says "arena + slab".
- Every command under Verification exits `0`.

[^router]: repo:src/rs/vertebra-http/src/routing.rs::Router
[^resolve-route]: repo:src/rs/vertebra-http/src/response.rs::resolve_route
[^throughput-bench]: repo:src/rs/vertebra-http/benches/server_throughput.rs
[^bridge-dispatch]: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs
