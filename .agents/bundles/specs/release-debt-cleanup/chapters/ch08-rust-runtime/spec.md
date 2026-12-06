---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch08-rust-runtime
parent_flow: release-debt-cleanup
title: "Rust Runtime Crates"
description: "Remove dead pub items, wrapper ladders, duplicated crypto helpers, and the double response encode, and split oversize files in vertebra-core, vertebra-http, vertebra-py, vertebra-bundler, and vertebra-storage."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-server-runtime
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
current_task: null
last_verified_checkpoint: 998b311b
last_reviewed_commit: 998b311b
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T09:40:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified:
  - by: agent:flow-executor
    at: "2026-12-06T09:40:00Z"
    commit: 998b311b
tags:
  - cleanup
  - rust
  - pyo3
  - shared-memory
  - http
  - storage
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup spec: requirements, classification contract, and approval register"
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates"
  - id: ffi-gil
    resource: .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: "PyO3 FFI and GIL discipline"
  - id: lock-free-shm
    resource: .agents/bundles/knowledge/patterns/rust/lock-free-shm-and-sharding.md
    title: "Lock-free shared memory and sharded concurrency"
  - id: makefile
    resource: Makefile
    title: "dev-ext, stubtest, and bench-micro targets"
---

# Rust Runtime Crates (`ch08-rust-runtime`)

<!-- truth: start -->
- Scope is `src/rs/vertebra-{core,http,py,bundler,storage}/` plus the Python call sites and stubs that PA-21 and PA-23 touch [^root-spec].
- Pub items with no caller outside their definition are deleted; items reached only from tests are made private or deleted with their tests [^scout-rust-runtime].
- Delegating wrapper ladders collapse to one function per behavior; callers pass the extra argument directly [^scout-rust-runtime].
- One `hmac_sha256`, one `sha256_hex`, one Unix-millisecond clock, one loopback-URL check, and one set of SigV4 primitives live in `vertebra-core` [^scout-rust-runtime].
- Both `fnv1a_64` copies stay: `vector.rs` maps a zero hash to `1`, and route hashing must match `_router.py` [^root-spec].
- `broker.rs`, `gcp_auth.rs`, vertebra-py `db.rs` and `asgi.rs`, and storage `store.rs` become module directories through pure moves [^scout-rust-runtime].
- SHM layout asserts, `SAFETY` comments, ring orderings, and wire-decode `try_into().unwrap()` after length checks stay untouched [^lock-free-shm].
- Every Rust edit to a PyO3 crate runs `make dev-ext EXT=<core|storage|bundler>` before Python tests, and the stubtest gate stays green [^ffi-gil] [^makefile].
- PA-21 (`t20`), PA-22 (`t21`), PA-23 (`t22`), PA-36 (`t23`), and `RateLimiter.{remaining,reset_after}` (`t25`) are implemented and verified, unblocking `ch02:t11` and `ch09-rust-drivers` [^root-spec].
- Parallel workers use `cargo test -p <crate>`; nobody runs `make rs-test` inside this chapter.
- Typed error enums replacing `Result<_, String>` are out of scope [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

The five runtime crates hold about 90K production lines. The scout found 27 pub items with no reference, about 90 reached only from tests, 66 delegating wrapper functions, and about 18 re-implemented crypto and time helpers [^scout-rust-runtime]. Five files exceed 3,400 lines. The response path encodes each raw response twice.

After this chapter, each crate exposes only items with a production caller. Each helper exists once, and the largest files split along the seams the scout listed. Behavior stays the same except for the three register rows.

### 1.1 Chapter Scope & Deliverables

- Dead and test-only pub removal across all five crates (`t01`, `t02`, `t03`, `t04`, `t05`, `t06`).
- Shared helpers in `vertebra-core` (`t07`, `t08`) and one shared body for the storage store twins (`t10`).
- Native-name cleanup (`t11`) and a decomposed `dispatch_request_inner` (`t09`).
- Audit-and-cut passes over files the scout did not reach (`t12`, `t13`).
- Pure-move splits (`t14` to `t19`).
- Approved public changes for PA-21, PA-22, PA-23, and PA-36 knowledge-named dead items (`t20` to `t23`).
- Native `RateLimiter` introspection (`remaining`, `reset_after`) for `ch02:t11` (`t25`).
- Knowledge and CHANGELOG sync (`t24`).

## 2. Requirements, Concrete Contracts & Architecture

### Chapter Requirements

- **R3 One implementation.** Shared crypto and time helpers live in `vertebra-core/src/util.rs`. SigV4 primitives live in one ungated `vertebra-core` module used by outbound header signing, storage presigning, and the GCP AWS subject token.
- **R4 Dead code removal.** Prove each deletion with `git grep -n -w -F <name> -- src tools docs .agents` returning only the definition, plus a check of `#[pyfunction]`/`#[pymethods]` exports, `lib.rs` `m.add_*` registrations, and `_*.pyi` stubs.
- **R6 File size.** Splits are pure moves in their own tasks, after the logic cuts for the same file.
- **R9 Docs in step.** Every moved path updates the `sources:` entries and links in `.agents/bundles/knowledge/**` that cite it.

### Shared Contracts

| Helper | Location | Signature |
| --- | --- | --- |
| HMAC | `vertebra-core/src/util.rs` | `pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32]` (infallible; HMAC accepts any key length) |
| SHA-256 hex | `vertebra-core/src/util.rs::sha256_hex` | existing signature |
| Clock | `vertebra-core/src/util.rs` | `pub fn unix_now_ms() -> u64` |
| Loopback check | `vertebra-core/src/util.rs` | `pub fn url_is_loopback(raw_url: &str) -> bool` |
| SigV4 primitives | `vertebra-core/src/sigv4.rs` (ungated) | signing-key derivation, RFC 3986 encode, canonical URI and query, string-to-sign; callers format dates |

Mutex poison handling under PA-22 uses the existing inline form `.lock().unwrap_or_else(PoisonError::into_inner)`. No new helper trait is added, so `ch09-rust-drivers` applies the same form without a cross-crate dependency.

### Keep List

- `const _: () = assert!(size_of/align_of ...)` layout asserts in `broker.rs` and all 561 `SAFETY` comments.
- `try_into().unwrap()` after explicit length checks in `transport/ring_pair.rs`, `transport/mod.rs`, and `ipc.rs`.
- `pyo3::intern!(..).clone()` refcount bumps in vertebra-py.
- `is_instance_of` and `hasattr` calls in vertebra-py `asgi.rs`: ASGI app objects are duck-typed user input.
- `ShmCache::validate_header_layout` magic, version, and capacity checks, except the header-v1 branch that PA-23 removes.
- The 264 `saturating_*` and `checked_*` operations on SHM offsets and wire lengths.
- `#[allow(dead_code)]` on Arc and Runtime keep-alive fields (`channel.rs`), `mut_from_ref` in vertebra-py `queue_ring.rs`, and the cfg-gated `unreachable_code`/`unused_mut` allows in `shm.rs` and `ring_pair.rs`.
- `VECTOR_FLAG_L2_NORMALIZED` (`vertebra-core/src/vector.rs:16`), `SseEvent::with_retry_ms`, and `SseEvent::with_comment` (`vertebra-http/src/sse.rs:66,72`, narrowed to `pub(crate)`).
- Body-limit, multipart, and gRPC frame checks inside `response.rs::dispatch_request_inner`.
- The SHM dispatch loop `ShmDispatcher::dispatch_shm_vec_from_shard_with_scratch` body.
- `#[allow(clippy::too_many_arguments)]` on `#[pymethods]` whose Python keyword signature fixes the parameter count.
- Both `fnv1a_64` functions (`vertebra-core/src/vector.rs`, `vertebra-py/src/agent.rs`) and route hashing in `routing.rs`.

### Non-Goals / Out-of-Scope

- Typed error enums replacing `Result<_, String>` and `map_err(|e| format!(..))` (scout finding 9): a root-spec non-goal.
- Merging `fnv1a_64` copies: the `vector.rs` copy maps `0` to `1`, so it is not a drop-in.
- Decomposing `vertebra-http/src/main.rs::run_server`, `vertebra-py/src/wsgi/runner.rs`, `asgi.rs` `send`, `vertebra-http/src/asgi_ws.rs`, and `ObjectStoreEngine::new`/`from_url_with_cache`. The scout found length only, with no redundant checks; R6 limits this chapter to file splits.
- `unwrap`/`expect` in production outside mutex locks: the sites follow length checks or build static `Response` parts.
- Driver crates (`ch09-rust-drivers`), including their side of PA-22.
- Ring orderings and FNV route hashing (FP-RT-01, FP-RT-02).

### Failure Modes / Invariants

- SHM layout, `ABI_VERSION`, and ring memory orderings stay identical; any task diff touching an `Ordering::` argument is rejected.
- SigV4 output stays byte-identical against the existing AWS test vectors in `outbound/sigv4.rs` and storage signing tests.
- A pure-move split changes only `mod`/`use` lines and file locations; `git diff --stat -M` shows renames plus small `mod.rs` edits.
- The `_vertebra`, `_storage`, and `_bundler` stubtest runs pass after every PyO3 crate edit.
- A shared helper never adds a heap allocation on a per-request path; `hmac_sha256` returns a fixed array.
- If a hot-path task regresses `make bench-micro` beyond the `make bench-check` threshold, revert its commit and mark it `blocked` with the numbers.

## 3. Documentation & OKF Knowledge Plan

`[3/3 targets documented]`

| Target | Task | Change |
| --- | --- | --- |
| `.agents/bundles/knowledge/**` files citing `broker.rs`, `gcp_auth.rs`, `db.rs`, `asgi.rs`, `store.rs`, `guards.rs`, or `outbound/sigv4.rs` | `t24` | Repoint `sources:` and links to the new module paths; drop deleted symbols. |
| `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md`, `domains/ipc/transport-and-rings.md`, `domains/http/server-and-dispatch.md` | `t23`, `t20`, `t24` | Remove deleted `recv_*`, `ResponseSlot`, and dispatcher names. |
| `CHANGELOG.md` | `t20`, `t21`, `t22` | One entry per approved row; written by the task that implements it. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 Boundary-only checks | `t12`, `t13` (audit scope) |
| R3 One implementation | `t07`, `t08`, `t10`, `t21`, `t25` |
| R4 Dead code removal | `t01`, `t02`, `t03`, `t04`, `t05`, `t06`, `t12`, `t13`, `t20`, `t22`, `t23` |
| R5 Readable files | `t03`, `t11`, `t12`, `t13` |
| R6 File size | `t09`, `t14`, `t15`, `t16`, `t17`, `t18`, `t19` |
| R9 Docs in step | `t20`, `t21`, `t22`, `t23`, `t24` |
| PA-21 | `t20` |
| PA-22 | `t21` |
| PA-23 | `t22` |
| PA-36 | `t23` |

## 5. Implementation Plan

- [x] [bc75c85e] ch08-rust-runtime:t01 — Delete dead vertebra-core pub items and the `guards` module (tasks/t01-delete-dead-core-pub-and-guards.md)
- [x] [2f7904ce] ch08-rust-runtime:t02 — Delete dead vertebra-http and vertebra-py pub items (tasks/t02-delete-dead-http-and-py-pub.md)
- [x] [57448eae] ch08-rust-runtime:t03 — Collapse broker wrapper ladders and stale comments (tasks/t03-collapse-broker-wrapper-ladders.md)
- [x] [a7a55469] ch08-rust-runtime:t04 — Collapse SHM dispatcher wrapper ladders (tasks/t04-collapse-shm-dispatcher-ladders.md)
- [x] [cfbb776c] ch08-rust-runtime:t05 — Collapse response, SSE, asset, and backpressure test-only API (tasks/t05-collapse-response-sse-asset-ladders.md)
- [x] [3226a2c4] ch08-rust-runtime:t06 — Collapse storage signing wrapper ladders (tasks/t06-collapse-storage-signing-ladders.md)
- [x] [4a7c7394] ch08-rust-runtime:t07 — Share HMAC, SHA-256, clock, and loopback helpers (tasks/t07-share-crypto-time-loopback-helpers.md)
- [x] [b401077d] ch08-rust-runtime:t08 — Share SigV4 primitives across three signers (tasks/t08-share-sigv4-primitives.md)
- [x] [f388b45b] ch08-rust-runtime:t09 — Decompose `dispatch_request_inner` with one route lookup (tasks/t09-decompose-dispatch-request-inner.md)
- [x] [aaa18ff6] ch08-rust-runtime:t10 — Share sync and async object store bodies (tasks/t10-share-storage-store-twin-bodies.md)
- [x] [69a937b0] ch08-rust-runtime:t11 — Rename internal `Native*` identifiers and drop task banners (tasks/t11-rename-native-identifiers.md)
- [x] [83edc67b] ch08-rust-runtime:t12 — Audit and cut core channel, SHM, transport, and queue ring (tasks/t12-audit-core-channel-shm-transport.md)
- [x] [ed78fc5c] ch08-rust-runtime:t13 — Audit and cut http assets, SSE, config, and bundler (tasks/t13-audit-http-and-bundler.md)
- [x] [6b9947e0] ch08-rust-runtime:t14 — Split `broker.rs` into a module directory (tasks/t14-split-broker-module.md)
- [x] [ac3d133d] ch08-rust-runtime:t15 — Split `gcp_auth.rs` into a module directory (tasks/t15-split-gcp-auth-module.md)
- [x] [5c0007fa] ch08-rust-runtime:t16 — Split vertebra-py `db.rs` into a module directory (tasks/t16-split-py-db-module.md)
- [x] [c03cd7c3] ch08-rust-runtime:t17 — Split vertebra-py `asgi.rs` into a module directory (tasks/t17-split-py-asgi-module.md)
- [x] [21d481c6] ch08-rust-runtime:t18 — Split storage `store.rs` into a module directory (tasks/t18-split-storage-store-module.md)
- [x] [e42ded59] ch08-rust-runtime:t19 — Split `storage_engine_tests.rs` by subject (tasks/t19-split-storage-engine-tests.md)
- [x] [87bb6702] ch08-rust-runtime:t20 — Stop returning encoded frames from `submit_raw_response` (PA-21) (tasks/t20-drop-raw-response-double-encode.md)
- [x] [253bdea8] ch08-rust-runtime:t21 — Recover poisoned mutexes in all runtime crates (PA-22) (tasks/t21-recover-poisoned-mutexes.md)
- [x] [31f7ebc5] ch08-rust-runtime:t22 — Remove header-v1 branch and rename batch loop callback (PA-23) (tasks/t22-remove-header-v1-and-rename-callback.md)
- [x] [f43d30d2] ch08-rust-runtime:t23 — Delete dead pub items named in knowledge chapters (PA-36) (tasks/t23-delete-knowledge-named-dead-pub.md)
- [x] [e7a6b570] ch08-rust-runtime:t24 — Sync knowledge chapter paths and symbols (tasks/t24-sync-knowledge-and-docs.md)
- [x] [fce9b48d] ch08-rust-runtime:t25 — Expose `remaining` and `reset_after` on native `RateLimiter` (tasks/t25-native-rate-limiter-introspection.md)

### Execution Order

This chapter depends on `ch01-server-runtime` so `ch01:t20` records the benchmark baseline before Rust edits and `ch01:t18` finishes before `ch08:t20` edits `server/_asgi/_runner.py`. Independent lanes run in parallel: core (`t01`, `t03`, `t12`, `t14`), http (`t02`, `t04`, `t05`, `t09`, `t13`), storage and crypto (`t06`, `t07`, `t08`, `t10`, `t15`, `t18`, `t19`), and vertebra-py (`t16`, `t17`). `t07` follows `t03` (both edit `realtime.rs`), and `t11` follows `t07` (both edit vertebra-py `gcp_auth.rs` and `gcp_identity.rs`). `t24` runs after `t01`–`t19`. Approved public-change tasks sit at the end of their same-file chains and run in one chain: `t24` -> `t20` (also after `t12` on `transport/mod.rs`) -> `t21` -> `t22` -> `t23`; `t25` follows `t21` (serializing `telemetry.rs` and `_vertebra.pyi`).

### Fast Chapter Gate

Run from the repository root. Each command finishes under 60 seconds on a warm `src/rs/target`.

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-storage -p vertebra-bundler --all-targets --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --lib --quiet -- util:: sigv4
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it dispatcher --quiet
uv run --no-sync python -m mypy.stubtest vertebra._vertebra vertebra._storage vertebra._bundler
```

Run `make dev-ext EXT=core`, `make dev-ext EXT=storage`, or `make dev-ext EXT=bundler` first when the batch edited that crate. The build step sits outside the 60-second budget.

## 6. Current State & Remaining Plan Snapshot

All 25 tasks in `ch08-rust-runtime` are `completed` and reviewed at `998b311b`. Workspace `cargo check`, Rust unit/integration suites, `_vertebra`/`_storage`/`_bundler` `mypy.stubtest`, `baseline check --baseline pre-cleanup`, and dual independent reviews pass.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup spec: requirements, classification contract, and approval register.
[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates.
[^ffi-gil]: `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md` — PyO3 FFI and GIL discipline.
[^lock-free-shm]: `.agents/bundles/knowledge/patterns/rust/lock-free-shm-and-sharding.md` — Lock-free shared memory and sharded concurrency.
[^makefile]: `Makefile` — dev-ext, stubtest, and bench-micro targets.
