---
type: Research
title: "Cleanup Scout: Rust Runtime Crates"
description: "Read-only scout audit of Rust Runtime Crates for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Rust Runtime Crates

Audit stopped early at coordinator request. Everything below is from evidence already gathered; unreached areas are marked "not audited".

## 1. Scope stats

Root: `src/rs`. Production = `src/` up to the first `#[cfg(test)] mod`; test = `tests/`, `benches/`, `tests.rs`, in-file test modules.

| crate | files | prod LOC | test LOC | unwrap prod/test | expect prod/test | clone prod/test | `#[allow]` prod |
|---|---|---|---|---|---|---|---|
| vertebra-core | 67 | 32,035 | 16,168 | 46 / 853 | 60 / 515 | 86 / 59 | 12 |
| vertebra-http | 70 | 22,052 | 18,619 | 54 / 1,366 | 41 / 366 | 136 / 143 | 5 |
| vertebra-py | 36 | 25,436 | 3,291 | 7 / 240 | 13 / 138 | 216 / 21 | 28 |
| vertebra-bundler | 11 | 1,858 | 594 | 0 / 73 | 0 / 8 | 20 / 1 | 2 |
| vertebra-storage | 9 | 9,190 | 7,150 | 0 / 44 | 4 / 566 | 137 / 88 | 25 |

- 3,561 production functions; 125 are over 80 lines.
- 2,701 `pub` items: 27 have no reference anywhere, about 90 are referenced only from tests.
- `//` comments in production: 561 SAFETY, 388 other.
- `#[allow]` by kind (all code): `too_many_arguments` 46, `await_holding_lock` 19, `unsafe_op_in_unsafe_fn` 8, `mut_from_ref` 4, `dead_code` 3.
- TODO/FIXME/HACK: 0.

## 2. Findings

| # | category | pattern | count | representative path:line | class | est. LOC removed |
|---|---|---|---|---|---|---|
| 1 | dead | `pub` items whose only repo-wide `git grep -w -F` hit is the definition (some also named in `.agents/bundles/knowledge/**`) | 27 | `vertebra-core/src/channel.rs:858,923,936,954,2072` (`recv_*` variants); `vertebra-core/src/broker.rs:710,889,2655`; `vertebra-http/src/server.rs:389,395,512`; `vertebra-http/src/dispatcher/shm.rs:489`; `vertebra-py/src/errors.rs:479,521` | equivalent | ~350 |
| 2 | dead | `vertebra-core/src/guards.rs` (`RateLimiter`, `validate_jwt`) is used only by `vertebra-core/benches/guards.rs`; the shipped limiter is a separate implementation | 1 module, 243 LOC | `vertebra-core/src/guards.rs:15,48`; `vertebra-py/src/telemetry.rs:356` | equivalent | ~300 with bench |
| 3 | dead / test-only | `pub` items referenced only from tests | ~90 | `vertebra-core/src/ipc.rs:179,188,205`; `vertebra-http/src/assets.rs:919-939`; `vertebra-http/src/backpressure.rs:437-467`; `vertebra-storage/src/signing.rs:798,1405,1452`; `vertebra-http/src/sse.rs:66,72,348` | equivalent (tests need rework) | ~400 |
| 4 | indirection | delegating wrapper ladders (`x` → `x_with_y` → `x_with_y_and_z`) | 66 | `vertebra-http/src/dispatcher/shm.rs:489,494,542`; `vertebra-http/src/dispatcher/mod.rs:58,88,178,184`; `vertebra-core/src/broker.rs:482,705,3076,3219,3384`; `vertebra-storage/src/signing.rs:213,256,1405,1452`; `vertebra-http/src/response.rs:71,79,145` | equivalent | ~300 |
| 5 | duplication | crypto/hash/time helpers re-implemented: `hmac_sha256` x3, `sha256_hex` x2, `fnv1a_64` x2, `current_unix_ms`/`unix_now_ms`, percent-decode x4, loopback-URL check x4, AWS SigV4 x3 | ~18 fns | `vertebra-core/src/gcp_auth.rs:1260,1266,1273,1286`; `vertebra-core/src/outbound/sigv4.rs:36,43,53`; `vertebra-storage/src/signing.rs:89,107,166`; `vertebra-core/src/util.rs:19`; `vertebra-py/src/agent.rs:31` vs `vertebra-core/src/vector.rs:1114` | equivalent except error text; `vector.rs` `fnv1a_64` maps 0 to 1, so it is not a drop-in | ~200 |
| 6 | hot path | `submit_raw_response` encodes every frame twice: a `ResponseSlot` frame returned to Python, plus compact headers sent over SHM. The only non-test consumer of the return value I found is `_last_trailer_frames` | 1 fn, 189 lines | `vertebra-py/src/transport.rs:1211-1224,1297-1315`; `src/py/vertebra/server/_asgi/_runner.py:666` | behavior_change (return value; tests in `test_ffi.py`, `test_zero_copy_buffer.py` assert on it) | ~150, plus `ResponseSlot` in `ipc.rs:94-256` |
| 7 | hot path | `dispatch_request_inner`: route resolved twice for GET/HEAD when a `/` static mount exists; `/mcp` prefix tested twice; `backpressure()` fetched 4 times; `method` rebound twice | 1 fn, 628 lines | `vertebra-http/src/response.rs:525-531,594,700,757,592,800` | equivalent | ~0 (restructure) |
| 8 | consistency | three mutex-poison styles: `.lock().unwrap()` (~55 prod), `.expect(..)` (34), `unwrap_or_else(PoisonError::into_inner)` (139 incl. tests) | ~230 | `vertebra-http/src/dispatcher/shm.rs:282,613`; `vertebra-core/src/bridge.rs:429,783`; `vertebra-py/src/webtransport.rs` (18); `vertebra-storage/src/store.rs` (16) | behavior_change (panic vs continue on poison) | ~0 |
| 9 | errors | stringly-typed errors: `Result<_, String>` signatures 126, `map_err(\|e\| format!..)` 78 | 204 | `vertebra-core/src/gcp_auth.rs` (37 + 38); `vertebra-core/src/vector.rs` (31); `vertebra-py/src/db.rs` (22); `vertebra-core/src/gcp_identity.rs` (8 + 15) | behavior_change if messages shift | ~0 |
| 10 | naming / stale | `Native*` identifiers (41) against the clean-break rule; "Task 2.1" banners; header-v1 detection branch | 41 + 2 + 1 | `vertebra-py/src/asgi.rs:2274,3231,2267`; `vertebra-py/src/gcp_auth.rs:11`; `vertebra-core/src/broker.rs:2442,3147`; `vertebra-py/src/broker.rs:1204` | equivalent, except `_NativeBatchLoopCallback` pyclass name and the `UnsupportedAbi(1)` branch | ~20 |
| 11 | allow | `too_many_arguments` 46 (19 in `vertebra-storage/src/lib.rs`); crate-wide `#![allow(clippy::useless_conversion)]` | 47 | `vertebra-storage/src/lib.rs:756`; `vertebra-bundler/src/lib.rs:6` | equivalent | ~0 |
| 12 | duplication | `PySyncObjectStore` / `PyAsyncObjectStore` twins, about 430 lines each, `let engine = self.engine.clone();` about 45 times | 2 impls | `vertebra-storage/src/lib.rs:673-1098,1111-1545` | equivalent | ~150 with a shared private helper |
| 13 | comments | `//` comments restating code | ~40 of 388 | `vertebra-core/src/broker.rs:2098,2739,2894,2902` | equivalent | ~40 |

`unwrap`/`expect` in production is not a real problem: the sites are mutex locks, `try_into().unwrap()` after a length check, and `Response::builder()` with static parts.

## 3. File organization

- `vertebra-core/src/broker.rs` (6,190) → `broker/{mod.rs (consts, BrokerError, helpers), lease.rs (ShmLeaseTable, :414-2440), statement_cache.rs (:2441-2947), cache.rs (ShmCache, :2948-4765)}`.
- `vertebra-core/src/gcp_auth.rs` (4,180) → `gcp_auth/{source.rs (types and parsers, :33-1240), aws_sigv4.rs (:1243-1397, or reuse outbound/sigv4), cache.rs (GcpTokenCache, :1588-3045), http.rs (:3046-3205), capsule.rs (:3209-3821)}`.
- `vertebra-py/src/db.rs` (4,050) → `db/{dialers.rs (:77-470), arrow_ipc.rs (:473-1340), arrow_py.rs (:1376-1770), cursor.rs (:1799-2520), codecs.rs (:2523-2850)}`.
- `vertebra-py/src/asgi.rs` (3,430) → `asgi/{scope.rs (:38-900), awaitables.rs (:927-1003), protocol.rs (:1040-2265), finalize.rs (:2266-2600), stepped.rs (:2605-2828), batch.rs (:2830-end)}`.
- `vertebra-storage/src/store.rs` (4,413) → `store/{error.rs, digest.rs (:313-560), multipart.rs (:664-1160), config.rs (:1287-1426), engine.rs, gcs_compose.rs}`. `ObjectStoreEngine::new` is 354 lines and `from_url_with_cache` is 287.
- `vertebra-http/src/response.rs:278`: split the 628-line `dispatch_request_inner` into `try_*` interceptors (health, pprof, zpages, discovery, sse, upgrade, cors, openapi, static), then route and dispatch.
- Other oversize functions: `vertebra-http/src/main.rs:780` `run_server` (386), `vertebra-py/src/wsgi/runner.rs:545` (376), `vertebra-py/src/asgi.rs:1858` `send` (348), `vertebra-http/src/asgi_ws.rs:393` (310).
- Not audited: `channel.rs`, `transport/mod.rs`, `shm.rs`, `assets.rs`, `sse.rs`, `config.rs`, `queue_ring.rs`, the bundler internals, and `vertebra-storage/tests/storage_engine_tests.rs` (5,970 lines, a likely catch-all).

## 4. Keep list

- `const _: () = assert!(size_of/align_of ...)` layout asserts in `broker.rs`, and the 561 SAFETY comments (FP-RT-02).
- `try_into().unwrap()` after explicit length checks (`ring_pair.rs:79-184`, `transport/mod.rs:1176-1833`, `ipc.rs:209-240`): wire decode.
- `pyo3::intern!(..).clone()` (about 80 of vertebra-py's 216 clones): refcount bumps.
- `is_instance_of`/`hasattr` in `asgi.rs` (27): duck-typed ASGI app objects.
- `validate_header_layout` magic, version and capacity checks (`broker.rs:3138`): cross-process SHM attach.
- 264 `saturating_`/`checked_` operations: SHM offsets and wire lengths.
- `#[allow(dead_code)]` on Arc/Runtime keep-alive fields (`channel.rs:147,1410`, `bundler/ssr.rs:122`), `mut_from_ref` in `queue_ring.rs`, and the cfg-gated `unreachable_code`/`unused_mut` in `shm.rs` and `ring_pair.rs`.
- Body-limit, multipart and gRPC frame checks in `response.rs:700-760`: edge validation.
- The SHM dispatch loop (`dispatcher/shm.rs:552-860`) read clean; no redundant checks found.

## 5. Proposed tasks

1. **Delete dead pub API (findings 1, 2).** Files: `vertebra-core/src/{channel,broker,broker_attach,ipc,logger,telemetry,vector,guards}.rs`, `benches/guards.rs`, `Cargo.toml` bench entry, `vertebra-http/src/{server,sse,webtransport,routing,compression}.rs`, `dispatcher/shm.rs`, `vertebra-py/src/{errors,file_io}.rs`. About 650 LOC. Check: `cargo check --manifest-path src/rs/Cargo.toml --workspace --all-targets`.
2. **Collapse wrapper ladders and test-only pub (findings 3, 4).** About 700 LOC across the dispatcher, `broker.rs`, `signing.rs`, `response.rs`. Tests: `vertebra-http/src/dispatcher/tests.rs`, `vertebra-http/tests/it/*`. Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http dispatcher`.
3. **Shared crypto/time helpers (finding 5).** Move into `vertebra-core/src/util.rs`, with one SigV4 in `outbound/sigv4.rs`. About 300 LOC. Tests: `outbound/sigv4.rs` module tests, `vertebra-core/tests/it/gcp_auth.rs`, `vertebra-storage/tests/storage_engine_tests.rs`. Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core sigv4`.
4. **Split `broker.rs`.** Pure move. Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker`.
5. **Split `gcp_auth.rs`.** Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core gcp_auth`.
6. **Split `vertebra-py` `db.rs` and `asgi.rs`, rename `Native*`.** Check: `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py`, then `uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py -q --tb=short`.
7. **Decompose `dispatch_request_inner`, single route resolution.** Tests: `vertebra-http/tests/it/server.rs`. Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it server`.
8. **Drop double encode in `submit_raw_response`.** Files: `vertebra-py/src/transport.rs`, `vertebra-core/src/ipc.rs`, `_runner.py`, `_vertebra.pyi`. Check: `uv run --no-sync pytest src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/ffi/test_ffi.py -q --tb=short`.
9. **Split storage `store.rs`, add a sync-call helper in `lib.rs`.** Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --lib`.

The cargo test filter names and the `--test it` target are inferred from file layout, not run.

## 6. Risks

- **Owner sign-off:** task 8 changes a Python-visible return value. Finding 8 changes panic behaviour. Finding 9 may change error text that Python tests match. Removing the header-v1 branch changes the error from `UnsupportedAbi(1)` to `InvalidMagic`.
- **Hot path:** tasks 7 and 8 need a `make bench-check` baseline. Do not touch ring orderings (FP-RT-01).
- **Parity:** do not merge the route-hash FNV (`routing.rs` / `_router.py`) with the `agent.rs` or `vector.rs` copies.
- **Dead-pub list:** the scan covered `src/rs`, `src/py` and `src/ts` only. `tools/` and docs were not checked beyond the listed `git grep` hits, and 13 of the 27 symbols are named in knowledge chapters that need updating.
- **Stubtest:** pyclass renames (`_NativeBatchLoopCallback`) must stay in step with `_vertebra.pyi`.
- **Coverage gaps:** the counting scripts are heuristic (in-file test split by `#[cfg(test)] mod`). Per-file review of `vertebra-bundler`, `channel.rs`, `shm.rs`, and most of `vertebra-http` beyond `response.rs` and the dispatcher was not done.
