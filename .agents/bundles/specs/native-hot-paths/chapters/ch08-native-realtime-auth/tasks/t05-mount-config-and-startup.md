---
type: Task
id: native-hot-paths:ch08:t05
chapter_id: ch08-native-realtime-auth
title: Mount configuration, server state, and startup wiring
description: Parse realtime_mounts from the offload plan, build RealtimeIngress on ServerState, create the grant store per topology, and refuse embedded multi-process startup.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch08:t03", "native-hot-paths:ch08:t04", "native-hot-paths:ch08:t09"]
read_set:
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/workers/factory.rs
  - src/rs/vertebra-http/src/realtime.rs
  - .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
files:
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/workers/factory.rs
  - src/rs/vertebra-http/src/realtime.rs
tests:
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/realtime.rs
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: 3dac329b
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, sections 2.2, 2.3, and 2.6
tags: [realtime, configuration, rust, topology]
---
# Mount configuration, server state, and startup wiring

## Objective & Scope Boundary

A `realtime_mounts` entry in `VERTEBRA_OFFLOAD_CONFIG` produces a ready `RealtimeIngress` on `ServerState`, with the right grant store for the topology and with workers able to reach it. [^chapter-spec]

In scope: the six files listed. Six files are needed because the configuration, the state, the binary, and the worker factory each own one line of the wiring. Out of scope: handling upgrades (t06).

## Bounded Read Manifest

- `config.rs`: `OffloadPlanPayload`, `ServerConfig`, `apply_offload_json`, `Default for ServerConfig`, and the test `apply_offload_json_parses_litestar_offload_plan_payload`.
- `server.rs`: `ServerState`, `ServerState::new`, the `set_pubsub_sink` block, and the `with_*` builders.
- `main.rs`: the `EmbeddedSupervisor` branch, `run_server`, where `shm_factory` is built, where `ServerState::new` is called, and shutdown.
- `factory.rs`: the two `cmd.env("VERTEBRA_BROKER_SHM_FD", ..)` blocks for SHM workers.
- `routing.rs`: `ZPAGES_HANDLER_ID`.

## Symbol & Signature Contracts

`config.rs`: `RealtimeMountConfig` as in chapter spec section 2.2; `OffloadPlanPayload.realtime_mounts` and `ServerConfig.realtime_mounts`, both `Vec<RealtimeMountConfig>`; `apply_offload_json` replaces the list when the parsed list is non-empty and rejects an invalid entry with a `serde_json` custom error.

```rust
impl RealtimeMountConfig {
    pub fn validate(&self) -> Result<(), String>;
}
```

`validate` requires: a `path_prefix` that starts with `/`, has no trailing `/`, and is at most 128 bytes; a non-empty `audience` of at most 128 bytes; at least one origin, each at most 128 bytes; at least one protocol, none starting with `vertebra.ticket.`; `recheck_ms >= 1`; `max_pending >= 1`.

`routing.rs`: `pub const REALTIME_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0002;`

`realtime.rs`:

```rust
pub struct RealtimeMount {
    pub config: RealtimeMountConfig,
    pub recheck: Duration,
}
pub struct RealtimeIngress {
    pub mounts: Vec<RealtimeMount>,
    pub grants: Arc<GrantStore>,
    next_conn_id: AtomicU64,
}
impl RealtimeIngress {
    pub fn new(configs: &[RealtimeMountConfig], grants: Arc<GrantStore>) -> Self;
    pub fn match_mount<'a>(&'a self, path: &'a str) -> Option<(&'a RealtimeMount, &'a str)>;
    pub fn next_conn_id(&self) -> u64;
    pub fn capacity(configs: &[RealtimeMountConfig]) -> u32;
}
```

- `match_mount` returns the mount and topic when `path` is `{path_prefix}/{topic}` and `valid_topic(topic)`. Mounts are sorted by prefix length, longest first.
- `capacity` is the saturating sum of `max_pending`.
- `next_conn_id` starts at 1.

`server.rs`: `pub realtime: Option<Arc<RealtimeIngress>>` on `ServerState`, `None` from `ServerState::new`, set by `pub fn with_realtime(mut self, realtime: Arc<RealtimeIngress>) -> Self`.

`main.rs`, in this order:

1. Before the `EmbeddedSupervisor` branch: when `config.realtime_mounts` is non-empty, the topology is `Embedded`, `config.workers.count > 1`, and `VERTEBRA_EMBEDDED_WORKER` is unset, log an error and exit non-zero. The message: `authorized realtime mounts need one ingress process; use --topology shm or --workers 1`.
2. In `run_server`, when `config.realtime_mounts` is non-empty, build the store:
   - `Shm` on Unix: `SharedGrantTable::create(&format!("vertebra-rtg-{}", std::process::id()), capacity)` before workers spawn, and hand `env_value()` to the worker factory.
   - Otherwise: `GrantStore::Local(LocalGrantTable::new(capacity))`, and register `BatchBridge::set_realtime_grant_sink` with a closure that calls `store.put(record, unix_now_ms())`.
3. `ServerState::new(..).with_realtime(Arc::new(RealtimeIngress::new(&config.realtime_mounts, store)))`.
4. At shutdown: `clear_realtime_grant_sink`, and `unlink` the shared region.

`factory.rs`: the factory holds `realtime_grants_env: Option<String>` with a setter, and both SHM worker spawn paths add `cmd.env(REALTIME_GRANTS_ENV, value)` when it is set.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Offload JSON without `realtime_mounts` | `state.realtime` is `None` |
| Entry with empty `origins` | `apply_offload_json` returns an error; startup logs it as it does today |
| Two mounts with the same prefix | `validate` at list level fails with the duplicate prefix |
| Shared region creation fails | Startup exits non-zero with the broker error |
| Embedded, `workers = 4`, realtime mount present | Exit before any child spawns |
| Embedded child with `VERTEBRA_EMBEDDED_WORKER=1` | Not reached, because the parent exits first |
| Worker respawn after a crash | The respawn path passes the same env value |

## Public-Seam Test Blueprint

`config.rs` tests:

- `apply_offload_json_parses_realtime_mounts` — a full entry round-trips into `ServerConfig.realtime_mounts`.
- `apply_offload_json_rejects_invalid_realtime_mount` — empty origins, a ticket-prefixed protocol, a trailing slash, and a duplicate prefix each fail.

`realtime.rs` tests:

- `match_mount_selects_longest_prefix_and_validates_topic` — `/live/doc`, `/live/a/b`, `/live`, `/live/`, and `/livex/doc`.
- `capacity_sums_and_saturates`

The topology refusal and the worker env var are covered by the real-server test in t10.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib realtime
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib apply_offload_json
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression,gcp --all-targets -- -D warnings
cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http --features python
```

Use the feature set the Makefile `dev` target passes for the `vertebra-server` build when it differs from `--features python`.

## Acceptance Criteria

- Every blueprint test passes.
- With no realtime mount, `ServerState::new` allocates nothing for realtime and no grant region exists (`state.realtime.is_none()` asserted in an existing server test helper).
- The shared region name contains `vertebra`, so `make rs-test` and stale-segment cleanup remove leftovers.

## Notes & Discoveries

`config.rs`, `server.rs`, and `main.rs` are also edited by ch06 and ch09. Each edit here is additive: one field, one builder, one block.

- Done: `RealtimeMountConfig` with `validate` and the list-level duplicate-prefix check in `config.rs`; `REALTIME_HANDLER_ID` in `routing.rs`; `ServerState::realtime` and `with_realtime`; `RealtimeMount`, `RealtimeIngress` (`new`, `match_mount`, `next_conn_id`, `capacity`) in `realtime.rs`; `RingFactory::set_realtime_grants_env` with the value copied to each `WorkerLifecycle`, so spawn and respawn both pass `VERTEBRA_REALTIME_GRANTS`.
- `main.rs`: `realtime_needs_single_ingress` refuses `Embedded` with `workers > 1` before the supervisor spawns children and again inside `run_server` (which covers mounts extracted from the app after import). In `Shm` on Unix the region `vertebra-rtg-{pid}` is created before `spawn_all`; every other topology uses a `LocalGrantTable` behind the bridge grant sink. Shutdown clears the sink and unlinks the region.
- Verified: `cargo test -p vertebra-http --lib realtime` (9 passed, 1 ignored) and `--lib apply_offload_json` (both new tests pass); clippy clean as recorded in t09; `cargo build -p vertebra-http --bin vertebra-server` succeeds (default features include `python`).
- The clippy command in Verification names a `gcp` feature that `vertebra-http` lacks; the run uses `--features vertebra-http/tls,vertebra-http/http3,vertebra-http/compression`.
- `make rs-test` cleanup and stale-segment reaping cover the region because its name contains `vertebra`.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2, 2.3, and 2.6.
