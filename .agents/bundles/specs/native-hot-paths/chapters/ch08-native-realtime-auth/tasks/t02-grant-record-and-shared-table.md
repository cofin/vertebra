---
type: Task
id: native-hot-paths:ch08:t02
chapter_id: ch08-native-realtime-auth
title: Grant record and shared grant table
description: Add the grant record, its byte codec, a non-evicting ShmCache insert, and the cross-process one-shot grant table to vertebra-core.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: []
read_set:
  - src/rs/vertebra-core/src/broker.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/cleanup.rs
files:
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-core/src/broker.rs
  - src/rs/vertebra-core/src/lib.rs
tests:
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-core/src/broker.rs
estimated_loc: 330
plan_revision: 1
plan_commit: null
commit: 843fb8ec
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, section 2.3
tags: [realtime, shared-memory, rust, authorization]
---
# Grant record and shared grant table

## Objective & Scope Boundary

`vertebra-core` gains the types that the ingress and the Python extension both use for ticket grants. [^chapter-spec] A worker process can insert a grant that the ingress process consumes exactly once.

In scope: `realtime.rs` (new), `ShmCache::add_no_evict` in `broker.rs`, and `pub mod realtime;` in `lib.rs`. Out of scope: the in-process table and the upgrade (t03), the PyO3 function (t04).

## Bounded Read Manifest

- `broker.rs`: `ShmCache::add`, `get`, `delete`, `open_or_create_named`, `unlink`, `SHM_CACHE_MAX_KEY_BYTES`, `SHM_CACHE_MAX_VALUE_BYTES`, `SHM_CACHE_PROBE_STEPS`, `select_clock_victim`.
- `cleanup.rs`: the name patterns that stale-segment cleanup removes, so `vertebra-rtg-{pid}` is covered. Extend the pattern in this task when it is not.

## Symbol & Signature Contracts

The public items are the ones in chapter spec section 2.3: `GRANT_DIGEST_BYTES`, `GRANT_MAX_SESSION_BYTES`, `GRANT_MAX_FIELD_BYTES`, `REALTIME_GRANTS_ENV`, `GrantRecord`, `GrantPut`, and `SharedGrantTable`. This task adds:

```rust
impl GrantRecord {
    pub fn validate(&self) -> Result<(), GrantError>;
    pub fn encode_head(&self, continuation_count: u8, out: &mut Vec<u8>);
    pub fn decode_head(digest: [u8; 32], raw: &[u8]) -> Option<(Self, u8)>;
}
pub enum GrantError { FieldTooLong(&'static str), SessionTooLong(usize) }
pub fn unix_now_ms() -> u64;

impl ShmCache {
    pub fn add_no_evict(&self, key: &[u8], value: &[u8], ttl_ns: Option<u64>) -> bool;
}
```

Head value layout, little-endian:

`[version u8 = 1][continuations u8][expires_at_ms u64][session_expires_at_ms u64][mount_len u8][audience_len u8][origin_len u8][topic_len u8][session_len u16][mount][audience][origin][topic][session prefix]`

- The head holds as much of `session` as fits in `SHM_CACHE_MAX_VALUE_BYTES`. Each continuation value holds up to `SHM_CACHE_MAX_VALUE_BYTES` more bytes under the key `digest || [index u8]`, index from 1.
- `SharedGrantTable::put`: validate; return `Duplicate` when `ShmCache::has_key(digest)`; write continuations with `add_no_evict`; write the head last with `add_no_evict`. Any `false` deletes the continuations already written and returns `Full`, except a head `false` with the key now present, which returns `Duplicate`.
- TTL for every entry is `expires_at_ms - now_ms` in nanoseconds. A record with `expires_at_ms <= now_ms` returns `Full` without writing.
- `SharedGrantTable::take`: `get(digest)`; decode; `delete(digest)` must return `true`, else `None`; read and delete each continuation; return `None` when one is missing or when `expires_at_ms <= now_ms`.
- `create(name, max_pending)` calls `ShmCache::open_or_create_named(name, 0, slots)` with `slots = (max_pending.max(1) * 8).next_power_of_two()` and fails when the region already exists.
- `env_value()` returns `"{name}:{slots}"`. `open(env_value)` parses it and calls `open_or_create_named(name, 0, slots)`, failing when it created the region instead of attaching.
- `add_no_evict` shares the probe loop of `add`. Extract the shared part into one private function with an `evict: bool` argument so `add` keeps its behavior.
- Non-Unix targets compile: `SharedGrantTable::create` and `open` return the error `ShmCache` returns there.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Two processes call `take` for one digest at once | Exactly one receives the record |
| `put` of an existing live digest | `Duplicate` |
| Probe window full of live entries | `Full`; no live entry is removed |
| Session of 4096 bytes | Stored across the head and continuations and returned byte-identical |
| Session of 4097 bytes | `validate` returns `GrantError::SessionTooLong(4097)`; nothing is written |
| Head present, continuation expired or missing | `take` returns `None` and deletes what remains |
| Corrupt or wrong-version head | `take` returns `None` after deleting it |

`put` takes `&GrantRecord` and returns `GrantPut`; callers run `validate` first and map `GrantError` themselves.

## Public-Seam Test Blueprint

Tests live in `#[cfg(test)] mod tests` of `realtime.rs`, with one test in `broker.rs` for `add_no_evict`. Use unique region names with the `test-` prefix so `make rs-test` cleanup covers them.

- `codec_round_trips_every_field_at_limits`
- `put_then_take_is_one_shot` — second `take` is `None`.
- `take_from_second_handle_sees_grant` — `create` then `open` on the same name; `put` through one, `take` through the other.
- `concurrent_take_has_one_winner` — 8 threads, 1,000 grants, each digest won once.
- `expired_grant_is_never_returned` — `take` with `now_ms` past expiry.
- `full_table_refuses_and_keeps_live_grants` — fill until `Full`, then every stored digest still takes.
- `large_session_spans_continuations`
- `add_no_evict_refuses_when_probe_window_is_live` (in `broker.rs`).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core realtime
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core add_no_evict
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets -- -D warnings
```

## Acceptance Criteria

- Every blueprint test passes.
- `ShmCache::add` behavior is unchanged; the existing `vertebra-core` cache tests pass (`cargo test -p vertebra-core shm_cache`).
- A `put` plus `take` pair measured in a `#[test]`-gated timing loop of 100,000 iterations runs under 5 µs per pair in a release test run (`cargo test --release -p vertebra-core realtime_put_take_cost -- --ignored --nocapture`); the number is recorded in this worksheet.

## Notes & Discoveries

`ShmCache::add` falls through to `select_clock_victim` when no slot in the 16-step window is empty, tombstoned, or expired. That is why the grant table cannot use it.

- `ShmCache::open_or_create_named` returns `(Self, bool)` and the flag is `true` only for the call that created the region, so `SharedGrantTable::create` and `open` tell the two cases apart. `create` on an existing region returns `BrokerError::SegmentInUse { owner_pid }`. `open` on an absent region unlinks the region it just created and returns `BrokerError::NotFound`. An unparsable `env_value` returns `BrokerError::InvalidCapacity`.
- `ShmCache::open_or_create_named` exists only under `#[cfg(unix)]`, so there is no non-Unix error to forward. `SharedGrantTable::create` and `open` return `BrokerError::NotFound` on non-Unix targets.
- `ShmCache` enforces a floor of 16 slots. `env_value()` reports the capacity of the region, so `max_pending = 1` yields `"{name}:16"`.
- The head has 24 fixed bytes. With four 128-byte fields it holds 320 session bytes, so a 4,096-byte session uses at most 5 continuations. `GrantRecord::continuation_count()` is public so callers of `encode_head` can compute its argument.
- `decode_head` returns a record whose `session` holds only the head prefix. It rejects a head whose continuation count or length disagrees with the layout.
- `take` on a corrupt head deletes continuation indexes 1 through 5, because the count in a corrupt head is not trusted.
- `put` of a record that fails `validate` returns `Full` without writing.
- Stale-segment cleanup: `cleanup.rs` holds no patterns. `workers/factory.rs` passes `"/vertebra-"` to `reap_dead_owner_segments`, which covers `vertebra-rtg-{pid}`. `cleanup.rs` is unchanged.
- Measurement: `cargo test --release -p vertebra-core realtime_put_take_cost -- --ignored --nocapture` reports 574 ns per `put` plus `take` pair (100,000 pairs, 256-byte session, Apple Silicon, other cargo jobs running). The bound is 5,000 ns.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.3.
